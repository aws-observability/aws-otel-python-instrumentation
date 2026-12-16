# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""``peer.service.name`` on the metrics the upstream HTTP client instrumentations record.

A response hook cannot add metric attributes, so the instrumentation gets a delegating ``meter_provider`` (a
documented ``instrument()`` kwarg) whose ``http.client.*`` instruments (``http.client.request.duration``, the old
``http.client.duration``, and the request/response (body) size histograms, whatever a library records) add the
attribute. Every other instrument and call passes straight through. How the name reaches the instrument depends on
the upstream call order, which is an implementation detail of each instrumentation:

* NAME_FIRST (requests, urllib3, httpx sync/async, aiohttp-client): the response hook runs, then the metrics are
  recorded. The hook stores ``(span_id, name)`` in a ContextVar; each ``http.client.*`` instrument adds the name
  once to its next record in the same context. ``span_check`` additionally requires the current span to be the
  hook's span (requests, urllib3 and httpx record while the client span is current), so a reordering upstream can
  lose the attribute but never mislabel. aiohttp records after detaching the span, right after the hook with no
  ``await`` in between, so it consumes the name once per instrument instead.
* RECORD_FIRST (urllib, tornado AsyncHTTPClient): the metrics are recorded, then the response hook runs, in the
  same frame or callback. Records are held back in a ContextVar and the hook flushes them, with the name if the
  response had one. If the hook never comes, the held-back records of an instrument are flushed without the name
  by its next record in the same context. Used only for instrumentation versions whose order was verified
  (``RECORD_FIRST_VERSIONS``); otherwise these libraries get the span attribute only.
"""

import contextvars
import re
from typing import Any, List, Optional, Tuple

from plugins.opentelemetry.cloudwatch.response_peer._common import LOGGER, PEER_ATTRIBUTE

from opentelemetry import metrics, trace

NAME_FIRST = "name_first"
RECORD_FIRST = "record_first"
CLIENT_METRIC_PREFIX = "http.client."

# Inclusive range N of opentelemetry-instrumentation-{urllib,tornado} 0.NbK whose code records the client metrics
# before calling the response hook, in the same frame/callback with nothing in between. Re-check that order before
# raising the upper bound.
RECORD_FIRST_VERSIONS = (40, 67)

# NAME_FIRST: (span_id, name, names of the instruments that already used it) or None
_NAME: contextvars.ContextVar = contextvars.ContextVar("cw_response_peer_name", default=None)
# RECORD_FIRST: held-back (instrument, method, amount, attributes, context, kwargs), or None
_PENDING: contextvars.ContextVar = contextvars.ContextVar("cw_response_peer_pending", default=None)


def record_first_supported(version: str) -> bool:
    match = re.fullmatch(r"0\.(\d+)b\d+", str(version))
    return match is not None and RECORD_FIRST_VERSIONS[0] <= int(match.group(1)) <= RECORD_FIRST_VERSIONS[1]


def set_span_attribute(span, name: Optional[str]) -> None:
    if name is None:
        return
    try:
        span.set_attribute(PEER_ATTRIBUTE, name)  # a no-op on a non-recording span
    except Exception:  # pylint: disable=broad-exception-caught
        LOGGER.debug("response peer: set_attribute failed", exc_info=True)


def set_name(span, name: Optional[str]) -> None:
    """From a NAME_FIRST response hook: the span attribute, and the name for the records that follow."""
    try:
        if name is None:
            _NAME.set(None)
            return
        set_span_attribute(span, name)
        _NAME.set((span.get_span_context().span_id, name, set()))
    except Exception:  # pylint: disable=broad-exception-caught
        LOGGER.debug("response peer: set_name failed", exc_info=True)


def flush_pending(span, name: Optional[str]) -> None:
    """From a RECORD_FIRST response hook: the span attribute, and the held-back records."""
    set_span_attribute(span, name)
    pending = _PENDING.get()
    if not pending:
        return
    _PENDING.set(None)
    for instrument, method, amount, attributes, context, kwargs in pending:
        try:
            if name is not None:
                attributes = dict(attributes or {})
                attributes[PEER_ATTRIBUTE] = name
            _forward(instrument, method, amount, attributes, context, kwargs)
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: deferred record failed", exc_info=True)


def _flush_stale() -> None:
    pending = _PENDING.get()
    _PENDING.set(None)
    for instrument, method, amount, attributes, context, kwargs in pending or ():
        _forward(instrument, method, amount, attributes, context, kwargs)


def _forward(instrument, method: str, amount, attributes, context, kwargs):
    if context is not None:  # only when given: upstream never passes one
        kwargs = dict(kwargs, context=context)
    return getattr(instrument, method)(amount, attributes=attributes, **kwargs)


class _PeerInstrument:
    """Wraps one ``http.client.*`` histogram or counter."""

    def __init__(self, delegate, metric_name: str, mode: str, span_check: bool) -> None:
        self._delegate = delegate
        self._metric_name = metric_name
        self._mode = mode
        self._span_check = span_check

    def record(self, amount, attributes=None, context=None, **kwargs):
        return self._measure("record", amount, attributes, context, kwargs)

    def add(self, amount, attributes=None, context=None, **kwargs):
        return self._measure("add", amount, attributes, context, kwargs)

    def _measure(self, method: str, amount, attributes, context, kwargs):
        try:
            if self._mode == RECORD_FIRST:
                pending: Optional[List[Tuple[Any, ...]]] = _PENDING.get()
                if pending is not None and any(entry[0] is self._delegate for entry in pending):
                    _flush_stale()  # the previous request's hook never came: don't lose its records
                    pending = None
                if pending is None:
                    pending = []
                    _PENDING.set(pending)
                pending.append((self._delegate, method, amount, attributes, context, kwargs))
                return None
            attributes = self._with_name(attributes, context)
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: metric wrapper failed", exc_info=True)
        return _forward(self._delegate, method, amount, attributes, context, kwargs)

    def _with_name(self, attributes, context):
        slot = _NAME.get()
        if slot is None:
            return attributes
        span_id, name, used = slot
        matches = self._metric_name not in used
        if matches and self._span_check:
            matches = trace.get_current_span(context).get_span_context().span_id == span_id
        if matches:
            used.add(self._metric_name)
            attributes = dict(attributes or {})
            attributes[PEER_ATTRIBUTE] = name
        elif not self._span_check:
            _NAME.set(None)  # consume-once libraries: a second record of the same instrument is a new request
        return attributes

    def __getattr__(self, item):
        return getattr(self._delegate, item)


class _PeerMeter:
    def __init__(self, delegate, mode: str, span_check: bool) -> None:
        self._delegate = delegate
        self._mode = mode
        self._span_check = span_check

    def _wrap(self, instrument, name: str):
        if str(name).startswith(CLIENT_METRIC_PREFIX):
            return _PeerInstrument(instrument, name, self._mode, self._span_check)
        return instrument

    def create_histogram(self, name, *args, **kwargs):
        return self._wrap(self._delegate.create_histogram(name, *args, **kwargs), name)

    def create_counter(self, name, *args, **kwargs):
        return self._wrap(self._delegate.create_counter(name, *args, **kwargs), name)

    def create_up_down_counter(self, name, *args, **kwargs):
        return self._wrap(self._delegate.create_up_down_counter(name, *args, **kwargs), name)

    def __getattr__(self, item):
        return getattr(self._delegate, item)


class PeerMeterProvider:
    """A delegating MeterProvider, passed as the documented ``meter_provider`` kwarg. Delegates to the global
    MeterProvider (looked up per ``get_meter``) unless given one."""

    def __init__(self, mode: str, span_check: bool = True, delegate=None) -> None:
        self._delegate = delegate
        self._mode = mode
        self._span_check = span_check

    def get_meter(self, *args, **kwargs):
        delegate = self._delegate or metrics.get_meter_provider()
        return _PeerMeter(delegate.get_meter(*args, **kwargs), self._mode, self._span_check)

    def __getattr__(self, item):
        return getattr(self._delegate or metrics.get_meter_provider(), item)
