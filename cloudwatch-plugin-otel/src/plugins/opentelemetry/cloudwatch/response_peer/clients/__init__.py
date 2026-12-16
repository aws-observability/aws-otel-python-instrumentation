# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Client side: read ``x-otel-service-name`` from responses and record it as ``service.peer.name`` on the client
span and on every ``http.client.*`` metric the upstream instrumentation records.

Runs from the pre-instrument hook, before the instrumentor entry points: each supported HTTP client library that
is installed (with its OTel instrumentation, no dependency conflict, and not in
``OTEL_PYTHON_DISABLED_INSTRUMENTATIONS``) is instrumented here with the documented ``*response_hook`` and
``meter_provider`` kwargs (span metrics first, see ``_instrument_span_metrics_first``). The loader's own
``instrument()`` call for it is then a no-op, and the "already instrumented" warning it logs for that call is
dropped. gRPC gets client interceptors instead.
"""

import importlib
import logging
import sys
from typing import List, Set, Type

from plugins.opentelemetry.cloudwatch.response_peer._common import LOGGER, instrumentation_disabled, module_available

from opentelemetry.instrumentation.dependencies import get_dependency_conflicts
from opentelemetry.instrumentation.instrumentor import BaseInstrumentor

# (module in this package, library import name, instrumentation import name)
HTTP_LIBRARIES = (
    ("requests_client", "requests", "opentelemetry.instrumentation.requests"),
    ("urllib3_client", "urllib3", "opentelemetry.instrumentation.urllib3"),
    ("httpx_client", "httpx", "opentelemetry.instrumentation.httpx"),
    ("aiohttp_client", "aiohttp", "opentelemetry.instrumentation.aiohttp_client"),
    ("urllib_client", "urllib.request", "opentelemetry.instrumentation.urllib"),
    ("tornado_client", "tornado", "opentelemetry.instrumentation.tornado"),
)
GRPC = ("grpc", "opentelemetry.instrumentation.grpc")

_instrumented: List[BaseInstrumentor] = []
_instrumented_types: Set[Type[BaseInstrumentor]] = set()

_ALREADY_INSTRUMENTED = "Attempting to instrument while already instrumented"
_INSTRUMENTOR_LOGGER = "opentelemetry.instrumentation.instrumentor"


class _LoaderRepeatFilter(logging.Filter):
    """Drops the "already instrumented" warning for the loader's own ``instrument()`` call of an instrumentor this
    step instrumented first. The same warning for any other caller stays."""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.msg != _ALREADY_INSTRUMENTED:
            return True
        try:
            frame = sys._getframe(1)  # pylint: disable=protected-access
            ours = loader = False
            while frame is not None and not (ours and loader):
                if frame.f_code.co_name == "instrument" and type(frame.f_locals.get("self")) in _instrumented_types:
                    ours = True
                elif frame.f_code.co_name == "_load_instrumentors":
                    loader = True
                frame = frame.f_back
            return not (ours and loader)
        except Exception:  # pylint: disable=broad-exception-caught
            return True


_FILTER = _LoaderRepeatFilter()


def _instrument_http(module_name: str) -> str:
    module = importlib.import_module(f"{__name__}.{module_name}")
    if instrumentation_disabled(module.ENTRY_POINT):
        return ""
    instrumentor = module.INSTRUMENTOR()
    if instrumentor.is_instrumented_by_opentelemetry:
        LOGGER.debug("response peer: %s is already instrumented; not recording peer names", module.ENTRY_POINT)
        return ""
    conflict = get_dependency_conflicts(instrumentor.instrumentation_dependencies())
    if conflict:
        LOGGER.debug("response peer: skipping %s: %s", module.ENTRY_POINT, conflict)
        return ""
    # pylint: disable-next=import-outside-toplevel
    from plugins.opentelemetry.cloudwatch.response_peer.clients._metrics import PeerMeterProvider

    kwargs = dict(module.HOOKS)
    if module.MODE is not None:
        kwargs["meter_provider"] = PeerMeterProvider(module.MODE, module.SPAN_CHECK)
    instrumentor.instrument(skip_dep_check=True, **kwargs)
    _instrumented.append(instrumentor)
    _instrumented_types.add(type(instrumentor))
    return module.ENTRY_POINT if module.MODE is not None else f"{module.ENTRY_POINT}(span only)"


def _instrument_span_metrics_first() -> None:
    """An SDK ``Tracer`` copies the provider's sampler when it is created, and the instrumentors below create theirs
    now, before the loader reaches the span metrics entry point. So span metrics (which wraps the sampler, making
    unsampled spans RECORD_ONLY) is instrumented first, unless disabled; otherwise unsampled client spans would not
    record, and get neither the attribute nor span metrics."""
    # pylint: disable-next=import-outside-toplevel
    from plugins.opentelemetry.cloudwatch.span_metrics.instrumentor import SpanMetricsInstrumentor

    from opentelemetry import trace  # pylint: disable=import-outside-toplevel

    if instrumentation_disabled("span_metrics") or getattr(trace.get_tracer_provider(), "sampler", None) is None:
        return  # disabled, or no SDK TracerProvider: no sampler to wrap (the loader reports that case itself)
    instrumentor = SpanMetricsInstrumentor()
    if instrumentor.is_instrumented_by_opentelemetry:
        return
    instrumentor.instrument()
    _instrumented.append(instrumentor)
    _instrumented_types.add(SpanMetricsInstrumentor)


def install() -> List[str]:
    """Instruments every supported client library that applies; returns what was set up."""
    installed: List[str] = []
    logger = logging.getLogger(_INSTRUMENTOR_LOGGER)
    if _FILTER not in logger.filters:
        logger.addFilter(_FILTER)
    try:
        _instrument_span_metrics_first()
    except Exception:  # pylint: disable=broad-exception-caught
        LOGGER.warning("CW-PLUGIN: response peer could not instrument span metrics first", exc_info=True)
    for module_name, library, instrumentation in HTTP_LIBRARIES:
        if not (module_available(library.partition(".")[0]) and module_available(instrumentation)):
            continue
        try:
            result = _instrument_http(module_name)
            if result:
                installed.append(result)
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.warning("CW-PLUGIN: response peer client %s failed", module_name, exc_info=True)
    if module_available(GRPC[0]) and module_available(GRPC[1]):
        try:
            installed.extend(importlib.import_module(f"{__name__}.grpc_client").install())
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.warning("CW-PLUGIN: response peer client grpc failed", exc_info=True)
    return installed


def uninstall() -> None:
    while _instrumented:
        instrumentor = _instrumented.pop()
        if instrumentor.is_instrumented_by_opentelemetry:
            instrumentor.uninstrument()
    _instrumented_types.clear()
    logging.getLogger(_INSTRUMENTOR_LOGGER).removeFilter(_FILTER)
