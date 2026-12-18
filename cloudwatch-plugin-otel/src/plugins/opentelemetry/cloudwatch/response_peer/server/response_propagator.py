# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The official hook: a global ``ResponsePropagator`` (``set_global_response_propagator``).

Every upstream server instrumentation that calls ``get_global_response_propagator().inject(...)`` reaches it:
Flask, Django, Falcon, Pyramid, Tornado and ASGI (FastAPI, Starlette, raw ASGI apps). A propagator that was set
before is kept and still called first.
"""

from typing import Any, List, Optional

from plugins.opentelemetry.cloudwatch.response_peer._common import (
    LOGGER,
    MARKER,
    RESPONSE_HEADER,
    is_ours,
    own_service_name,
)

from opentelemetry.context import Context
from opentelemetry.instrumentation.propagators import (
    ResponsePropagator,
    default_setter,
    get_global_response_propagator,
    set_global_response_propagator,
)

_ASGI_START = "http.response.start"
_HEADER_BYTES = RESPONSE_HEADER.encode()
_previous: List[Optional[ResponsePropagator]] = []  # what install() replaced, for uninstall()


def inject_asgi_start(message: dict, name: str) -> None:
    """Adds the header to an ASGI ``http.response.start`` message unless present. ``headers`` may be any iterable
    of pairs (list, tuple, generator) or missing; it becomes a list with the same items, in the same order."""
    headers = message.get("headers")
    headers = [] if headers is None else list(headers)
    message["headers"] = headers
    for item in headers:
        try:
            key = item[0]
            if (key if isinstance(key, bytes) else str(key).encode()).lower() == _HEADER_BYTES:
                return
        except Exception:  # pylint: disable=broad-exception-caught
            continue
    headers.append((_HEADER_BYTES, name.encode("latin-1")))


class ServiceNameResponsePropagator(ResponsePropagator):
    """Adds ``x-otel-service-name: <own service.name>`` to the response, after calling ``delegate``."""

    def __init__(self, delegate: Optional[ResponsePropagator] = None) -> None:
        self._delegate = delegate

    def inject(self, carrier: Any, context: Optional[Context] = None, setter=default_setter) -> None:
        if self._delegate is not None:
            self._delegate.inject(carrier, context=context, setter=setter)
        try:
            # ASGI calls inject() for every send() message; only the response start carries headers.
            asgi_type = carrier.get("type") if isinstance(carrier, dict) else None
            if asgi_type is not None and asgi_type != _ASGI_START:
                return
            name = own_service_name()
            if name is None:
                return
            if asgi_type == _ASGI_START:
                inject_asgi_start(carrier, name)
            elif isinstance(carrier, list):  # a WSGI header list (Flask): the WSGI wrapper may have added it
                if not any(str(key).lower() == RESPONSE_HEADER for key, _ in carrier):
                    setter.set(carrier, RESPONSE_HEADER, name)
            else:
                setter.set(carrier, RESPONSE_HEADER, name)
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: inject failed", exc_info=True)


setattr(ServiceNameResponsePropagator, MARKER, True)


def install() -> List[str]:
    current = get_global_response_propagator()
    if is_ours(current):
        return []
    _previous.append(current)
    set_global_response_propagator(ServiceNameResponsePropagator(current))
    return ["propagator"]


def uninstall() -> None:
    if _previous:
        set_global_response_propagator(_previous.pop())
