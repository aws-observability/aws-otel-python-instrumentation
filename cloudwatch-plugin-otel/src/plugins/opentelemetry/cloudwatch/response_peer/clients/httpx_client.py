# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""httpx ``Client`` and ``AsyncClient``: ``response_hook``, ``async_response_hook`` (must be a coroutine
function) + ``meter_provider`` (NAME_FIRST, span-checked).

Upstream's transport wrappers call the (awaited) hook and then record the duration histogram(s), both inside
``start_as_current_span``; ``await hook(...)`` runs in the caller's context, so the ContextVar the async hook sets
is visible to the record. Global instrumentation patches the transport classes, so custom transport instances are
covered. Clients instrumented one by one with ``instrument_client()`` build their own hooks and are not covered.
"""

from plugins.opentelemetry.cloudwatch.response_peer._common import header_value
from plugins.opentelemetry.cloudwatch.response_peer.clients import _metrics

from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

ENTRY_POINT = "httpx"
INSTRUMENTOR = HTTPXClientInstrumentor
MODE = _metrics.NAME_FIRST
SPAN_CHECK = True


def _response_hook(span, request, response):
    _metrics.set_name(span, header_value(getattr(response, "headers", None)))


async def _async_response_hook(span, request, response):
    _metrics.set_name(span, header_value(getattr(response, "headers", None)))


HOOKS = {"response_hook": _response_hook, "async_response_hook": _async_response_hook}
