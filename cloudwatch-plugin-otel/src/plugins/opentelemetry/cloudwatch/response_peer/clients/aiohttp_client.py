# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""aiohttp ``ClientSession``: ``response_hook`` + ``meter_provider`` (NAME_FIRST, consume-once).

Upstream ``on_request_end`` calls ``response_hook(span, params)`` and then, with no ``await`` in between,
``_end_trace()``, which detaches the span context, ends the span and only then records. So the span is not current
at record time and the name is used once per instrument by the next record in the same task.
``on_request_exception`` calls the hook too (``params`` has no ``response``), which clears the name.
"""

from plugins.opentelemetry.cloudwatch.response_peer._common import header_value
from plugins.opentelemetry.cloudwatch.response_peer.clients import _metrics

from opentelemetry.instrumentation.aiohttp_client import AioHttpClientInstrumentor

ENTRY_POINT = "aiohttp-client"
INSTRUMENTOR = AioHttpClientInstrumentor
MODE = _metrics.NAME_FIRST
SPAN_CHECK = False


def _response_hook(span, params):
    response = getattr(params, "response", None)
    _metrics.set_name(span, header_value(getattr(response, "headers", None)))


HOOKS = {"response_hook": _response_hook}
