# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""requests: ``response_hook`` + ``meter_provider`` (NAME_FIRST, span-checked).

Upstream ``instrumented_send`` calls ``response_hook(span, request, result)`` and then records the duration
histogram(s), both inside ``start_as_current_span``. On a connection error no hook is called; the span check keeps
a previous name off that record.
"""

from plugins.opentelemetry.cloudwatch.response_peer._common import header_value
from plugins.opentelemetry.cloudwatch.response_peer.clients import _metrics

from opentelemetry.instrumentation.requests import RequestsInstrumentor

ENTRY_POINT = "requests"
INSTRUMENTOR = RequestsInstrumentor
MODE = _metrics.NAME_FIRST
SPAN_CHECK = True


def _response_hook(span, request, response):
    _metrics.set_name(span, header_value(getattr(response, "headers", None)))


HOOKS = {"response_hook": _response_hook}
