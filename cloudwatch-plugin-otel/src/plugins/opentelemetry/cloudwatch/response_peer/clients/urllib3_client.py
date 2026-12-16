# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""urllib3 (direct use): ``response_hook`` + ``meter_provider`` (NAME_FIRST, span-checked).

Upstream ``instrumented_urlopen`` calls ``response_hook(span, pool, response)`` and then ``_record_metrics()``
(duration and request/response size), both inside ``start_as_current_span``. Under requests, urllib3
instrumentation is suppressed, so there is no second span or series.
"""

from plugins.opentelemetry.cloudwatch.response_peer._common import header_value
from plugins.opentelemetry.cloudwatch.response_peer.clients import _metrics

from opentelemetry.instrumentation.urllib3 import URLLib3Instrumentor

ENTRY_POINT = "urllib3"
INSTRUMENTOR = URLLib3Instrumentor
MODE = _metrics.NAME_FIRST
SPAN_CHECK = True


def _response_hook(span, pool, response):
    _metrics.set_name(span, header_value(getattr(response, "headers", None)))


HOOKS = {"response_hook": _response_hook}
