# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""urllib (standard library): ``response_hook`` + ``meter_provider`` (RECORD_FIRST).

Upstream ``_instrumented_open_call`` calls ``_record_histograms()`` (duration and request/response size) before
``response_hook(span, request, result)``, inside the client span, in the same frame. The records are held back and
the hook flushes them with the name. Outside the verified version range: span attribute only.
"""

from plugins.opentelemetry.cloudwatch.response_peer._common import header_value
from plugins.opentelemetry.cloudwatch.response_peer.clients import _metrics

from opentelemetry.instrumentation.urllib import URLLibInstrumentor
from opentelemetry.instrumentation.urllib.version import __version__

ENTRY_POINT = "urllib"
INSTRUMENTOR = URLLibInstrumentor
MODE = _metrics.RECORD_FIRST if _metrics.record_first_supported(__version__) else None
SPAN_CHECK = False


def _response_hook(span, request, result):
    name = header_value(getattr(result, "headers", None))
    if MODE is None:
        _metrics.set_span_attribute(span, name)
    else:
        _metrics.flush_pending(span, name)


HOOKS = {"response_hook": _response_hook}
