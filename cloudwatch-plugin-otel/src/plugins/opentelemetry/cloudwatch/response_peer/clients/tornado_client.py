# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""tornado ``AsyncHTTPClient``: ``client_response_hook`` + ``meter_provider`` (RECORD_FIRST).

Upstream ``_finish_tracing_callback`` (a future done-callback; its span is not current) records the duration and
size histograms before ``response_hook(span, future)``, synchronously in the same callback. The records are held
back and the hook flushes them with the name. ``TornadoInstrumentor`` also instruments Tornado servers; only
``http.client.*`` instruments are wrapped. Outside the verified version range: span attribute only.
"""

from plugins.opentelemetry.cloudwatch.response_peer._common import header_value
from plugins.opentelemetry.cloudwatch.response_peer.clients import _metrics

from opentelemetry.instrumentation.tornado import TornadoInstrumentor
from opentelemetry.instrumentation.tornado.version import __version__

ENTRY_POINT = "tornado"
INSTRUMENTOR = TornadoInstrumentor
MODE = _metrics.RECORD_FIRST if _metrics.record_first_supported(__version__) else None
SPAN_CHECK = False


def _response_hook(span, future):
    try:
        exception = future.exception()
        response = getattr(exception, "response", None) if exception else future.result()
    except Exception:  # pylint: disable=broad-exception-caught
        response = None
    name = header_value(getattr(response, "headers", None))
    if MODE is None:
        _metrics.set_span_attribute(span, name)
    else:
        _metrics.flush_pending(span, name)


HOOKS = {"client_response_hook": _response_hook}
