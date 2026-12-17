# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Shared helpers for the response peer tests (importable because pytest puts this directory on sys.path)."""
import asyncio
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, List, Optional
from urllib.parse import parse_qs, urlparse

from plugins.opentelemetry.cloudwatch import response_peer
from plugins.opentelemetry.cloudwatch.span_metrics._constants import _SpanMetrics
from plugins.opentelemetry.cloudwatch.span_metrics.instrumentor import SpanMetricsInstrumentor

from opentelemetry import metrics, trace
from opentelemetry.instrumentation._semconv import _OpenTelemetrySemanticConventionStability
from opentelemetry.instrumentation.auto_instrumentation import _load
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF, ALWAYS_ON
from opentelemetry.test.globals_test import reset_metrics_globals, reset_trace_globals

HEADER = "x-otel-service-name"
PEER = "service.peer.name"
OWN_NAME = "svc-under-test"


class AllSpans(SpanProcessor):
    """Collects every ended span, sampled or not (an exporter only sees sampled ones)."""

    def __init__(self) -> None:
        self.spans: List[ReadableSpan] = []
        self._lock = threading.Lock()

    def on_end(self, span: ReadableSpan) -> None:
        with self._lock:
            self.spans.append(span)

    def client_spans(self) -> List[ReadableSpan]:
        return [span for span in self.spans if span.kind == trace.SpanKind.CLIENT]


class Otel:
    """A global SDK pipeline like ``opentelemetry-instrument`` builds, then the response peer pre step."""

    def __init__(
        self, sampled: bool = True, span_metrics: bool = True, semconv: str = "http", service_name: str = OWN_NAME
    ) -> None:
        self._saved_semconv = os.environ.get("OTEL_SEMCONV_STABILITY_OPT_IN")
        os.environ["OTEL_SEMCONV_STABILITY_OPT_IN"] = semconv
        _OpenTelemetrySemanticConventionStability._initialized = False
        _OpenTelemetrySemanticConventionStability._initialize()

        reset_trace_globals()
        reset_metrics_globals()
        resource = Resource.create({"service.name": service_name} if service_name else {})
        self.reader = InMemoryMetricReader()
        self.meter_provider = MeterProvider(resource=resource, metric_readers=[self.reader])
        metrics.set_meter_provider(self.meter_provider)
        self.tracer_provider = TracerProvider(resource=resource, sampler=ALWAYS_ON if sampled else ALWAYS_OFF)
        self.spans = AllSpans()
        self.tracer_provider.add_span_processor(self.spans)
        trace.set_tracer_provider(self.tracer_provider)
        self.span_metrics = SpanMetricsInstrumentor() if span_metrics else None
        if self.span_metrics is not None:
            self.span_metrics.instrument(tracer_provider=self.tracer_provider, meter_provider=self.meter_provider)
        # Without span metrics, keep the step from instrumenting it (as OTEL_PYTHON_DISABLED_INSTRUMENTATIONS would).
        self._saved_disabled = os.environ.get("OTEL_PYTHON_DISABLED_INSTRUMENTATIONS")
        if not span_metrics:
            os.environ["OTEL_PYTHON_DISABLED_INSTRUMENTATIONS"] = "span_metrics"
        try:
            self.installed = response_peer.install()
        finally:
            if self._saved_disabled is None:
                os.environ.pop("OTEL_PYTHON_DISABLED_INSTRUMENTATIONS", None)
            else:
                os.environ["OTEL_PYTHON_DISABLED_INSTRUMENTATIONS"] = self._saved_disabled

    def close(self) -> None:
        response_peer.uninstall()
        if self.span_metrics is not None:
            self.span_metrics.uninstrument()
        self.tracer_provider.shutdown()
        self.meter_provider.shutdown()
        reset_trace_globals()
        reset_metrics_globals()
        if self._saved_semconv is None:
            os.environ.pop("OTEL_SEMCONV_STABILITY_OPT_IN", None)
        else:
            os.environ["OTEL_SEMCONV_STABILITY_OPT_IN"] = self._saved_semconv
        _OpenTelemetrySemanticConventionStability._initialized = False
        _OpenTelemetrySemanticConventionStability._initialize()

    def points(self, prefix: str = "") -> Dict[str, list]:
        """{metric name: data points} for metrics whose name starts with ``prefix``."""
        result: Dict[str, list] = {}
        data = self.reader.get_metrics_data()
        for resource_metrics in data.resource_metrics if data else ():
            for scope_metrics in resource_metrics.scope_metrics:
                for metric in scope_metrics.metrics:
                    if metric.name.startswith(prefix):
                        result.setdefault(metric.name, []).extend(metric.data.data_points)
        return result

    def client_span_metric_points(self) -> list:
        return [
            point
            for name, points in self.points(_SpanMetrics.CALLS_NAME).items()
            for point in points
            if point.attributes.get(_SpanMetrics.SPAN_KIND) == "CLIENT"
        ]


class _PeerHandler(BaseHTTPRequestHandler):
    """``/raw?v=<value>`` returns that header value, ``/none`` no header, anything else ``server.peer_name``;
    ``?delay_ms=`` sleeps first."""

    def _reply(self) -> None:
        url = urlparse(self.path)
        query = parse_qs(url.query)
        if "delay_ms" in query:
            time.sleep(int(query["delay_ms"][0]) / 1000)
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        body = b"ok"
        self.send_response(200)
        if url.path == "/raw":
            self.send_header(HEADER, query.get("v", [""])[0])
        elif url.path != "/none":
            self.send_header(HEADER, self.server.peer_name)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = _reply
    do_POST = _reply

    def log_message(self, *args):
        return


class PeerServer:
    """A local HTTP server on 127.0.0.1 that names itself ``peer_name`` in the response header."""

    def __init__(self, peer_name: str) -> None:
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _PeerHandler)
        self.server.daemon_threads = True
        self.server.peer_name = peer_name
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def url(self, path: str = "/hello") -> str:
        return f"http://127.0.0.1:{self.port}{path}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


def port_of(attributes) -> Optional[int]:
    """The server port a client metric point or span is about, from whichever attribute the semconv mode has."""
    for key in ("server.port", "net.peer.port"):
        if key in attributes:
            return int(attributes[key])
    for key in ("url.full", "http.url"):
        if key in attributes:
            return urlparse(attributes[key]).port
    return None


def wsgi_get(app, path: str):
    """Calls a WSGI app like a server would; returns (status, [header pairs], body)."""
    # pylint: disable-next=import-outside-toplevel
    from wsgiref.util import setup_testing_defaults

    environ = {}
    setup_testing_defaults(environ)
    environ["PATH_INFO"] = path
    started = {}

    def start_response(status, headers, exc_info=None):
        started["status"], started["headers"] = status, headers
        return lambda data: None

    result = app(environ, start_response)
    try:
        body = b"".join(result)
    finally:
        if hasattr(result, "close"):
            result.close()
    return int(started["status"].split()[0]), list(started["headers"]), body


async def asgi_get(app, path: str):
    """Calls an ASGI app like a server would; returns (status, [header pairs as str])."""
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"testserver")],
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 50000),
    }
    sent = []
    received = []

    async def receive():
        if not received:
            received.append(1)
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.sleep(3600)
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message)

    try:
        await app(scope, receive, send)
    except Exception:  # pylint: disable=broad-exception-caught
        pass  # Starlette's ServerErrorMiddleware re-raises after sending the 500
    start = next(message for message in sent if message["type"] == "http.response.start")
    headers = [
        (k.decode() if isinstance(k, bytes) else k, v.decode() if isinstance(v, bytes) else v)
        for k, v in start["headers"]
    ]
    return start["status"], headers


def values(headers, name: str = HEADER) -> list:
    """Every value of header ``name`` in a list of pairs."""
    return [value for key, value in headers if key.lower() == name]


def restrict_loader(monkeypatch, instrumentors) -> None:
    """``_load_instrumentors`` sees only our pre hook and the real ``instrumentors`` entry points, in that order."""
    real = _load.entry_points
    found = {ep.name: ep for ep in real(group="opentelemetry_instrumentor") if ep.name in instrumentors}
    groups = {
        "opentelemetry_pre_instrument": [
            ep for ep in real(group="opentelemetry_pre_instrument") if ep.value.startswith("cloudwatch_plugin")
        ],
        "opentelemetry_instrumentor": [found[name] for name in instrumentors],
    }
    assert len(groups["opentelemetry_pre_instrument"]) == 1
    monkeypatch.setattr(_load, "entry_points", lambda **params: groups.get(params.get("group"), []))
    monkeypatch.setenv("CW_PLUGIN_GENAI_ENABLED", "false")  # only the response peer pre step
