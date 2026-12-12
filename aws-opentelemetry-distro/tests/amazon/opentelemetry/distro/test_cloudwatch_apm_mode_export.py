# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""CLOUDWATCH_APM_MODE end to end within the process: the distro defaults and the configurator build the SDK, which
exports over OTLP/HTTP to two in-process receivers standing in for the CloudWatch agent's Application Signals endpoint
(:4316) and its OTLP endpoint (:4318). Checks which receiver gets which instrumentation scope, metric and span."""

import gzip
import os
import threading
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Dict, List, Optional, Tuple
from unittest import TestCase
from unittest.mock import patch

from amazon.opentelemetry.distro import aws_opentelemetry_configurator as configurator
from amazon.opentelemetry.distro import aws_opentelemetry_distro as distro
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import AggregationTemporality
from opentelemetry.sdk.resources import Resource
from opentelemetry.trace import SpanKind, Status, StatusCode
from opentelemetry.util._importlib_metadata import EntryPoint

_APP_SIGNALS_SCOPE = "AwsSpanMetricsProcessor"
_SPAN_METRICS_SCOPE = "cloudwatch.plugin.otel.span_metrics"
_SPAN_METRICS_CALLS = "traces.span.metrics.calls"
_SPAN_METRICS_DURATION = "traces.span.metrics.duration"
_SPAN_MARKER = "aws.otel.span.metrics.schema"
_SPANS = 5
_FAULTS = 2


class _Receiver:
    """An OTLP/HTTP receiver on an ephemeral port that keeps every metrics and traces request."""

    def __init__(self):
        self.metrics: List[ExportMetricsServiceRequest] = []
        self.traces: List[ExportTraceServiceRequest] = []
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):  # pylint: disable=invalid-name
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                encoding = (self.headers.get("Content-Encoding") or "").lower()
                if encoding == "gzip":
                    body = gzip.decompress(body)
                elif encoding == "deflate":
                    body = zlib.decompress(body)
                if self.path == "/v1/metrics":
                    receiver.metrics.append(ExportMetricsServiceRequest.FromString(body))
                elif self.path == "/v1/traces":
                    receiver.traces.append(ExportTraceServiceRequest.FromString(body))
                self.send_response(200)
                self.send_header("Content-Type", "application/x-protobuf")
                self.end_headers()

            def log_message(self, *args):  # pylint: disable=arguments-differ
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def url(self, path: str) -> str:
        return f"http://127.0.0.1:{self._server.server_address[1]}{path}"

    def stop(self):
        self._server.shutdown()
        self._server.server_close()

    def scopes(self) -> List[str]:
        return [
            scope_metrics.scope.name
            for request in self.metrics
            for resource_metrics in request.resource_metrics
            for scope_metrics in resource_metrics.scope_metrics
        ]

    def metric_sum(self, scope: str, name: str) -> float:
        """The total of a counter's values or a histogram's counts. A cumulative series is exported again on every
        collection (here on flush and on shutdown), so only its latest point counts; delta points add up."""
        latest: Dict[Tuple, float] = {}
        total = 0.0
        for request in self.metrics:
            for resource_metrics in request.resource_metrics:
                for scope_metrics in resource_metrics.scope_metrics:
                    if scope_metrics.scope.name != scope:
                        continue
                    for metric in scope_metrics.metrics:
                        if metric.name != name:
                            continue
                        data = getattr(metric, metric.WhichOneof("data"))
                        for point in data.data_points:
                            value = point.count if hasattr(point, "count") else (point.as_int or point.as_double)
                            if data.aggregation_temporality == AggregationTemporality.CUMULATIVE:
                                key = tuple(sorted((kv.key, str(kv.value)) for kv in point.attributes))
                                latest[key] = value
                            else:
                                total += value
        return total + sum(latest.values())

    def data_types(self, scope: str, name: str) -> set:
        return {
            metric.WhichOneof("data")
            for request in self.metrics
            for resource_metrics in request.resource_metrics
            for scope_metrics in resource_metrics.scope_metrics
            if scope_metrics.scope.name == scope
            for metric in scope_metrics.metrics
            if metric.name == name
        }

    def spans(self) -> List:
        return [
            span
            for request in self.traces
            for resource_spans in request.resource_spans
            for scope_spans in resource_spans.scope_spans
            for span in scope_spans.spans
        ]


class TestCloudWatchApmModeExport(TestCase):
    def setUp(self):
        self.app_signals = _Receiver()  # stands in for the CloudWatch agent's :4316
        self.otlp = _Receiver()  # stands in for the CloudWatch agent's :4318
        self.addCleanup(self.app_signals.stop)
        self.addCleanup(self.otlp.stop)
        patcher = patch.object(configurator, "_cloudwatch_span_metrics_registered", False)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _operator_like_env(self, mode: Optional[str], **overrides: Optional[str]) -> Dict[str, str]:
        """Application Signals settings as the CloudWatch agent operator sets them, with the :4316 endpoints pointing
        at the fake receiver. ``None`` in ``overrides`` removes a variable."""
        env = {
            "OTEL_AWS_APPLICATION_SIGNALS_ENABLED": "true",
            "OTEL_AWS_APPLICATION_SIGNALS_RUNTIME_ENABLED": "false",
            "OTEL_AWS_APPLICATION_SIGNALS_EXPORTER_ENDPOINT": self.app_signals.url("/v1/metrics"),
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": self.app_signals.url("/v1/traces"),
            "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
            "OTEL_METRICS_EXPORTER": "none",
            "OTEL_LOGS_EXPORTER": "none",
            "OTEL_TRACES_SAMPLER": "always_on",
            "OTEL_AWS_SERVICE_EVENTS_ENABLED": "false",
            "OTEL_METRIC_EXPORT_INTERVAL": "600000",
        }
        if mode is not None:
            env["CLOUDWATCH_APM_MODE"] = mode
        for key, value in overrides.items():
            if value is None:
                env.pop(key, None)
            else:
                env[key] = value
        return env

    def _run(self, env: Dict[str, str], before_spans: Optional[Callable[[], None]] = None) -> Tuple[object, object]:
        """Runs the distro defaults and the configurator (then ``before_spans``, standing in for the instrumentor
        loading), records _SPANS SERVER spans (_FAULTS of them faults), flushes and shuts the providers down. Returns
        the tracer and meter providers."""
        providers = {}
        meter_providers: List[MeterProvider] = []

        def create_meter_provider(*args, **kwargs) -> MeterProvider:
            # Keeps every MeterProvider, including the private one behind the Application Signals metrics, so all are
            # shut down here instead of at interpreter exit, when the receivers are gone.
            meter_providers.append(MeterProvider(*args, **kwargs))
            return meter_providers[-1]

        with patch.dict(os.environ, env, clear=True), patch.object(
            configurator, "MeterProvider", side_effect=create_meter_provider
        ), patch.object(distro, "DEFAULT_SPAN_METRICS_ENDPOINT", self.otlp.url("/v1/metrics")), patch.object(
            distro, "DEFAULT_V2_TRACES_ENDPOINT", self.otlp.url("/v1/traces")
        ), patch.object(
            configurator, "get_aggregated_resources", return_value=Resource.create({"service.name": "apm-mode-test"})
        ), patch.object(
            configurator, "set_tracer_provider", side_effect=lambda p: providers.update(tracer=p)
        ), patch.object(
            configurator, "set_meter_provider", side_effect=lambda p: providers.update(meter=p)
        ):
            distro.AwsOpenTelemetryDistro().configure(apply_patches=False)
            configurator._initialize_components()  # pylint: disable=protected-access
            if before_spans is not None:
                before_spans()

            tracer_provider, meter_provider = providers["tracer"], providers["meter"]
            tracer = tracer_provider.get_tracer("apm-mode-test")
            for index in range(_SPANS):
                with tracer.start_as_current_span(
                    "GET /ping",
                    kind=SpanKind.SERVER,
                    attributes={"http.request.method": "GET", "http.route": "/ping"},
                ) as span:
                    if index < _FAULTS:
                        span.set_attribute("http.response.status_code", 500)
                        span.set_status(Status(StatusCode.ERROR))
                    else:
                        span.set_attribute("http.response.status_code", 200)
            tracer_provider.force_flush()
            tracer_provider.shutdown()
            for created in meter_providers:
                created.shutdown()
        return tracer_provider, meter_provider

    def _assert_application_signals_metrics(self, receiver: _Receiver):
        self.assertEqual(receiver.metric_sum(_APP_SIGNALS_SCOPE, "Latency"), _SPANS)
        self.assertEqual(receiver.metric_sum(_APP_SIGNALS_SCOPE, "Fault"), _SPANS)  # one histogram point per span
        self.assertNotIn(_SPAN_METRICS_SCOPE, receiver.scopes())

    def test_v1_unset_mode_sends_only_application_signals_metrics(self):
        for mode in (None, "v1"):
            with self.subTest(mode=mode):
                self.app_signals.metrics.clear()
                self.app_signals.traces.clear()
                self._run(self._operator_like_env(mode))
                self._assert_application_signals_metrics(self.app_signals)
                self.assertEqual(len(self.app_signals.spans()), _SPANS)
                for span in self.app_signals.spans():
                    self.assertNotIn(_SPAN_MARKER, {attribute.key for attribute in span.attributes})
                self.assertEqual(self.otlp.metrics, [])
                self.assertEqual(self.otlp.traces, [])
                self.assertFalse(configurator.is_cloudwatch_span_metrics_registered())

    def test_dual_sends_application_signals_metrics_and_span_metrics(self):
        # The customer removed OTEL_METRICS_EXPORTER=none, so the mode defaults apply.
        self._run(self._operator_like_env("dual", OTEL_METRICS_EXPORTER=None))

        self._assert_application_signals_metrics(self.app_signals)
        self.assertEqual(set(self.otlp.scopes()), {_SPAN_METRICS_SCOPE})
        self.assertEqual(self.otlp.metric_sum(_SPAN_METRICS_SCOPE, _SPAN_METRICS_CALLS), _SPANS)
        self.assertEqual(self.otlp.metric_sum(_SPAN_METRICS_SCOPE, _SPAN_METRICS_DURATION), _SPANS)
        # Explicit buckets, as the plugin's instrument advises, although the distro defaults OTLP to exponential ones.
        self.assertEqual(self.otlp.data_types(_SPAN_METRICS_SCOPE, _SPAN_METRICS_DURATION), {"histogram"})
        self.assertNotIn(_APP_SIGNALS_SCOPE, self.otlp.scopes())

        spans = self.app_signals.spans()
        self.assertEqual(len(spans), _SPANS)
        for span in spans:
            keys = {attribute.key for attribute in span.attributes}
            self.assertIn(_SPAN_MARKER, keys)
            self.assertIn("aws.local.service", keys)
        self.assertEqual(self.otlp.traces, [])

    def test_dual_with_explicit_metrics_exporter_none_stays_v1(self):
        with self.assertLogs("amazon.opentelemetry.distro.aws_opentelemetry_configurator", level="WARNING") as logs:
            self._run(self._operator_like_env("dual"))

        self.assertIn("CLOUDWATCH_APM_MODE=dual but OTEL_METRICS_EXPORTER=none", "\n".join(logs.output))
        self._assert_application_signals_metrics(self.app_signals)
        for span in self.app_signals.spans():
            self.assertNotIn(_SPAN_MARKER, {attribute.key for attribute in span.attributes})
        self.assertEqual(self.otlp.metrics, [])

    def test_v2_sends_only_span_metrics_and_traces_to_otlp(self):
        self._run(self._operator_like_env("v2", OTEL_METRICS_EXPORTER=None, OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=None))

        self.assertEqual(self.app_signals.metrics, [])
        self.assertEqual(self.app_signals.traces, [])
        self.assertEqual(set(self.otlp.scopes()), {_SPAN_METRICS_SCOPE})
        self.assertEqual(self.otlp.metric_sum(_SPAN_METRICS_SCOPE, _SPAN_METRICS_CALLS), _SPANS)

        spans = self.otlp.spans()
        self.assertEqual(len(spans), _SPANS)
        for span in spans:
            keys = {attribute.key for attribute in span.attributes}
            self.assertIn(_SPAN_MARKER, keys)
            self.assertIn("aws.local.service", keys)

    def test_v2_explicit_traces_endpoint_wins(self):
        self._run(self._operator_like_env("v2", OTEL_METRICS_EXPORTER=None))

        self.assertEqual(self.app_signals.metrics, [])
        self.assertEqual(len(self.app_signals.spans()), _SPANS)
        self.assertEqual(self.otlp.traces, [])
        self.assertEqual(self.otlp.metric_sum(_SPAN_METRICS_SCOPE, _SPAN_METRICS_CALLS), _SPANS)

    def test_v2_span_metrics_see_unsampled_spans(self):
        self._run(
            self._operator_like_env(
                "v2",
                OTEL_METRICS_EXPORTER=None,
                OTEL_TRACES_SAMPLER="traceidratio",
                OTEL_TRACES_SAMPLER_ARG="0",
            )
        )

        self.assertEqual(self.otlp.metric_sum(_SPAN_METRICS_SCOPE, _SPAN_METRICS_CALLS), _SPANS)
        self.assertEqual(self.otlp.spans(), [])
        self.assertEqual(self.app_signals.metrics, [])

    def test_dual_skips_the_standalone_plugin_instrumentor(self):
        plugin_entry_point = EntryPoint(
            name="span_metrics",
            value="plugins.opentelemetry.cloudwatch.span_metrics.instrumentor:SpanMetricsInstrumentor",
            group="opentelemetry_instrumentor",
        )

        def load_plugin():
            # The instrumentor loading after the configurator, as opentelemetry-instrument does it.
            self.assertTrue(configurator.is_cloudwatch_span_metrics_registered())
            distro.AwsOpenTelemetryDistro().load_instrumentor(plugin_entry_point, skip_dep_check=True)

        with patch.object(distro.OpenTelemetryDistro, "load_instrumentor") as base_load:
            self._run(self._operator_like_env("dual", OTEL_METRICS_EXPORTER=None), before_spans=load_plugin)
        base_load.assert_not_called()
        self.assertEqual(self.otlp.metric_sum(_SPAN_METRICS_SCOPE, _SPAN_METRICS_CALLS), _SPANS)
