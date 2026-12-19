# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Tests for CLOUDWATCH_APM_MODE: mode parsing, the dual/v2 environment defaults, and the processor/reader wiring."""

import os
from typing import Dict, List
from unittest import TestCase
from unittest.mock import MagicMock, patch

from amazon.opentelemetry.distro import aws_opentelemetry_configurator as configurator
from amazon.opentelemetry.distro import aws_opentelemetry_distro as distro
from amazon.opentelemetry.distro._vendor.cloudwatch_plugin.span_metrics import SpanMetricsConnector
from amazon.opentelemetry.distro._vendor.cloudwatch_plugin.span_metrics._constants import _SpanMetrics
from amazon.opentelemetry.distro.always_record_sampler import AlwaysRecordSampler
from amazon.opentelemetry.distro.attribute_propagating_span_processor import AttributePropagatingSpanProcessor
from amazon.opentelemetry.distro.aws_span_metrics_processor import AwsSpanMetricsProcessor
from amazon.opentelemetry.distro.cloudwatch_apm_mode import (
    CLOUDWATCH_APM_MODE_CONFIG,
    CloudWatchApmMode,
    is_apm_mode_set,
    resolve_apm_mode,
    resolve_apm_mode_and_warn,
)
from amazon.opentelemetry.distro.scope_based_exporter import ScopeBasedPeriodicExportingMetricReader
from amazon.opentelemetry.distro.scope_based_filtering_view import ScopeBasedRetainingView
from opentelemetry.environment_variables import OTEL_METRICS_EXPORTER
from opentelemetry.sdk.environment_variables import (
    OTEL_EXPORTER_OTLP_METRICS_ENDPOINT,
    OTEL_EXPORTER_OTLP_METRICS_PROTOCOL,
    OTEL_EXPORTER_OTLP_PROTOCOL,
    OTEL_EXPORTER_OTLP_TRACES_ENDPOINT,
)
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, MetricExporter, MetricExportResult
from opentelemetry.sdk.metrics.view import View
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF
from opentelemetry.trace import SpanKind
from opentelemetry.util._importlib_metadata import EntryPoint

_APP_SIGNALS_ENABLED = {"OTEL_AWS_APPLICATION_SIGNALS_ENABLED": "true"}
_LOGGER = "amazon.opentelemetry.distro.aws_opentelemetry_configurator"
_PLUGIN_ENTRY_POINT = EntryPoint(
    name="span_metrics",
    value="plugins.opentelemetry.cloudwatch.span_metrics.instrumentor:SpanMetricsInstrumentor",
    group="opentelemetry_instrumentor",
)


def _env(**values: str) -> Dict[str, str]:
    env = dict(_APP_SIGNALS_ENABLED)
    env.update(values)
    return env


def _processor_types(tracer_provider: TracerProvider) -> List[type]:
    # pylint: disable=protected-access
    return [type(processor) for processor in tracer_provider._active_span_processor._span_processors]


class TestCloudWatchApmModeParsing(TestCase):
    def test_unset_and_empty_resolve_to_v1(self):
        for env in ({}, {CLOUDWATCH_APM_MODE_CONFIG: ""}, {CLOUDWATCH_APM_MODE_CONFIG: "  "}):
            with self.subTest(env=env), patch.dict(os.environ, env, clear=True):
                self.assertIs(resolve_apm_mode(), CloudWatchApmMode.V1)
                self.assertIs(resolve_apm_mode_and_warn(), CloudWatchApmMode.V1)
                self.assertFalse(is_apm_mode_set())

    def test_values_are_case_insensitive_and_stripped(self):
        cases = {
            "v1": CloudWatchApmMode.V1,
            "V1": CloudWatchApmMode.V1,
            "dual": CloudWatchApmMode.DUAL,
            " DuAl ": CloudWatchApmMode.DUAL,
            "v2": CloudWatchApmMode.V2,
            "V2": CloudWatchApmMode.V2,
        }
        for value, expected in cases.items():
            with self.subTest(value=value), patch.dict(os.environ, {CLOUDWATCH_APM_MODE_CONFIG: value}, clear=True):
                self.assertIs(resolve_apm_mode(), expected)
                self.assertTrue(is_apm_mode_set())

    def test_invalid_value_warns_and_falls_back_to_v1(self):
        with patch.dict(os.environ, {CLOUDWATCH_APM_MODE_CONFIG: "v3"}, clear=True):
            self.assertIs(resolve_apm_mode(), CloudWatchApmMode.V1)
            with self.assertLogs("amazon.opentelemetry.distro.cloudwatch_apm_mode", level="WARNING") as logs:
                self.assertIs(resolve_apm_mode_and_warn(), CloudWatchApmMode.V1)
        self.assertIn('Invalid CLOUDWATCH_APM_MODE value "v3"; expected v1, dual or v2. Using v1.', logs.output[0])

    def test_mode_capabilities(self):
        self.assertTrue(CloudWatchApmMode.V1.emits_application_signals_metrics)
        self.assertFalse(CloudWatchApmMode.V1.emits_span_metrics)
        self.assertTrue(CloudWatchApmMode.DUAL.emits_application_signals_metrics)
        self.assertTrue(CloudWatchApmMode.DUAL.emits_span_metrics)
        self.assertFalse(CloudWatchApmMode.V2.emits_application_signals_metrics)
        self.assertTrue(CloudWatchApmMode.V2.emits_span_metrics)
        self.assertEqual([mode.config_value for mode in CloudWatchApmMode], ["v1", "dual", "v2"])


class TestCloudWatchApmModeDefaults(TestCase):
    """The distro's environment defaults for dual and v2 (``_set_apm_mode_defaults``)."""

    def _defaults(self, env: Dict[str, str]) -> Dict[str, str]:
        with patch.dict(os.environ, env, clear=True):
            distro._set_apm_mode_defaults()  # pylint: disable=protected-access
            return dict(os.environ)

    def test_v1_sets_nothing(self):
        for env in (_env(), _env(CLOUDWATCH_APM_MODE="v1"), _env(CLOUDWATCH_APM_MODE="invalid")):
            with self.subTest(env=env):
                self.assertEqual(self._defaults(env), env)

    def test_dual_defaults(self):
        result = self._defaults(_env(CLOUDWATCH_APM_MODE="dual"))
        self.assertEqual(result[OTEL_METRICS_EXPORTER], "otlp")
        self.assertEqual(result[OTEL_EXPORTER_OTLP_METRICS_PROTOCOL], "http/protobuf")
        self.assertEqual(result[OTEL_EXPORTER_OTLP_METRICS_ENDPOINT], "http://localhost:4318/v1/metrics")
        self.assertNotIn(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, result)
        self.assertNotIn(OTEL_EXPORTER_OTLP_PROTOCOL, result)

    def test_v2_defaults_include_traces_endpoint(self):
        result = self._defaults(_env(CLOUDWATCH_APM_MODE="v2"))
        self.assertEqual(result[OTEL_METRICS_EXPORTER], "otlp")
        self.assertEqual(result[OTEL_EXPORTER_OTLP_METRICS_PROTOCOL], "http/protobuf")
        self.assertEqual(result[OTEL_EXPORTER_OTLP_METRICS_ENDPOINT], "http://localhost:4318/v1/metrics")
        self.assertEqual(result[OTEL_EXPORTER_OTLP_TRACES_ENDPOINT], "http://localhost:4318/v1/traces")

    def test_explicit_values_win(self):
        explicit = {
            OTEL_METRICS_EXPORTER: "none",
            OTEL_EXPORTER_OTLP_METRICS_PROTOCOL: "http/protobuf",
            OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: "http://collector:4318/v1/metrics",
            OTEL_EXPORTER_OTLP_TRACES_ENDPOINT: "http://collector:4316/v1/traces",
        }
        for mode in ("dual", "v2"):
            with self.subTest(mode=mode):
                env = _env(CLOUDWATCH_APM_MODE=mode, **explicit)
                self.assertEqual(self._defaults(env), env)

    def test_empty_values_count_as_unset(self):
        result = self._defaults(
            _env(
                CLOUDWATCH_APM_MODE="v2",
                OTEL_METRICS_EXPORTER="",
                OTEL_EXPORTER_OTLP_ENDPOINT=" ",
                OTEL_EXPORTER_OTLP_METRICS_ENDPOINT="",
                OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="",
            )
        )
        self.assertEqual(result[OTEL_METRICS_EXPORTER], "otlp")
        self.assertEqual(result[OTEL_EXPORTER_OTLP_METRICS_ENDPOINT], "http://localhost:4318/v1/metrics")
        self.assertEqual(result[OTEL_EXPORTER_OTLP_TRACES_ENDPOINT], "http://localhost:4318/v1/traces")

    def test_generic_endpoint_counts_as_explicit(self):
        result = self._defaults(_env(CLOUDWATCH_APM_MODE="v2", OTEL_EXPORTER_OTLP_ENDPOINT="http://collector:4318"))
        self.assertNotIn(OTEL_EXPORTER_OTLP_METRICS_ENDPOINT, result)
        self.assertNotIn(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, result)
        self.assertEqual(result[OTEL_METRICS_EXPORTER], "otlp")

    def test_generic_protocol_counts_as_explicit(self):
        result = self._defaults(_env(CLOUDWATCH_APM_MODE="dual", OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"))
        self.assertNotIn(OTEL_EXPORTER_OTLP_METRICS_PROTOCOL, result)
        self.assertEqual(result[OTEL_EXPORTER_OTLP_METRICS_ENDPOINT], "http://localhost:4318/v1/metrics")

    def test_grpc_gets_no_http_endpoint_default(self):
        result = self._defaults(_env(CLOUDWATCH_APM_MODE="v2", OTEL_EXPORTER_OTLP_PROTOCOL="grpc"))
        self.assertNotIn(OTEL_EXPORTER_OTLP_METRICS_PROTOCOL, result)
        self.assertNotIn(OTEL_EXPORTER_OTLP_METRICS_ENDPOINT, result)
        self.assertNotIn(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, result)

        result = self._defaults(_env(CLOUDWATCH_APM_MODE="v2", OTEL_EXPORTER_OTLP_TRACES_PROTOCOL="grpc"))
        self.assertEqual(result[OTEL_EXPORTER_OTLP_METRICS_ENDPOINT], "http://localhost:4318/v1/metrics")
        self.assertNotIn(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, result)

    def test_ignored_without_application_signals(self):
        disabled = {CLOUDWATCH_APM_MODE_CONFIG: "v2", "OTEL_AWS_APPLICATION_SIGNALS_ENABLED": "false"}
        for env in ({CLOUDWATCH_APM_MODE_CONFIG: "v2"}, disabled):
            with self.subTest(env=env):
                self.assertEqual(self._defaults(env), env)

    def test_ignored_on_lambda(self):
        env = _env(CLOUDWATCH_APM_MODE="v2", AWS_LAMBDA_FUNCTION_NAME="my-function")
        self.assertEqual(self._defaults(env), env)

    def test_distro_configure_applies_defaults(self):
        with patch.dict(os.environ, _env(CLOUDWATCH_APM_MODE="v2"), clear=True):
            distro.AwsOpenTelemetryDistro().configure(apply_patches=False)
            self.assertEqual(os.environ[OTEL_METRICS_EXPORTER], "otlp")
            self.assertEqual(os.environ[OTEL_EXPORTER_OTLP_PROTOCOL], "http/protobuf")
            self.assertEqual(os.environ[OTEL_EXPORTER_OTLP_METRICS_ENDPOINT], "http://localhost:4318/v1/metrics")
            self.assertEqual(os.environ[OTEL_EXPORTER_OTLP_TRACES_ENDPOINT], "http://localhost:4318/v1/traces")

    def test_distro_configure_keeps_a_customer_grpc_protocol(self):
        with patch.dict(os.environ, _env(CLOUDWATCH_APM_MODE="v2", OTEL_EXPORTER_OTLP_PROTOCOL="grpc"), clear=True):
            distro.AwsOpenTelemetryDistro().configure(apply_patches=False)
            self.assertEqual(os.environ[OTEL_EXPORTER_OTLP_PROTOCOL], "grpc")
            self.assertNotIn(OTEL_EXPORTER_OTLP_METRICS_PROTOCOL, os.environ)
            self.assertNotIn(OTEL_EXPORTER_OTLP_METRICS_ENDPOINT, os.environ)
            self.assertNotIn(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, os.environ)

    def test_agent_observability_defaults_take_precedence(self):
        env = _env(CLOUDWATCH_APM_MODE="v2", AGENT_OBSERVABILITY_ENABLED="true", AWS_REGION="us-east-1")
        with patch.dict(os.environ, env, clear=True):
            distro.AwsOpenTelemetryDistro().configure(apply_patches=False)
            self.assertEqual(os.environ[OTEL_METRICS_EXPORTER], "awsemf")
            self.assertEqual(
                os.environ[OTEL_EXPORTER_OTLP_TRACES_ENDPOINT], "https://xray.us-east-1.amazonaws.com/v1/traces"
            )


class TestCloudWatchApmModeWiring(TestCase):
    def setUp(self):
        patcher = patch.object(configurator, "_cloudwatch_span_metrics_registered", False)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _register(self, mode: CloudWatchApmMode, env: Dict[str, str], has_metric_readers: bool = True):
        tracer_provider = TracerProvider()
        reader = InMemoryMetricReader()
        meter_provider = MeterProvider(metric_readers=[reader])
        with patch.dict(os.environ, env, clear=True):
            configurator._register_cloudwatch_span_metrics(  # pylint: disable=protected-access
                mode, tracer_provider, meter_provider, has_metric_readers
            )
        return tracer_provider, reader

    def test_resolve_and_log_apm_mode(self):
        with patch.dict(os.environ, _env(CLOUDWATCH_APM_MODE="Dual"), clear=True):
            with self.assertLogs(_LOGGER, level="INFO") as logs:
                self.assertIs(configurator._resolve_and_log_apm_mode(), CloudWatchApmMode.DUAL)
        self.assertIn("CloudWatch APM mode: dual", "\n".join(logs.output))

        with patch.dict(os.environ, _env(), clear=True):
            with self.assertLogs(_LOGGER, level="INFO") as logs:
                self.assertIs(configurator._resolve_and_log_apm_mode(), CloudWatchApmMode.V1)
        self.assertIn("CloudWatch APM mode: v1", "\n".join(logs.output))

    def test_resolve_ignores_mode_without_application_signals(self):
        with patch.dict(os.environ, {CLOUDWATCH_APM_MODE_CONFIG: "v2"}, clear=True):
            with self.assertNoLogs(_LOGGER, level="INFO"):
                self.assertIs(configurator._resolve_and_log_apm_mode(), CloudWatchApmMode.V1)
            self.assertIs(configurator._get_apm_mode(), CloudWatchApmMode.V1)

    def test_resolve_ignores_mode_on_lambda_with_info(self):
        with patch.dict(os.environ, _env(CLOUDWATCH_APM_MODE="v2", AWS_LAMBDA_FUNCTION_NAME="fn"), clear=True):
            with self.assertLogs(_LOGGER, level="INFO") as logs:
                self.assertIs(configurator._resolve_and_log_apm_mode(), CloudWatchApmMode.V1)
            self.assertIs(configurator._get_apm_mode(), CloudWatchApmMode.V1)
        self.assertIn("CLOUDWATCH_APM_MODE is ignored on AWS Lambda; Lambda behavior is unchanged.", logs.output[0])

        env = {CLOUDWATCH_APM_MODE_CONFIG: "v2", "AWS_LAMBDA_FUNCTION_NAME": "fn"}  # without Application Signals
        with patch.dict(os.environ, env, clear=True):
            with self.assertLogs(_LOGGER, level="INFO") as logs:
                self.assertIs(configurator._resolve_and_log_apm_mode(), CloudWatchApmMode.V1)
        self.assertIn("CLOUDWATCH_APM_MODE is ignored on AWS Lambda", logs.output[0])

    def test_v1_registers_nothing(self):
        tracer_provider, _ = self._register(CloudWatchApmMode.V1, _env(OTEL_METRICS_EXPORTER="otlp"))
        self.assertNotIn(SpanMetricsConnector, _processor_types(tracer_provider))
        self.assertFalse(configurator.is_cloudwatch_span_metrics_registered())

    def test_dual_and_v2_register_the_span_metrics_processor(self):
        for mode in (CloudWatchApmMode.DUAL, CloudWatchApmMode.V2):
            with self.subTest(mode=mode):
                tracer_provider, reader = self._register(mode, _env(OTEL_METRICS_EXPORTER="otlp"))
                self.assertEqual(_processor_types(tracer_provider).count(SpanMetricsConnector), 1)
                self.assertTrue(configurator.is_cloudwatch_span_metrics_registered())

                with tracer_provider.get_tracer(__name__).start_as_current_span(
                    "GET /ping", kind=SpanKind.SERVER
                ) as recorded:
                    pass
                self.assertEqual(recorded.attributes[_SpanMetrics.SCHEMA], _SpanMetrics.SCHEMA_VERSION)
                scopes = {
                    scope_metrics.scope.name: [metric.name for metric in scope_metrics.metrics]
                    for resource_metrics in reader.get_metrics_data().resource_metrics
                    for scope_metrics in resource_metrics.scope_metrics
                }
                self.assertEqual(
                    sorted(scopes[_SpanMetrics.SCOPE_NAME]), [_SpanMetrics.CALLS_NAME, _SpanMetrics.DURATION_NAME]
                )

    def test_metrics_exporter_none_disables_span_metrics_with_warning(self):
        for value in ("none", " NONE ", "otlp,none", ""):
            with self.subTest(value=value), patch.object(configurator, "_cloudwatch_span_metrics_registered", False):
                with self.assertLogs(_LOGGER, level="WARNING") as logs:
                    tracer_provider, _ = self._register(CloudWatchApmMode.DUAL, _env(OTEL_METRICS_EXPORTER=value))
                self.assertNotIn(SpanMetricsConnector, _processor_types(tracer_provider))
                self.assertFalse(configurator.is_cloudwatch_span_metrics_registered())
                self.assertIn("CLOUDWATCH_APM_MODE=dual but OTEL_METRICS_EXPORTER=", logs.output[0])
                self.assertIn("span metrics are disabled", logs.output[0])

    def test_no_metrics_reader_disables_span_metrics_with_warning(self):
        with self.assertLogs(_LOGGER, level="WARNING") as logs:
            tracer_provider, _ = self._register(
                CloudWatchApmMode.DUAL, _env(OTEL_METRICS_EXPORTER="awsemf"), has_metric_readers=False
            )
        self.assertNotIn(SpanMetricsConnector, _processor_types(tracer_provider))
        self.assertFalse(configurator.is_cloudwatch_span_metrics_registered())
        self.assertIn("no metrics exporter is active for OTEL_METRICS_EXPORTER=awsemf", logs.output[0])

    def test_vendored_import_failure_disables_span_metrics_only(self):
        configurator._import_vendored_span_metrics.cache_clear()  # pylint: disable=protected-access
        self.addCleanup(configurator._import_vendored_span_metrics.cache_clear)  # pylint: disable=protected-access
        with patch.object(configurator, "importlib", MagicMock(import_module=MagicMock(side_effect=ImportError("x")))):
            with self.assertLogs(_LOGGER, level="WARNING") as logs:
                tracer_provider, _ = self._register(CloudWatchApmMode.DUAL, _env(OTEL_METRICS_EXPORTER="otlp"))
                views = self._init_metrics_views(_env(CLOUDWATCH_APM_MODE="dual", OTEL_METRICS_EXPORTER="awsemf"))
        self.assertNotIn(SpanMetricsConnector, _processor_types(tracer_provider))
        self.assertFalse(configurator.is_cloudwatch_span_metrics_registered())
        self.assertFalse([view for view in views if view._instrument_name == _SpanMetrics.DURATION_NAME])
        # Logged once, and v1's view selection applies.
        self.assertEqual(sum("could not be loaded" in line for line in logs.output), 1)
        self.assertTrue([view for view in views if isinstance(view, ScopeBasedRetainingView)])

    def test_spans_are_marked_only_with_the_otlp_metrics_exporter(self):
        for value, marked in (("otlp", True), ("console,otlp", True), ("console", False), ("awsemf", False)):
            with self.subTest(value=value), patch.object(configurator, "_cloudwatch_span_metrics_registered", False):
                with self.assertLogs(_LOGGER, level="INFO") as logs:
                    tracer_provider, _ = self._register(CloudWatchApmMode.V2, _env(OTEL_METRICS_EXPORTER=value))
                self.assertEqual(_processor_types(tracer_provider).count(SpanMetricsConnector), 1)
                with tracer_provider.get_tracer(__name__).start_as_current_span(
                    "GET /ping", kind=SpanKind.SERVER
                ) as recorded:
                    pass
                self.assertEqual(_SpanMetrics.SCHEMA in recorded.attributes, marked)
                self.assertEqual(any("spans are not marked" in line for line in logs.output), not marked)

    def _init_metrics_views(self, env: Dict[str, str]) -> List[View]:
        class _FakeEmfExporter(MetricExporter):  # stands in for an enabled _AutoAwsEmfExporter
            enabled = True

            def __init__(self):
                super().__init__()

            def export(self, metrics_data, timeout_millis: float = 10_000, **kwargs) -> MetricExportResult:
                return MetricExportResult.SUCCESS

            def force_flush(self, timeout_millis: float = 10_000) -> bool:
                return True

            def shutdown(self, timeout_millis: float = 30_000, **kwargs) -> None:
                pass

        created = {}

        def create_meter_provider(**kwargs):
            created.update(kwargs)
            return MeterProvider()

        with patch.dict(os.environ, env, clear=True), patch.object(
            configurator, "_AutoAwsEmfExporter", _FakeEmfExporter
        ), patch.object(configurator, "MeterProvider", side_effect=create_meter_provider), patch.object(
            configurator, "set_meter_provider"
        ):
            _, has_metric_readers = configurator._init_metrics(  # pylint: disable=protected-access
                {"awsemf": _FakeEmfExporter}
            )
        self.assertTrue(has_metric_readers)
        for reader in created["metric_readers"]:
            reader.shutdown()
        return created["views"]

    def test_dual_with_emf_keeps_the_span_metrics_scope(self):
        views = self._init_metrics_views(_env(CLOUDWATCH_APM_MODE="dual", OTEL_METRICS_EXPORTER="awsemf"))
        self.assertTrue(views)
        self.assertFalse([view for view in views if isinstance(view, ScopeBasedRetainingView)])
        # v1 keeps its view selection.
        views = self._init_metrics_views(_env(OTEL_METRICS_EXPORTER="awsemf"))
        self.assertTrue([view for view in views if isinstance(view, ScopeBasedRetainingView)])

    def _span_processors(self, env: Dict[str, str]) -> List[type]:
        tracer_provider = TracerProvider()
        # No exporting reader for the Application Signals metrics: nothing is exported from these tests.
        with patch.dict(os.environ, env, clear=True), patch.object(
            configurator, "PeriodicExportingMetricReader", MagicMock()
        ), patch.object(configurator, "MeterProvider", side_effect=lambda **kwargs: MeterProvider()):
            configurator._customize_span_processors(  # pylint: disable=protected-access
                tracer_provider, Resource.get_empty(), ALWAYS_OFF
            )
        return _processor_types(tracer_provider)

    def test_v1_processors_are_unchanged(self):
        unset = self._span_processors(_env())
        for mode in ("v1", "invalid"):
            with self.subTest(mode=mode):
                self.assertEqual(self._span_processors(_env(CLOUDWATCH_APM_MODE=mode)), unset)
        self.assertIn(AwsSpanMetricsProcessor, unset)

    def test_dual_keeps_and_v2_drops_application_signals_metrics(self):
        dual = self._span_processors(_env(CLOUDWATCH_APM_MODE="dual"))
        v2 = self._span_processors(_env(CLOUDWATCH_APM_MODE="v2"))
        self.assertIn(AwsSpanMetricsProcessor, dual)
        self.assertNotIn(AwsSpanMetricsProcessor, v2)
        self.assertIn(AttributePropagatingSpanProcessor, v2)

    def test_lambda_ignores_v2(self):
        env = _env(CLOUDWATCH_APM_MODE="v2", AWS_LAMBDA_FUNCTION_NAME="fn")
        self.assertEqual(self._span_processors(env), self._span_processors(_env(AWS_LAMBDA_FUNCTION_NAME="fn")))

    def test_v2_keeps_the_record_forcing_sampler(self):
        for mode in ("v1", "dual", "v2"):
            with self.subTest(mode=mode), patch.dict(os.environ, _env(CLOUDWATCH_APM_MODE=mode), clear=True):
                self.assertIsInstance(configurator._customize_sampler(ALWAYS_OFF), AlwaysRecordSampler)

    def _runtime_readers(self, env: Dict[str, str]):
        readers, views = [], []
        with patch.dict(os.environ, env, clear=True):
            configurator._customize_metric_exporters(readers, views)  # pylint: disable=protected-access
        return readers, views

    def test_v2_has_no_application_signals_runtime_reader(self):
        readers, views = self._runtime_readers(_env(CLOUDWATCH_APM_MODE="v2"))
        self.assertEqual(readers, [])
        # The runtime views still shape the runtime metrics on the standard exporter, without keeping only them.
        v1_readers, v1_views = self._runtime_readers(_env())
        for reader in v1_readers:
            reader.shutdown()
        self.assertTrue(views)
        self.assertFalse([view for view in views if isinstance(view, ScopeBasedRetainingView)])
        self.assertEqual(
            [type(view) for view in views],
            [type(view) for view in v1_views if not isinstance(view, ScopeBasedRetainingView)],
        )
        no_runtime = _env(CLOUDWATCH_APM_MODE="v2", OTEL_AWS_APPLICATION_SIGNALS_RUNTIME_ENABLED="false")
        self.assertEqual(self._runtime_readers(no_runtime), ([], []))
        for mode in ("v1", "dual"):
            with self.subTest(mode=mode):
                readers, views = self._runtime_readers(_env(CLOUDWATCH_APM_MODE=mode))
                self.assertEqual([type(reader) for reader in readers], [ScopeBasedPeriodicExportingMetricReader])
                self.assertTrue(all(isinstance(view, View) for view in views))
                for reader in readers:
                    reader.shutdown()


class TestCloudWatchPluginInstrumentorSkip(TestCase):
    def _load(self, registered: bool, entry_point: EntryPoint) -> MagicMock:
        with patch.object(configurator, "_cloudwatch_span_metrics_registered", registered), patch.object(
            distro.OpenTelemetryDistro, "load_instrumentor"
        ) as base_load:
            distro.AwsOpenTelemetryDistro().load_instrumentor(entry_point, skip_dep_check=True)
        return base_load

    def test_plugin_instrumentor_skipped_when_adot_registered_span_metrics(self):
        with self.assertLogs("amazon.opentelemetry.distro.aws_opentelemetry_distro", level="INFO") as logs:
            base_load = self._load(True, _PLUGIN_ENTRY_POINT)
        base_load.assert_not_called()
        self.assertIn("Skipping the span_metrics instrumentor of cloudwatch-plugin-otel", logs.output[0])

    def test_plugin_instrumentor_loads_when_adot_did_not_register(self):
        base_load = self._load(False, _PLUGIN_ENTRY_POINT)
        base_load.assert_called_once()

    def test_other_instrumentors_are_never_skipped(self):
        other = EntryPoint(
            name="span_metrics",
            value="plugins.opentelemetry.cloudwatch.span_metrics_other:Other",
            group="opentelemetry_instrumentor",
        )
        flask = EntryPoint(
            name="flask",
            value="opentelemetry.instrumentation.flask:FlaskInstrumentor",
            group="opentelemetry_instrumentor",
        )
        for entry_point in (other, flask):
            with self.subTest(entry_point=entry_point.value):
                self._load(True, entry_point).assert_called_once()


class TestCloudWatchApmModeLambdaLiteMode(TestCase):
    def _configure_lite_mode(self, env: Dict[str, str]) -> TracerProvider:
        # pylint: disable=import-outside-toplevel
        from amazon.opentelemetry.distro import opentelemetry_lite_sdk

        env = {"OTEL_PYTHON_DISABLED_INSTRUMENTATIONS": "botocore,requests,urllib3", **env}
        with patch.dict(os.environ, env, clear=True), patch.object(
            opentelemetry_lite_sdk.trace_api, "set_tracer_provider"
        ), patch("opentelemetry.propagate.set_global_textmap"):
            provider = opentelemetry_lite_sdk.configure_lite_mode()
        self.addCleanup(provider.shutdown)
        return provider

    def test_mode_is_ignored_with_info(self):
        with self.assertLogs("amazon.opentelemetry.distro.opentelemetry_lite_sdk", level="INFO") as logs:
            self._configure_lite_mode(_env(CLOUDWATCH_APM_MODE="v2", AWS_LAMBDA_FUNCTION_NAME="fn"))
        self.assertIn("CLOUDWATCH_APM_MODE is ignored on AWS Lambda; Lambda behavior is unchanged.", logs.output[0])

    def test_no_log_without_mode(self):
        with self.assertNoLogs("amazon.opentelemetry.distro.opentelemetry_lite_sdk", level="INFO"):
            self._configure_lite_mode(_env(AWS_LAMBDA_FUNCTION_NAME="fn"))
