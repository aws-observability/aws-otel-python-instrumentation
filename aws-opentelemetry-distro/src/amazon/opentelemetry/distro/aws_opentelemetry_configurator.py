# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# Modifications Copyright The OpenTelemetry Authors. Licensed under the Apache License 2.0 License.

# pylint: disable=too-many-lines

import importlib
import logging
import os
import re
from functools import lru_cache
from importlib.metadata import version
from logging import Logger, getLogger
from pathlib import Path
from types import ModuleType
from typing import ClassVar, Dict, List, Optional, Tuple, Type, Union

import yaml
from typing_extensions import override

from amazon.opentelemetry.distro._aws_attribute_keys import AWS_LOCAL_SERVICE, AWS_SERVICE_TYPE
from amazon.opentelemetry.distro._aws_resource_attribute_configurator import get_service_attribute
from amazon.opentelemetry.distro._utils import (
    AWS_DNS_SUFFIX_PATTERN,
    get_aws_session,
    is_agent_observability_enabled,
    is_lambda_environment,
)
from amazon.opentelemetry.distro.always_record_sampler import AlwaysRecordSampler
from amazon.opentelemetry.distro.attribute_propagating_span_processor_builder import (
    AttributePropagatingSpanProcessorBuilder,
)
from amazon.opentelemetry.distro.attribute_redacting_span_processor import AttributeRedactingSpanProcessor
from amazon.opentelemetry.distro.aws_batch_unsampled_span_processor import BatchUnsampledSpanProcessor
from amazon.opentelemetry.distro.aws_lambda_span_processor import AwsLambdaSpanProcessor
from amazon.opentelemetry.distro.aws_metric_attributes_span_exporter_builder import (
    AwsMetricAttributesSpanExporterBuilder,
)
from amazon.opentelemetry.distro.aws_span_metrics_processor_builder import AwsSpanMetricsProcessorBuilder
from amazon.opentelemetry.distro.cloudwatch_apm_mode import (
    CLOUDWATCH_APM_MODE_CONFIG,
    CloudWatchApmMode,
    is_apm_mode_set,
    resolve_apm_mode,
    resolve_apm_mode_and_warn,
)
from amazon.opentelemetry.distro.exporter.aws.metrics._auto_aws_emf_exporter import _AutoAwsEmfExporter
from amazon.opentelemetry.distro.exporter.console.logs.compact_console_log_exporter import (
    CompactConsoleLogRecordExporter,
)
from amazon.opentelemetry.distro.exporter.otlp.aws.logs._log_header_config import fetch_otlp_logs_header
from amazon.opentelemetry.distro.gen_ai_nested_client_span_processor import GenAINestedClientSpanProcessor
from amazon.opentelemetry.distro.otlp_udp_exporter import OTLPUdpSpanExporter
from amazon.opentelemetry.distro.sampler._aws_xray_adaptive_sampling_config import (
    _AnomalyCaptureLimit,
    _AnomalyConditions,
    _AWSXRayAdaptiveSamplingConfig,
    _UsageType,
)
from amazon.opentelemetry.distro.sampler.aws_xray_remote_sampler import AwsXRayRemoteSampler
from amazon.opentelemetry.distro.scope_based_exporter import ScopeBasedPeriodicExportingMetricReader
from amazon.opentelemetry.distro.scope_based_filtering_view import ScopeBasedRetainingView
from opentelemetry._logs import get_logger_provider, set_logger_provider
from opentelemetry.environment_variables import OTEL_METRICS_EXPORTER
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter as OTLPHttpOTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.metrics import set_meter_provider
from opentelemetry.processor.baggage import BaggageSpanProcessor
from opentelemetry.sdk._configuration import (
    _get_exporter_names,
    _get_id_generator,
    _get_sampler,
    _import_exporters,
    _import_id_generator,
    _import_sampler,
    _OTelSDKConfigurator,
    _overwrite_logging_config_fns,
)
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor, ConsoleLogRecordExporter, LogRecordExporter
from opentelemetry.sdk.environment_variables import (
    _OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED as OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED,
)
from opentelemetry.sdk.environment_variables import (
    OTEL_EXPORTER_OTLP_ENDPOINT,
    OTEL_EXPORTER_OTLP_HEADERS,
    OTEL_EXPORTER_OTLP_LOGS_ENDPOINT,
    OTEL_EXPORTER_OTLP_LOGS_HEADERS,
    OTEL_EXPORTER_OTLP_METRICS_ENDPOINT,
    OTEL_EXPORTER_OTLP_METRICS_HEADERS,
    OTEL_EXPORTER_OTLP_METRICS_PROTOCOL,
    OTEL_EXPORTER_OTLP_PROTOCOL,
    OTEL_EXPORTER_OTLP_TRACES_ENDPOINT,
    OTEL_EXPORTER_OTLP_TRACES_HEADERS,
    OTEL_METRIC_EXPORT_INTERVAL,
    OTEL_TRACES_SAMPLER_ARG,
)
from opentelemetry.sdk.extension.aws.resource.ec2 import AwsEc2ResourceDetector
from opentelemetry.sdk.extension.aws.resource.ecs import AwsEcsResourceDetector
from opentelemetry.sdk.extension.aws.resource.eks import AwsEksResourceDetector
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics._internal.instrument import (
    Counter,
    Histogram,
    ObservableCounter,
    ObservableGauge,
    ObservableUpDownCounter,
    UpDownCounter,
)
from opentelemetry.sdk.metrics.export import (
    AggregationTemporality,
    MetricExporter,
    MetricReader,
    PeriodicExportingMetricReader,
)
from opentelemetry.sdk.metrics.view import ExplicitBucketHistogramAggregation, LastValueAggregation, View
from opentelemetry.sdk.resources import Resource, get_aggregated_resources
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter
from opentelemetry.sdk.trace.id_generator import IdGenerator
from opentelemetry.sdk.trace.sampling import Sampler
from opentelemetry.semconv.resource import ResourceAttributes
from opentelemetry.trace import set_tracer_provider

DEPRECATED_APP_SIGNALS_ENABLED_CONFIG = "OTEL_AWS_APP_SIGNALS_ENABLED"
APPLICATION_SIGNALS_ENABLED_CONFIG = "OTEL_AWS_APPLICATION_SIGNALS_ENABLED"
APPLICATION_SIGNALS_RUNTIME_ENABLED_CONFIG = "OTEL_AWS_APPLICATION_SIGNALS_RUNTIME_ENABLED"
DEPRECATED_APP_SIGNALS_EXPORTER_ENDPOINT_CONFIG = "OTEL_AWS_APP_SIGNALS_EXPORTER_ENDPOINT"
APPLICATION_SIGNALS_EXPORTER_ENDPOINT_CONFIG = "OTEL_AWS_APPLICATION_SIGNALS_EXPORTER_ENDPOINT"
DEFAULT_METRIC_EXPORT_INTERVAL = 60000.0
AWS_XRAY_DAEMON_ADDRESS_CONFIG = "AWS_XRAY_DAEMON_ADDRESS"
OTEL_AWS_PYTHON_DEFER_TO_WORKERS_ENABLED_CONFIG = "OTEL_AWS_PYTHON_DEFER_TO_WORKERS_ENABLED"
SYSTEM_METRICS_INSTRUMENTATION_SCOPE_NAME = "opentelemetry.instrumentation.system_metrics"

# Normalized metrics-destination messages. Kept verbatim from the ADOT Java implementation
# (PR #1456) so the two distributions emit identical wording for the same condition.
OTLP_SIGV4_EXPORTER_SELECTED_LOG = (
    "Using the CloudWatch OTLP metrics exporter; destination=CloudWatch Metrics OTLP endpoint; "
    "authentication=ADOT SigV4."
)
OTLP_CONFIGURED_AUTH_EXPORTER_SELECTED_LOG = (
    "Using the CloudWatch OTLP metrics exporter; destination=CloudWatch Metrics OTLP endpoint; "
    "authentication=signal-specific Authorization header; ADOT SigV4=disabled."
)
AWS_XRAY_ADAPTIVE_SAMPLING_CONFIG = "AWS_XRAY_ADAPTIVE_SAMPLING_CONFIG"

OTEL_BAGGAGE_SPAN_ATTRIBUTE_KEYS = "OTEL_BAGGAGE_SPAN_ATTRIBUTE_KEYS"

XRAY_SERVICE = "xray"
LOGS_SERIVCE = "logs"
METRICS_SERVICE = "monitoring"
AWS_TRACES_OTLP_ENDPOINT_PATTERN = rf"https://xray\.([a-z0-9-]+)\.{AWS_DNS_SUFFIX_PATTERN}/v1/traces$"
AWS_LOGS_OTLP_ENDPOINT_PATTERN = rf"https://logs\.([a-z0-9-]+)\.{AWS_DNS_SUFFIX_PATTERN}/v1/logs$"
AWS_METRICS_OTLP_ENDPOINT_PATTERN = rf"https://monitoring\.([a-z0-9-]+)\.{AWS_DNS_SUFFIX_PATTERN}/v1/metrics$"

# Maps a SigV4 signing service to the endpoint pattern that identifies it. Using an explicit
# mapping rather than a conditional expression keeps each signal independent - the previous
# two-way ternary treated every service that was not xray as logs, which does not extend to a
# third signal.
_AWS_OTLP_ENDPOINT_PATTERNS = {
    XRAY_SERVICE: AWS_TRACES_OTLP_ENDPOINT_PATTERN,
    LOGS_SERIVCE: AWS_LOGS_OTLP_ENDPOINT_PATTERN,
    METRICS_SERVICE: AWS_METRICS_OTLP_ENDPOINT_PATTERN,
}

# UDP package size is not larger than 64KB
LAMBDA_SPAN_EXPORT_BATCH_SIZE = 10

_logger: Logger = getLogger(__name__)

# Whether this process registered the bundled CloudWatch plugin span metrics processor (CLOUDWATCH_APM_MODE=dual or
# v2). The distro then skips the standalone plugin's instrumentor, so span metrics are produced once.
_cloudwatch_span_metrics_registered = False


class AwsOpenTelemetryConfigurator(_OTelSDKConfigurator):
    """
    This AwsOpenTelemetryConfigurator extend _OTelSDKConfigurator configuration with the following change:

    - Use AlwaysRecordSampler to record all spans.
    - Add SpanMetricsProcessor to create metrics.
    - Add AttributePropagatingSpanProcessor to propagate span attributes from parent to child spans.
    - Add AwsMetricAttributesSpanExporter to add more attributes to all spans.

    You can control when these customizations are applied using the environment variable
    OTEL_AWS_APPLICATION_SIGNALS_ENABLED. This flag is disabled by default.
    """

    # pylint: disable=no-self-use
    @override
    def _configure(self, **kwargs):
        if _is_defer_to_workers_enabled() and _is_wsgi_master_process():
            _logger.info(
                "Skipping ADOT initialization since deferral to worker is enabled, and this is a master process."
            )
            return
        _initialize_components()


# The OpenTelemetry Authors code
# Long term, we wish to contribute this to upstream to improve initialization customizability and reduce dependency on
# internal logic.
def _initialize_components():
    trace_exporters, metric_exporters, log_exporters = _import_exporters(
        _get_exporter_names("traces"),
        _get_exporter_names("metrics"),
        _get_exporter_names("logs"),
    )

    id_generator_name = _get_id_generator()
    id_generator = _import_id_generator(id_generator_name)
    # if env var OTEL_RESOURCE_ATTRIBUTES is given, it will read the service_name
    # from the env variable else defaults to "unknown_service"

    auto_resource: Dict[str, any] = {}
    auto_resource = _customize_versions(auto_resource)

    resource_detectors = (
        [
            AwsEc2ResourceDetector(),
            AwsEksResourceDetector(),
            AwsEcsResourceDetector(),
        ]
        if not (is_lambda_environment() or is_agent_observability_enabled())
        else []
    )

    resource = _customize_resource(get_aggregated_resources(resource_detectors).merge(Resource.create(auto_resource)))

    apm_mode = _resolve_and_log_apm_mode()

    sampler_name = _get_sampler()
    sampler = _custom_import_sampler(sampler_name, resource)

    trace_provider = _init_tracing(
        exporters=trace_exporters,
        id_generator=id_generator,
        sampler=sampler,
        resource=resource,
    )

    meter_provider, has_metric_readers = _init_metrics(metric_exporters, resource)
    _register_cloudwatch_span_metrics(apm_mode, trace_provider, meter_provider, has_metric_readers)
    logging_enabled = os.getenv(OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED, "false")
    if logging_enabled.strip().lower() == "true":
        _init_logging(log_exporters, resource)

    # Initialize ServiceEvents instrumentation
    _init_serviceevents(resource)


def _init_serviceevents(resource=None):
    """Initialize ServiceEvents instrumentation if enabled.

    Args:
        resource: OTel Resource object from AWS detectors (EC2/ECS/EKS).
                  Used to extract platform attributes for serviceevents telemetry.
    """
    try:
        if not _is_serviceevents_enabled():
            return

        # Lazy imports: defer the serviceevents package (and its optional deps) until enabled,
        # and avoid an import cycle with this configurator module.
        # pylint: disable=import-outside-toplevel
        from amazon.opentelemetry.distro.serviceevents import ServiceEventsConfig, get_serviceevents_instrumentation
        from amazon.opentelemetry.distro.serviceevents.models.resource_attributes import (
            ResourceAttributes as ServiceEventsResourceAttributes,
        )

        # Extract resource attributes from OTel Resource
        resource_attributes = (
            ServiceEventsResourceAttributes.from_otel_resource(resource)
            if resource
            else ServiceEventsResourceAttributes()
        )

        # Build configuration from environment variables with resource attributes.
        # `config.enabled` mirrors OTEL_AWS_SERVICE_EVENTS_ENABLED directly; the outer
        # bundling gate above has already decided ServiceEvents should run, so flip
        # the inner flag on regardless of whether the env var was set.
        config = ServiceEventsConfig.from_env(resource_attributes=resource_attributes)
        config.enabled = True

        # Endpoint policy:
        # - App Signals enabled: empty/null endpoints default to the 4316 App Signals receiver.
        # - App Signals disabled + ServiceEvents force-enabled: endpoints are required; refuse to init.
        as_enabled = _is_application_signals_enabled()
        if not (config.logs_endpoint or "").strip() or not (config.metrics_endpoint or "").strip():
            if as_enabled:
                if not (config.logs_endpoint or "").strip():
                    config.logs_endpoint = "http://localhost:4316/v1/logs"
                if not (config.metrics_endpoint or "").strip():
                    config.metrics_endpoint = "http://localhost:4316/v1/metrics"
            else:
                _logger.error(
                    "ServiceEvents force-enabled (OTEL_AWS_SERVICE_EVENTS_ENABLED=true) without "
                    "Application Signals, but OTEL_AWS_OTLP_LOGS_ENDPOINT / "
                    "OTEL_AWS_OTLP_METRICS_ENDPOINT are unset or empty. Both are "
                    "required in this mode. Skipping ServiceEvents initialization."
                )
                return

        # Get or create singleton instrumentation instance
        # If already initialized (e.g., by manual init), this will return existing instance
        instrumentation = get_serviceevents_instrumentation(config)
        if instrumentation is None:
            _logger.warning("Failed to get ServiceEvents instrumentation instance")
            return

        # Initialize if not already initialized
        instrumentation.initialize()

        _logger.info("ServiceEvents instrumentation initialized")

    except Exception as exc:  # pylint: disable=broad-exception-caught
        # Don't fail the whole instrumentation if ServiceEvents fails
        _logger.error("Failed to initialize ServiceEvents: %s", exc, exc_info=True)


def _init_logging(
    exporters: dict[str, Type[LogRecordExporter]],
    resource: Optional[Resource] = None,
    setup_logging_handler: bool = True,
):
    provider = LoggerProvider(resource=resource)
    set_logger_provider(provider)

    for _, exporter_class in exporters.items():
        if exporter_class is ConsoleLogRecordExporter and is_lambda_environment():
            exporter_class = CompactConsoleLogRecordExporter
            _logger.debug(
                "Lambda environment detected, using CompactConsoleLogRecordExporter instead of ConsoleLogRecordExporter"
            )
        exporter_args = {}
        _customize_log_record_processor(
            logger_provider=provider, log_exporter=_customize_logs_exporter(exporter_class(**exporter_args))
        )

    if setup_logging_handler:
        # Add OTel handler
        handler = LoggingHandler(level=logging.NOTSET, logger_provider=provider)
        logging.getLogger().addHandler(handler)
        _overwrite_logging_config_fns(handler)


def _init_tracing(
    exporters: Dict[str, Type[SpanExporter]],
    id_generator: IdGenerator = None,
    sampler: Sampler = None,
    resource: Resource = None,
):
    original_sampler = sampler
    sampler = _customize_sampler(original_sampler)

    trace_provider: TracerProvider = TracerProvider(
        id_generator=id_generator,
        sampler=sampler,
        resource=resource,
    )

    # This processor modifies span kind in on_end, so it must run before batch
    # processors to ensure exporters observe the updated kind.
    if is_agent_observability_enabled():
        trace_provider.add_span_processor(GenAINestedClientSpanProcessor())

    # This processor modifies attributes in on_end, so it must run before batch
    # processors to ensure exporters observe the redacted values.
    trace_provider.add_span_processor(AttributeRedactingSpanProcessor())

    for _, exporter_class in exporters.items():
        exporter_args: Dict[str, any] = {}
        span_exporter: SpanExporter = exporter_class(**exporter_args)
        span_exporter = _customize_span_exporter(span_exporter, resource, original_sampler)
        trace_provider.add_span_processor(
            BatchSpanProcessor(span_exporter=span_exporter, max_export_batch_size=_span_export_batch_size())
        )

    _customize_span_processors(trace_provider, resource, original_sampler)

    set_tracer_provider(trace_provider)
    return trace_provider


def _init_metrics(
    exporters_or_readers: Dict[str, Union[Type[MetricExporter], Type[MetricReader]]],
    resource: Resource = None,
) -> Tuple[MeterProvider, bool]:
    """Builds the global MeterProvider. Also returns whether the standard metrics pipeline has a reader, which in
    CLOUDWATCH_APM_MODE dual and v2 exports the span metrics."""
    metric_readers = []
    emf_readers = []
    views = []

    for _, exporter_or_reader_class in exporters_or_readers.items():
        exporter_args = {}

        if issubclass(exporter_or_reader_class, MetricReader):
            metric_readers.append(exporter_or_reader_class(**exporter_args))
        else:
            exporter = exporter_or_reader_class(**exporter_args)
            if isinstance(exporter, _AutoAwsEmfExporter):
                if exporter.enabled:
                    emf_readers.append(PeriodicExportingMetricReader(exporter))
            else:
                metric_readers.append(PeriodicExportingMetricReader(_customize_metric_exporter(exporter)))

    has_metric_readers = bool(metric_readers or emf_readers)
    span_metrics = _import_vendored_span_metrics() if _get_apm_mode().emits_span_metrics else None
    if span_metrics is not None:
        views.append(_span_metrics_duration_view(span_metrics))
    # Preserve runtime view selection: EMF readers have always been added after these views. With span metrics (dual)
    # the EMF readers export them too, so the views must not keep only the runtime metrics then.
    _customize_metric_exporters(
        metric_readers,
        views,
        retain_runtime_only=not metric_readers and not (emf_readers and span_metrics is not None),
    )
    metric_readers.extend(emf_readers)

    provider = MeterProvider(resource=resource, metric_readers=metric_readers, views=views)
    set_meter_provider(provider)
    return provider, has_metric_readers


# END The OpenTelemetry Authors code


_VENDORED_SPAN_METRICS_MODULE = "amazon.opentelemetry.distro._vendor.cloudwatch_plugin.span_metrics"


@lru_cache(maxsize=None)
def _import_vendored_span_metrics() -> Optional[ModuleType]:
    """The bundled CloudWatch plugin span metrics package, imported on first use so that v1 never loads it. If it
    cannot be imported, logs a WARNING (once) and returns None: span metrics are off, the rest of the setup is not
    affected."""
    try:
        importlib.import_module(f"{_VENDORED_SPAN_METRICS_MODULE}._constants")
        return importlib.import_module(_VENDORED_SPAN_METRICS_MODULE)
    except Exception:  # pylint: disable=broad-exception-caught
        _logger.warning(
            "%s: the bundled span metrics processor could not be loaded; span metrics are disabled.",
            CLOUDWATCH_APM_MODE_CONFIG,
            exc_info=True,
        )
        return None


def _span_metrics_duration_view(span_metrics: ModuleType) -> View:
    """Keeps traces.span.metrics.duration on the processor's explicit bucket boundaries. The distro defaults
    OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION to exponential histograms, and the OTLP exporter's
    preferred aggregation would override the instrument's bucket advisory; with the upstream SDK defaults the plugin
    exports these explicit buckets."""
    constants = span_metrics._constants._SpanMetrics  # pylint: disable=protected-access
    return View(
        meter_name=constants.SCOPE_NAME,
        instrument_name=constants.DURATION_NAME,
        aggregation=ExplicitBucketHistogramAggregation(boundaries=constants.DURATION_BUCKET_BOUNDARIES),
    )


def _resolve_and_log_apm_mode() -> CloudWatchApmMode:
    """Resolves CLOUDWATCH_APM_MODE with Application Signals enabled and logs the result once per configuration.

    On AWS Lambda the mode is ignored (Lambda never emits Application Signals metrics from the function), with an INFO
    line when it is set. Without Application Signals it is ignored too."""
    if is_lambda_environment():
        if is_apm_mode_set():
            _logger.info("%s is ignored on AWS Lambda; Lambda behavior is unchanged.", CLOUDWATCH_APM_MODE_CONFIG)
        return CloudWatchApmMode.V1
    if not _is_application_signals_enabled():
        return CloudWatchApmMode.V1
    mode = resolve_apm_mode_and_warn()
    _logger.info("CloudWatch APM mode: %s", mode.config_value)
    return mode


def _get_apm_mode() -> CloudWatchApmMode:
    """The CLOUDWATCH_APM_MODE in effect: v1 unless Application Signals is enabled outside AWS Lambda."""
    if not _is_application_signals_enabled() or is_lambda_environment():
        return CloudWatchApmMode.V1
    return resolve_apm_mode()


def _metrics_exporter_names() -> List[str]:
    return [name.strip().lower() for name in os.environ.get(OTEL_METRICS_EXPORTER, "").split(",") if name.strip()]


def _is_metrics_export_enabled() -> bool:
    """Whether OTEL_METRICS_EXPORTER names at least one exporter and not ``none`` (which upstream also disables)."""
    names = _metrics_exporter_names()
    return bool(names) and "none" not in names


def _register_cloudwatch_span_metrics(
    apm_mode: CloudWatchApmMode,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    has_metric_readers: bool = True,
) -> None:
    """Registers the bundled CloudWatch plugin span metrics processor (dual and v2).

    Its metrics go through the standard metrics pipeline (OTEL_METRICS_EXPORTER, by default OTLP to :4318). Not with
    OTEL_METRICS_EXPORTER=none or without any metrics reader: nothing would export them, and the processor's span
    marker would make the CloudWatch backend skip those spans when it generates span metrics. As in the plugin, spans
    are only marked when the OTLP metrics exporter is configured, the exporter that sends the span metrics to
    CloudWatch."""
    global _cloudwatch_span_metrics_registered  # pylint: disable=global-statement
    if not apm_mode.emits_span_metrics:
        return
    if not _is_metrics_export_enabled():
        _logger.warning(
            "%s=%s but OTEL_METRICS_EXPORTER=%s: span metrics are disabled. Unset OTEL_METRICS_EXPORTER or set it "
            "to otlp.",
            CLOUDWATCH_APM_MODE_CONFIG,
            apm_mode.config_value,
            os.environ.get(OTEL_METRICS_EXPORTER, ""),
        )
        return
    if not has_metric_readers:
        _logger.warning(
            "%s=%s but no metrics exporter is active for OTEL_METRICS_EXPORTER=%s: span metrics are disabled.",
            CLOUDWATCH_APM_MODE_CONFIG,
            apm_mode.config_value,
            os.environ.get(OTEL_METRICS_EXPORTER, ""),
        )
        return
    span_metrics = _import_vendored_span_metrics()
    if span_metrics is None:
        return
    mark_spans = "otlp" in _metrics_exporter_names()
    if not mark_spans:
        _logger.warning(
            "%s=%s with OTEL_METRICS_EXPORTER=%s: span metrics do not go to CloudWatch over OTLP, so spans are not "
            "marked as already metered. Include otlp in OTEL_METRICS_EXPORTER to send them to the CloudWatch agent.",
            CLOUDWATCH_APM_MODE_CONFIG,
            apm_mode.config_value,
            os.environ.get(OTEL_METRICS_EXPORTER, ""),
        )
    tracer_provider.add_span_processor(
        span_metrics.SpanMetricsConnector(meter_provider=meter_provider, mark_spans=mark_spans)
    )
    _cloudwatch_span_metrics_registered = True
    _logger.info(
        "CloudWatch plugin span metrics enabled (traces.span.metrics.*), exported by the configured metrics exporter"
    )


def is_cloudwatch_span_metrics_registered() -> bool:
    """Whether ADOT registered the bundled CloudWatch plugin span metrics processor in this process."""
    return _cloudwatch_span_metrics_registered


def _export_unsampled_span_for_lambda(trace_provider: TracerProvider, resource: Resource = None):
    if not _is_application_signals_enabled():
        return
    if not is_lambda_environment():
        return

    traces_endpoint = os.environ.get(AWS_XRAY_DAEMON_ADDRESS_CONFIG, "127.0.0.1:2000")

    span_exporter = AwsMetricAttributesSpanExporterBuilder(
        OTLPUdpSpanExporter(endpoint=traces_endpoint, sampled=False), resource
    ).build()

    trace_provider.add_span_processor(
        BatchUnsampledSpanProcessor(span_exporter=span_exporter, max_export_batch_size=LAMBDA_SPAN_EXPORT_BATCH_SIZE)
    )


def _export_unsampled_span_for_agent_observability(trace_provider: TracerProvider, resource: Resource = None):
    if not is_agent_observability_enabled():
        return

    traces_endpoint = os.environ.get(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT)
    if not traces_endpoint:
        base_endpoint = os.environ.get(OTEL_EXPORTER_OTLP_ENDPOINT)
        if base_endpoint:
            traces_endpoint = base_endpoint.rstrip("/") + "/v1/traces"
    if not traces_endpoint:
        return

    if _is_aws_otlp_endpoint(traces_endpoint, XRAY_SERVICE):
        endpoint, region = _extract_endpoint_and_region_from_otlp_endpoint(traces_endpoint)
        span_exporter = _create_aws_otlp_exporter(endpoint=endpoint, service=XRAY_SERVICE, region=region)
    else:
        span_exporter = OTLPSpanExporter(endpoint=traces_endpoint)

    trace_provider.add_span_processor(BatchUnsampledSpanProcessor(span_exporter=span_exporter))


def _is_defer_to_workers_enabled():
    return os.environ.get(OTEL_AWS_PYTHON_DEFER_TO_WORKERS_ENABLED_CONFIG, "false").strip().lower() == "true"


def _is_wsgi_master_process():
    # Since the auto-instrumentation loads whenever a process is created and due to known issues with instrumenting
    # WSGI apps using OTel, we want to skip the instrumentation of master process.
    # This function is used to identify if the current process is a WSGI server's master process or not.
    # Typically, a WSGI fork process model server spawns a single master process and multiple worker processes.
    # When the master process starts, we use an environment variable as a marker. Since child worker processes inherit
    # the master process environment, checking this marker in worker will tell that master process has been seen.
    # Note: calling this function more than once in the same master process will return incorrect result.
    # So use carefully.
    if os.environ.get("IS_WSGI_MASTER_PROCESS_ALREADY_SEEN", "false").lower() == "true":
        _logger.info("pid %s identified as a worker process", str(os.getpid()))
        return False
    os.environ["IS_WSGI_MASTER_PROCESS_ALREADY_SEEN"] = "true"
    _logger.info("pid %s identified as a master process", str(os.getpid()))
    return True


def _exclude_urls_for_instrumentations():
    urls_to_exclude_instr = "SamplingTargets,GetSamplingRules"
    requests_excluded_urls = os.environ.pop("OTEL_PYTHON_REQUESTS_EXCLUDED_URLS", "")
    urllib3_excluded_urls = os.environ.pop("OTEL_PYTHON_URLLIB3_EXCLUDED_URLS", "")
    if len(requests_excluded_urls) > 0:
        requests_excluded_urls = ",".join([requests_excluded_urls, urls_to_exclude_instr])
    else:
        requests_excluded_urls = urls_to_exclude_instr
    if len(urllib3_excluded_urls) > 0:
        urllib3_excluded_urls = ",".join([urllib3_excluded_urls, urls_to_exclude_instr])
    else:
        urllib3_excluded_urls = urls_to_exclude_instr
    os.environ.setdefault("OTEL_PYTHON_URLLIB3_EXCLUDED_URLS", requests_excluded_urls)
    os.environ.setdefault("OTEL_PYTHON_REQUESTS_EXCLUDED_URLS", urllib3_excluded_urls)


def _custom_import_sampler(sampler_name: str, resource: Resource) -> Sampler:
    # sampler_name from _get_sampler() can be None if `OTEL_TRACES_SAMPLER` is unset. Upstream TracerProvider is able to
    # accept None as sampler, however we require the sampler to be not None to create `AlwaysRecordSampler` beforehand.
    # Default value of `OTEL_TRACES_SAMPLER` should be `parentbased_always_on`.
    # https://opentelemetry.io/docs/languages/sdk-configuration/general/#otel_traces_sampler
    # Ideally, _get_sampler() should default to `parentbased_always_on` in upstream.
    if sampler_name is None:
        sampler_name = "parentbased_always_on"

    if sampler_name == XRAY_SERVICE:
        # Example env var value
        # OTEL_TRACES_SAMPLER_ARG=endpoint=http://localhost:2000,polling_interval=360
        sampler_argument_env: str = os.getenv(OTEL_TRACES_SAMPLER_ARG, None)
        endpoint: str = None
        polling_interval: int = None

        if sampler_argument_env is not None:
            args = sampler_argument_env.split(",")
            for arg in args:
                key_value = arg.split("=", 1)
                if len(key_value) != 2:
                    continue
                if key_value[0] == "endpoint":
                    endpoint = key_value[1]
                elif key_value[0] == "polling_interval":
                    try:
                        polling_interval = int(key_value[1])
                    except ValueError as error:
                        _logger.error("polling_interval in OTEL_TRACES_SAMPLER_ARG must be a number: %s", error)
        # Until `suppress_instrumentation` is available in next OTEL Python version (>=1.23.0/0.44b0),
        # suppress recording of X-Ray sampler's Request POST calls via setting `exclude urls` Env Vars. This
        # should be done in this class's `_configure()` method which is run before any instrumentation is loaded
        # TODO: Replace usage of `exclude urls` by wrapping X-Ray sampler POST calls with `suppress_instrumentation`
        _exclude_urls_for_instrumentations()

        _logger.debug("XRay Sampler Endpoint: %s", str(endpoint))
        _logger.debug("XRay Sampler Polling Interval: %s", str(polling_interval))
        return AwsXRayRemoteSampler(resource=resource, endpoint=endpoint, polling_interval=polling_interval)
    return _import_sampler(sampler_name)


def _customize_sampler(sampler: Sampler) -> Sampler:
    if isinstance(sampler, AwsXRayRemoteSampler):
        config = os.environ.get(AWS_XRAY_ADAPTIVE_SAMPLING_CONFIG)
        parsed_config = None

        try:
            parsed_config = _parse_config_string(config)
        # pylint: disable=broad-exception-caught
        except Exception as error:
            _logger.warning("Failed to parse adaptive sampling configuration: %s", str(error))

        if parsed_config is not None:
            sampler.set_adaptive_sampling_config(parsed_config)

    if not _is_application_signals_enabled():
        return sampler
    return AlwaysRecordSampler(sampler)


def _customize_span_exporter(span_exporter: SpanExporter, resource: Resource, sampler: Sampler = None) -> SpanExporter:
    traces_endpoint = os.environ.get(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT)
    if is_lambda_environment():
        # Override OTLP http default endpoint to UDP
        # Check for custom endpoint using both signal-specific and generic env vars per OTel spec
        if isinstance(span_exporter, OTLPSpanExporter) and not _has_custom_otlp_traces_endpoint():
            traces_endpoint = os.environ.get(AWS_XRAY_DAEMON_ADDRESS_CONFIG, "127.0.0.1:2000")
            span_exporter = OTLPUdpSpanExporter(endpoint=traces_endpoint)

    if traces_endpoint and _is_aws_otlp_endpoint(traces_endpoint, XRAY_SERVICE):
        _logger.info("Detected using AWS OTLP Traces Endpoint.")

        if isinstance(span_exporter, OTLPSpanExporter):
            # Checked last so the protocol/exporter diagnostics above still fire first.
            if not _is_sigv4_disabled_by_configured_auth(OTEL_EXPORTER_OTLP_TRACES_HEADERS):
                endpoint, region = _extract_endpoint_and_region_from_otlp_endpoint(traces_endpoint)
                return _create_aws_otlp_exporter(endpoint=endpoint, service=XRAY_SERVICE, region=region)
        else:
            _logger.warning(
                "Improper configuration: please export/set "
                "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf and OTEL_TRACES_EXPORTER=otlp"
            )

    if not _is_application_signals_enabled():
        return span_exporter

    span_exporter = AwsMetricAttributesSpanExporterBuilder(span_exporter, resource).build()
    if sampler is not None and isinstance(sampler, AwsXRayRemoteSampler):
        sampler.set_span_exporter(span_exporter)
    return span_exporter


def _customize_log_record_processor(logger_provider: LoggerProvider, log_exporter: Optional[LogRecordExporter]) -> None:
    if not log_exporter:
        return

    if is_agent_observability_enabled():
        # pylint: disable=import-outside-toplevel
        from amazon.opentelemetry.distro.exporter.otlp.aws.logs._aws_cw_otlp_batch_log_record_processor import (
            AwsCloudWatchOtlpBatchLogRecordProcessor,
        )

        logger_provider.add_log_record_processor(AwsCloudWatchOtlpBatchLogRecordProcessor(exporter=log_exporter))
    else:
        logger_provider.add_log_record_processor(BatchLogRecordProcessor(exporter=log_exporter))


def _customize_logs_exporter(log_exporter: LogRecordExporter) -> LogRecordExporter:
    logs_endpoint = os.environ.get(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT)

    if logs_endpoint and _is_aws_otlp_endpoint(logs_endpoint, LOGS_SERIVCE):

        _logger.info("Detected using AWS OTLP Logs Endpoint.")

        if isinstance(log_exporter, OTLPLogExporter):

            if fetch_otlp_logs_header().is_valid():
                # Checked last so the x-aws-log-group / x-aws-log-stream diagnostics still fire first.
                if not _is_sigv4_disabled_by_configured_auth(OTEL_EXPORTER_OTLP_LOGS_HEADERS):
                    endpoint, region = _extract_endpoint_and_region_from_otlp_endpoint(logs_endpoint)
                    # Setting default compression mode to Gzip as this is the behavior in upstream's
                    # collector otlp http exporter:
                    # https://github.com/open-telemetry/opentelemetry-collector/tree/main/exporter/otlphttpexporter
                    return _create_aws_otlp_exporter(endpoint=endpoint, service=LOGS_SERIVCE, region=region)

                return log_exporter

            _logger.warning(
                "Improper configuration: Please configure the environment variable OTEL_EXPORTER_OTLP_LOGS_HEADERS "
                "to have values for x-aws-log-group and x-aws-log-stream"
            )

        _logger.warning(
            "Improper configuration: please export/set "
            "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL=http/protobuf and OTEL_LOGS_EXPORTER=otlp"
        )

    return log_exporter


def _customize_span_processors(provider: TracerProvider, resource: Resource, sampler: Sampler) -> None:
    # Add LambdaSpanProcessor to list of processors regardless of application signals.
    if is_lambda_environment():
        provider.add_span_processor(AwsLambdaSpanProcessor())

    # Propagates baggage entries matching OTEL_BAGGAGE_SPAN_ATTRIBUTE_KEYS into span attributes.
    baggage_keys: set[str] = _parse_otel_baggage_keys_env_var()

    # We always send 100% spans to AgentCore Runtime platform for agent observability because
    # AI applications typically have low throughput traffic patterns and require
    # comprehensive monitoring to catch subtle failure modes like hallucinations
    # and quality degradation that sampling could miss.
    if is_agent_observability_enabled():
        _export_unsampled_span_for_agent_observability(provider, resource)
        baggage_keys.add("session.id")

    provider.add_span_processor(BaggageSpanProcessor(lambda key: key in baggage_keys))

    if not _is_application_signals_enabled():
        return

    # Construct and set local and remote attributes span processor
    provider.add_span_processor(AttributePropagatingSpanProcessorBuilder().build())

    # Export 100% spans and not export Application-Signals metrics if on Lambda.
    if is_lambda_environment():
        _export_unsampled_span_for_lambda(provider, resource)
        return

    if not _get_apm_mode().emits_application_signals_metrics:
        # CLOUDWATCH_APM_MODE=v2: the CloudWatch plugin span metrics replace the Application Signals metrics. The
        # record-forcing sampler and the aws.* span attributes stay.
        _logger.info("AWS Application Signals enabled without Application Signals metrics (CLOUDWATCH_APM_MODE=v2)")
        return

    # Construct meterProvider
    _logger.info("AWS Application Signals enabled")
    otel_metric_exporter = ApplicationSignalsExporterProvider().create_exporter()

    periodic_exporting_metric_reader = PeriodicExportingMetricReader(
        exporter=otel_metric_exporter, export_interval_millis=_get_metric_export_interval()
    )
    meter_provider: MeterProvider = MeterProvider(resource=resource, metric_readers=[periodic_exporting_metric_reader])
    # Construct and set application signals metrics processor
    provider.add_span_processor(AwsSpanMetricsProcessorBuilder(meter_provider, resource).set_sampler(sampler).build())

    return


def _customize_metric_exporter(metric_exporter: MetricExporter) -> MetricExporter:
    """Swap in the SigV4-signing AWS metrics exporter when the CloudWatch metrics endpoint is used.

    This is the metrics counterpart to ``_customize_span_exporter`` / ``_customize_logs_exporter``.
    It deliberately operates on a single exporter instance, before that exporter is wrapped in a
    reader, so the upstream-resolved temporality and aggregation can be carried across.

    Anything that is not an OTLP/HTTP metrics exporter pointed at a recognized AWS endpoint is
    returned unchanged, so non-AWS endpoints and gRPC keep their existing behavior.
    """
    metrics_endpoint = os.environ.get(OTEL_EXPORTER_OTLP_METRICS_ENDPOINT)

    if not metrics_endpoint or not _is_aws_otlp_endpoint(metrics_endpoint, METRICS_SERVICE):
        return metric_exporter

    _logger.info("Detected using AWS OTLP Metrics Endpoint.")

    if _is_sigv4_disabled_by_configured_auth(OTEL_EXPORTER_OTLP_METRICS_HEADERS):
        # The user configured their own Authorization header for metrics. Honor it and do not layer
        # SigV4 on top, which would replace their credentials.
        _logger.info(OTLP_CONFIGURED_AUTH_EXPORTER_SELECTED_LOG)
        return metric_exporter

    if not isinstance(metric_exporter, OTLPHttpOTLPMetricExporter):
        # The CloudWatch metrics OTLP endpoint only accepts OTLP over HTTP. Warn and leave the
        # exporter untouched rather than signing something that cannot succeed.
        _logger.warning(
            "Improper configuration: please export/set "
            "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL=http/protobuf and OTEL_METRICS_EXPORTER=otlp"
        )
        return metric_exporter

    endpoint, region = _extract_endpoint_and_region_from_otlp_endpoint(metrics_endpoint)

    aws_metric_exporter = _create_aws_otlp_exporter(
        endpoint=endpoint,
        service=METRICS_SERVICE,
        region=region,
        # pylint: disable=protected-access
        preferred_temporality=metric_exporter._preferred_temporality,
        preferred_aggregation=metric_exporter._preferred_aggregation,
    )

    # _create_aws_otlp_exporter returns None when botocore is unavailable or construction fails.
    # Preserve the original exporter in that case; returning None would put an unusable exporter
    # into a metric reader.
    if aws_metric_exporter is None:
        return metric_exporter

    _logger.info(OTLP_SIGV4_EXPORTER_SELECTED_LOG)
    return aws_metric_exporter


def _customize_metric_exporters(
    metric_readers: List[MetricReader], views: List[View], retain_runtime_only: Optional[bool] = None
) -> None:
    if not _is_application_signals_runtime_enabled():
        return
    # CLOUDWATCH_APM_MODE=v2 has no Application Signals metrics exporter: runtime metrics go through the standard
    # metrics exporter with everything else, with the same runtime views (gauges for the last-value metrics).
    if not _get_apm_mode().emits_application_signals_metrics:
        _get_runtime_metric_views(views, False)
        return
    if retain_runtime_only is None:
        retain_runtime_only = 0 == len(metric_readers)
    _get_runtime_metric_views(views, retain_runtime_only)

    application_signals_metric_exporter = ApplicationSignalsExporterProvider().create_exporter()
    scope_based_periodic_exporting_metric_reader = ScopeBasedPeriodicExportingMetricReader(
        exporter=application_signals_metric_exporter,
        export_interval_millis=_get_metric_export_interval(),
        registered_scope_names={SYSTEM_METRICS_INSTRUMENTATION_SCOPE_NAME},
    )
    metric_readers.append(scope_based_periodic_exporting_metric_reader)


def _get_runtime_metric_views(views: List[View], retain_runtime_only: bool) -> None:
    runtime_metrics_scope_name = SYSTEM_METRICS_INSTRUMENTATION_SCOPE_NAME
    _logger.info("Registered scope %s", runtime_metrics_scope_name)
    views.append(
        View(
            instrument_name="system.network.connections",
            meter_name=runtime_metrics_scope_name,
            aggregation=LastValueAggregation(),
        )
    )
    views.append(
        View(
            instrument_name="process.open_file_descriptor.count",
            meter_name=runtime_metrics_scope_name,
            aggregation=LastValueAggregation(),
        )
    )
    views.append(
        View(
            instrument_name="process.runtime.*.memory",
            meter_name=runtime_metrics_scope_name,
            aggregation=LastValueAggregation(),
        )
    )
    views.append(
        View(
            instrument_name="process.runtime.*.gc_count",
            meter_name=runtime_metrics_scope_name,
            aggregation=LastValueAggregation(),
        )
    )
    views.append(
        View(
            instrument_name="process.runtime.*.thread_count",
            meter_name=runtime_metrics_scope_name,
            aggregation=LastValueAggregation(),
        )
    )
    if retain_runtime_only:
        views.append(ScopeBasedRetainingView(meter_name=runtime_metrics_scope_name))


def _customize_versions(auto_resource: Dict[str, any]) -> Dict[str, any]:
    distro_version = version("aws-opentelemetry-distro")
    auto_resource[ResourceAttributes.TELEMETRY_AUTO_VERSION] = distro_version + "-aws"
    _logger.debug("aws-opentelementry-distro - version: %s", auto_resource[ResourceAttributes.TELEMETRY_AUTO_VERSION])
    return auto_resource


def _customize_resource(resource: Resource) -> Resource:
    service_name, is_unknown = get_service_attribute(resource)
    if is_unknown:
        _logger.debug("No valid service name found")

    custom_attributes = {AWS_LOCAL_SERVICE: service_name}

    # Add CI/CD and VCS attributes only if they have real values
    git_repo_url = os.environ.get("OTEL_AWS_SERVICE_EVENTS_GIT_REPO_URL", "")
    if git_repo_url:
        custom_attributes["vcs.repository.url.full"] = git_repo_url

    git_commit_sha = os.environ.get("OTEL_AWS_SERVICE_EVENTS_GIT_COMMIT_SHA", "")
    if git_commit_sha:
        custom_attributes["vcs.ref.head.revision"] = git_commit_sha

    deployment_url = os.environ.get("OTEL_AWS_SERVICE_EVENTS_DEPLOYMENT_URL", "")
    if deployment_url:
        custom_attributes["cicd.pipeline.run.url.full"] = deployment_url

    deployment_timestamp = os.environ.get("OTEL_AWS_SERVICE_EVENTS_DEPLOYMENT_TIMESTAMP", "")
    if deployment_timestamp:
        custom_attributes["cicd.pipeline.run.timestamp"] = deployment_timestamp

    if is_agent_observability_enabled():
        # Add aws.service.type if it doesn't exist in the resource
        if resource and resource.attributes.get(AWS_SERVICE_TYPE) is None:
            # Set a default agent type for AI agent observability
            custom_attributes[AWS_SERVICE_TYPE] = "gen_ai_agent"

    return resource.merge(Resource.create(custom_attributes))


def _is_application_signals_enabled():
    return (
        os.environ.get(
            APPLICATION_SIGNALS_ENABLED_CONFIG, os.environ.get(DEPRECATED_APP_SIGNALS_ENABLED_CONFIG, "false")
        ).lower()
        == "true"
    )


def _is_serviceevents_enabled():
    # ServiceEvents is bundled with Application Signals: on by default when App Signals is on,
    # off by default when it isn't, and always off on Lambda regardless. An explicit
    # OTEL_AWS_SERVICE_EVENTS_ENABLED value (true/false) overrides the bundling.
    if is_lambda_environment():
        return False
    explicit = os.environ.get("OTEL_AWS_SERVICE_EVENTS_ENABLED")
    if explicit is not None and explicit.strip() != "":
        return explicit.strip().lower() == "true"
    return _is_application_signals_enabled()


def _is_application_signals_runtime_enabled():
    return _is_application_signals_enabled() and (
        os.environ.get(APPLICATION_SIGNALS_RUNTIME_ENABLED_CONFIG, "true").lower() == "true"
    )


def _header_keys(headers_value: Optional[str]) -> List[str]:
    """Return the header names from an OTLP headers environment variable value.

    The value is a comma-separated list of ``key=value`` pairs. Only the key is needed here, so the
    value is neither decoded nor inspected - it may be percent-encoded (for example
    ``Authorization=Bearer%20token``) and may itself contain ``=``, hence the single split.
    """
    if not headers_value:
        return []

    keys = []
    for pair in headers_value.split(","):
        if "=" in pair:
            keys.append(pair.split("=", 1)[0].strip())
    return keys


def _has_authorization_header(headers_value: Optional[str]) -> bool:
    """Does this OTLP headers environment variable value declare an Authorization header?"""
    return any(key.lower() == "authorization" for key in _header_keys(headers_value))


def _is_sigv4_disabled_by_configured_auth(signal_headers_env_var: str) -> bool:
    """Should automatic SigV4 be skipped because the user configured their own authentication?

    Only the *signal-specific* headers variable grants that consent. The global
    ``OTEL_EXPORTER_OTLP_HEADERS`` is deliberately not consulted, matching ADOT Java. A global
    ``Authorization`` may be set for unrelated reasons, so treating it as consent would silently
    disable SigV4 for a signal the user never intended to configure.

    When a global ``Authorization`` is present but not honored, warn: upstream may still place that
    header on the request, and our SigV4 header then replaces it, which would otherwise be invisible.
    """
    if _has_authorization_header(os.environ.get(signal_headers_env_var)):
        return True

    if _has_authorization_header(os.environ.get(OTEL_EXPORTER_OTLP_HEADERS)):
        _logger.warning(
            "An Authorization header is set in %s, but only %s selects bearer authentication. "
            "Applying AWS SigV4 instead; the globally configured Authorization header will be replaced. "
            "Move it to %s to use it for this signal.",
            OTEL_EXPORTER_OTLP_HEADERS,
            signal_headers_env_var,
            signal_headers_env_var,
        )

    return False


def _has_custom_otlp_traces_endpoint():
    """Check if a custom OTLP traces endpoint is configured.

    Per OpenTelemetry OTLP Exporter specification, check for signal-specific
    endpoint first, then fall back to generic endpoint. Empty values are treated as unset.
    """
    return bool(os.environ.get(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT) or os.environ.get(OTEL_EXPORTER_OTLP_ENDPOINT))


def _is_aws_otlp_endpoint(otlp_endpoint: Optional[str], service: str) -> bool:
    """Is the given endpoint an AWS OTLP endpoint?"""

    if not otlp_endpoint:
        return False

    pattern = _AWS_OTLP_ENDPOINT_PATTERNS.get(service)

    if pattern is None:
        return False

    return bool(re.match(pattern, otlp_endpoint.lower()))


def _extract_endpoint_and_region_from_otlp_endpoint(endpoint: str):
    endpoint = endpoint.lower()
    region = endpoint.split(".")[1]

    return endpoint, region


def _parse_otel_baggage_keys_env_var() -> set[str]:
    raw: str = os.environ.get(OTEL_BAGGAGE_SPAN_ATTRIBUTE_KEYS, "").strip()
    return {k.strip() for k in raw.split(",") if k.strip()}


def _get_metric_export_interval():
    export_interval_millis = float(os.environ.get(OTEL_METRIC_EXPORT_INTERVAL, DEFAULT_METRIC_EXPORT_INTERVAL))
    _logger.debug("Span Metrics export interval: %s", export_interval_millis)
    # Cap export interval to 60 seconds. This is currently required for metrics-trace correlation to work correctly.
    if export_interval_millis > DEFAULT_METRIC_EXPORT_INTERVAL:
        export_interval_millis = DEFAULT_METRIC_EXPORT_INTERVAL
        _logger.info("AWS Application Signals metrics export interval capped to %s", export_interval_millis)
    return export_interval_millis


def _span_export_batch_size():
    return LAMBDA_SPAN_EXPORT_BATCH_SIZE if is_lambda_environment() else None


class ApplicationSignalsExporterProvider:
    _instance: ClassVar["ApplicationSignalsExporterProvider"] = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    # pylint: disable=no-self-use
    def create_exporter(self):
        protocol = os.environ.get(
            OTEL_EXPORTER_OTLP_METRICS_PROTOCOL, os.environ.get(OTEL_EXPORTER_OTLP_PROTOCOL, "http/protobuf")
        )
        _logger.debug("AWS Application Signals export protocol: %s", protocol)

        temporality_dict: Dict[type, AggregationTemporality] = {}
        for typ in [
            Counter,
            UpDownCounter,
            ObservableCounter,
            ObservableCounter,
            ObservableUpDownCounter,
            ObservableGauge,
            Histogram,
        ]:
            temporality_dict[typ] = AggregationTemporality.DELTA

        if protocol == "http/protobuf":
            application_signals_endpoint = os.environ.get(
                APPLICATION_SIGNALS_EXPORTER_ENDPOINT_CONFIG,
                os.environ.get(DEPRECATED_APP_SIGNALS_EXPORTER_ENDPOINT_CONFIG, "http://localhost:4316/v1/metrics"),
            )
            _logger.debug("AWS Application Signals export endpoint: %s", application_signals_endpoint)
            return OTLPHttpOTLPMetricExporter(
                endpoint=application_signals_endpoint, preferred_temporality=temporality_dict
            )
        if protocol == "grpc":
            # pylint: disable=import-outside-toplevel
            # Delay import to only occur if gRPC specifically requested. Vended Docker image will not have gRPC bundled,
            # so importing it at the class level can cause runtime failures.
            from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (
                OTLPMetricExporter as OTLPGrpcOTLPMetricExporter,
            )

            application_signals_endpoint = os.environ.get(
                APPLICATION_SIGNALS_EXPORTER_ENDPOINT_CONFIG,
                os.environ.get(DEPRECATED_APP_SIGNALS_EXPORTER_ENDPOINT_CONFIG, "localhost:4315"),
            )
            _logger.debug("AWS Application Signals export endpoint: %s", application_signals_endpoint)
            return OTLPGrpcOTLPMetricExporter(
                endpoint=application_signals_endpoint, preferred_temporality=temporality_dict
            )

        raise RuntimeError(f"Unsupported AWS Application Signals export protocol: {protocol} ")


def _create_aws_otlp_exporter(
    endpoint: str,
    service: str,
    region: str,
    preferred_temporality=None,
    preferred_aggregation=None,
):
    """Create and configure the AWS OTLP exporters.

    ``preferred_temporality`` and ``preferred_aggregation`` apply to the metrics signal only and are
    forwarded so the AWS exporter keeps whatever the upstream exporter resolved. They are ignored for
    traces and logs, whose exporters have no equivalent settings.
    """
    try:
        session = get_aws_session()
        # Check if botocore is available before importing the AWS exporter
        if not session:
            _logger.warning("Sigv4 Auth requires botocore to be enabled")
            return None

        # pylint: disable=import-outside-toplevel
        from amazon.opentelemetry.distro.exporter.otlp.aws.logs.otlp_aws_log_record_exporter import (
            OTLPAwsLogRecordExporter,
        )
        from amazon.opentelemetry.distro.exporter.otlp.aws.traces.otlp_aws_span_exporter import OTLPAwsSpanExporter

        if service == XRAY_SERVICE:
            span_exporter_args = {}
            if is_agent_observability_enabled():
                # Span exporter needs an instance of logger provider in ai agent
                # observability case because we need to split input/output prompts
                # from span attributes and send them to the logs pipeline per
                # the new Gen AI semantic convention from OTel
                # ref: https://opentelemetry.io/docs/specs/semconv/gen-ai/gen-ai-events/
                span_exporter_args["logger_provider"] = get_logger_provider()

            return OTLPAwsSpanExporter(session=session, endpoint=endpoint, aws_region=region, **span_exporter_args)

        if service == LOGS_SERIVCE:
            return OTLPAwsLogRecordExporter(session=session, aws_region=region)

        if service == METRICS_SERVICE:
            # pylint: disable=import-outside-toplevel
            from amazon.opentelemetry.distro.exporter.otlp.aws.metrics.otlp_aws_metric_exporter import (
                OTLPAwsMetricExporter,
            )

            return OTLPAwsMetricExporter(
                session=session,
                endpoint=endpoint,
                aws_region=region,
                preferred_temporality=preferred_temporality,
                preferred_aggregation=preferred_aggregation,
            )

        return None
    # pylint: disable=broad-exception-caught
    except Exception as errors:
        _logger.error("Failed to create AWS OTLP exporter: %s", errors)
        return None


# pylint: disable=too-many-return-statements,too-many-branches
def _parse_config_string(config: str) -> Optional[_AWSXRayAdaptiveSamplingConfig]:
    if config is None:
        return None

    # Check if the config is a file path and the file exists
    path = Path(config)
    if path.exists():
        try:
            config = path.read_text(encoding="utf-8")
        except IOError as err:
            _logger.warning("Failed to read adaptive sampling configuration file: %s", err)
            return None
    elif config.endswith(".yml") or config.endswith(".yaml"):
        _logger.warning("Adaptive sampling configuration file must be a YAML file")
        return None
    else:
        _logger.debug("Adaptive sampling configuration is not a file path, assuming it's a YAML string")

    # Parse YAML config
    config_map = None
    try:
        config_map = yaml.safe_load(config)
    # pylint: disable=broad-exception-caught
    except Exception as exception:
        _logger.warning("Adaptive sampling configuration must be a valid YAML mapping: %s", exception)
    if not isinstance(config_map, dict):
        _logger.warning("Adaptive sampling configuration must be a valid YAML mapping")
        return None

    # Ensure only relevant data is in the YAML configuration
    for key in config_map:
        if key not in ["version", "anomalyConditions", "anomalyCaptureLimit"]:
            _logger.warning("Invalid key in adaptive sampling configuration: %s", key)
            return None

    version_obj = config_map.get("version")
    if version_obj is None:
        _logger.warning("Missing required 'version' field in adaptive sampling configuration")
        return None

    try:
        config_version = float(version_obj)
        if config_version < 1.0 or config_version >= 2.0:
            _logger.warning(
                "Incompatible adaptive sampling config version: %s. "
                "This version of the AWS X-Ray remote sampler only supports version 1.X.",
                config_version,
            )
            return None

        # Parse anomaly conditions
        anomaly_conditions = None
        if "anomalyConditions" in config_map:
            anomaly_conditions = [
                _AnomalyConditions(
                    error_code_regex=cond.get("errorCodeRegex"),
                    operations=cond.get("operations"),
                    high_latency_ms=cond.get("highLatencyMs"),
                    usage=_UsageType(cond["usage"]) if "usage" in cond else None,
                )
                for cond in config_map["anomalyConditions"]
            ]

        # Parse anomaly capture limit
        anomaly_capture_limit = None
        if "anomalyCaptureLimit" in config_map:
            anomaly_capture_limit_data = config_map["anomalyCaptureLimit"]
            anomaly_capture_limit = _AnomalyCaptureLimit(
                anomaly_traces_per_second=anomaly_capture_limit_data["anomalyTracesPerSecond"]
            )

        return _AWSXRayAdaptiveSamplingConfig(
            version=config_version, anomaly_conditions=anomaly_conditions, anomaly_capture_limit=anomaly_capture_limit
        )
    except ValueError as err:
        _logger.warning("Failed to load AWS X-Ray adaptive sampling configuration: %s", err)

    return None
