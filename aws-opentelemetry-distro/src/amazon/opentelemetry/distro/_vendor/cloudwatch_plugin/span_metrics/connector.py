# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import logging
import os
from typing import Any, Dict, Optional

from typing_extensions import override

from opentelemetry.context import Context
from opentelemetry.environment_variables import OTEL_METRICS_EXPORTER
from opentelemetry.metrics import Meter, MeterProvider, NoOpCounter, NoOpHistogram, get_meter
from opentelemetry.sdk.trace import ReadableSpan, Span, SpanProcessor
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from ..version import __version__
from ._constants import (
    AWS_DYNAMODB_TABLE_NAMES,
    AWS_LAMBDA_INVOKED_ARN,
    AWS_S3_BUCKET,
    AWS_SNS_TOPIC_ARN,
    AWS_SQS_QUEUE_URL,
    DB_CASSANDRA_TABLE,
    DB_COLLECTION_NAME,
    DB_COSMOSDB_CONTAINER,
    DB_MONGODB_COLLECTION,
    DB_OPERATION,
    DB_OPERATION_NAME,
    DB_SQL_TABLE,
    DB_SYSTEM,
    DB_SYSTEM_NAME,
    ERROR_TYPE,
    FAAS_INVOKED_NAME,
    FAAS_INVOKED_PROVIDER,
    FAAS_INVOKED_REGION,
    FAAS_TRIGGER,
    GEN_AI_OPERATION_NAME,
    GEN_AI_PROVIDER_NAME,
    GEN_AI_REQUEST_MODEL,
    HTTP_METHOD,
    HTTP_REQUEST_METHOD,
    HTTP_RESPONSE_STATUS_CODE,
    HTTP_ROUTE,
    HTTP_STATUS_CODE,
    MESSAGING_CONSUMER_GROUP_NAME,
    MESSAGING_DESTINATION,
    MESSAGING_DESTINATION_ANONYMOUS,
    MESSAGING_DESTINATION_NAME,
    MESSAGING_DESTINATION_TEMPORARY,
    MESSAGING_OPERATION_NAME,
    MESSAGING_OPERATION_TYPE,
    MESSAGING_SYSTEM,
    NET_HOST_NAME,
    NET_HOST_PORT,
    NET_PEER_NAME,
    NET_PEER_PORT,
    RPC_METHOD,
    RPC_SERVICE,
    RPC_SYSTEM,
    RPC_SYSTEM_NAME,
    SERVER_ADDRESS,
    SERVER_PORT,
    _SpanMetrics,
)

_logger = logging.getLogger(__name__)


class SpanMetricsConnector(SpanProcessor):
    """Span metrics processor implementation.

    `SpanMetricsConnector` is an implementation of `SpanProcessor` that derives
    metrics from ended spans, dimensioned by `span.name`, `span.kind`, and
    `status.code` (plus copied low-cardinality HTTP, RPC, database, and
    messaging semantic-convention attributes); `service.name` is carried by
    the metric's resource, not duplicated on each datapoint:

    - `traces.span.metrics.calls`: a counter incremented once per span.
    - `traces.span.metrics.duration`: a histogram of span durations, in seconds.

    Args:
        meter_provider: The `MeterProvider` used to obtain the meter. Falls back to
            the global `MeterProvider` when omitted.
        mark_spans: Whether spans get the `aws.otel.span.metrics.schema` marker, which
            tells the CloudWatch backend that these metrics were already derived and
            must not be generated again from the spans. When omitted, spans are marked
            only if `OTEL_METRICS_EXPORTER` includes `otlp` (its default when unset).
            A host distribution that decides itself whether the metrics are exported
            passes `True`. Spans are never marked while the meter is a no-op.
    """

    def __init__(self, meter_provider: Optional[MeterProvider] = None, mark_spans: Optional[bool] = None) -> None:
        self.enabled = True
        meter: Meter = get_meter(_SpanMetrics.SCOPE_NAME, __version__, meter_provider)
        self._calls_counter = meter.create_counter(_SpanMetrics.CALLS_NAME, unit=_SpanMetrics.CALLS_UNIT)
        self._duration_histogram = meter.create_histogram(
            _SpanMetrics.DURATION_NAME,
            unit=_SpanMetrics.DURATION_UNIT,
            explicit_bucket_boundaries_advisory=_SpanMetrics.DURATION_BUCKET_BOUNDARIES,
        )
        self.is_recording = not isinstance(self._calls_counter, NoOpCounter) or not isinstance(
            self._duration_histogram, NoOpHistogram
        )
        if mark_spans is None:
            # OTLP is the default metrics exporter when OTEL_METRICS_EXPORTER is unset.
            configured_metrics_exporters = {
                exporter.strip().lower() for exporter in os.environ.get(OTEL_METRICS_EXPORTER, "otlp").split(",")
            }
            mark_spans = "otlp" in configured_metrics_exporters
        self.is_metrics_active = self.is_recording and bool(mark_spans)

    @override
    def on_start(self, span: Span, parent_context: Optional[Context] = None) -> None:
        if not self.enabled or not self.is_metrics_active:
            return
        try:
            span.set_attribute(_SpanMetrics.SCHEMA, _SpanMetrics.SCHEMA_VERSION)
            span.set_attribute(_SpanMetrics.LIB_VERSION, __version__)
        # pylint: disable=broad-exception-caught
        except Exception:
            _logger.debug("Failed to stamp span metrics attributes", exc_info=True)

    @override
    def on_end(self, span: ReadableSpan) -> None:
        if not self.enabled or not self.is_recording:
            return
        try:
            attributes = self._build_metric_attributes(span)
            self._calls_counter.add(1, attributes)
            if span.end_time is not None and span.start_time is not None:
                duration_seconds = (span.end_time - span.start_time) / _SpanMetrics.NANOS_PER_SECOND
                self._duration_histogram.record(duration_seconds, attributes)
        # pylint: disable=broad-exception-caught
        except Exception:
            _logger.debug("Failed to record span metrics", exc_info=True)

    @override
    def shutdown(self) -> None:
        self.force_flush()
        self.enabled = False

    @override
    def force_flush(self, timeout_millis: int = 30000) -> bool:  # pylint: disable=no-self-use
        return True

    def _build_metric_attributes(self, span: ReadableSpan) -> Dict[str, Any]:
        span_attributes = span.attributes or {}

        status_code = StatusCode.UNSET.name
        if span.status is not None and span.status.status_code is not None:
            status_code = span.status.status_code.name

        attributes: Dict[str, Any] = {
            _SpanMetrics.SPAN_NAME: span.name,
            _SpanMetrics.SPAN_KIND: span.kind.name if span.kind is not None else SpanKind.INTERNAL.name,
            _SpanMetrics.STATUS_CODE: status_code,
            _SpanMetrics.SCHEMA: _SpanMetrics.SCHEMA_VERSION,
            _SpanMetrics.LIB_VERSION: __version__,
        }

        # service.name is deliberately NOT a datapoint attribute: the metrics are recorded into the
        # host SDK's MeterProvider, whose resource already carries service.name, so duplicating it
        # on every datapoint would add a redundant dimension. Consumers read it from the metric
        # resource. (Intentional divergence from the collector spanmetrics connector, which flattens
        # it into datapoint attributes because collector-side consumers may drop the resource.)

        self._copy(attributes, span_attributes, HTTP_REQUEST_METHOD, HTTP_METHOD)
        self._copy(attributes, span_attributes, HTTP_RESPONSE_STATUS_CODE, HTTP_STATUS_CODE)
        self._copy(attributes, span_attributes, HTTP_ROUTE)
        self._copy(attributes, span_attributes, ERROR_TYPE)
        self._copy(attributes, span_attributes, RPC_SYSTEM_NAME, RPC_SYSTEM)
        self._copy(attributes, span_attributes, RPC_SERVICE)
        self._copy(attributes, span_attributes, RPC_METHOD)
        self._copy(attributes, span_attributes, DB_SYSTEM_NAME, DB_SYSTEM)
        self._copy(attributes, span_attributes, DB_OPERATION_NAME, DB_OPERATION)
        self._copy(
            attributes,
            span_attributes,
            DB_COLLECTION_NAME,
            DB_SQL_TABLE,
            DB_MONGODB_COLLECTION,
            DB_CASSANDRA_TABLE,
            DB_COSMOSDB_CONTAINER,
        )
        # Messaging (https://opentelemetry.io/docs/specs/semconv/messaging/messaging-metrics/)
        self._copy(attributes, span_attributes, MESSAGING_SYSTEM)
        self._copy(attributes, span_attributes, MESSAGING_OPERATION_NAME)
        self._copy(attributes, span_attributes, MESSAGING_OPERATION_TYPE)
        self._copy(attributes, span_attributes, MESSAGING_CONSUMER_GROUP_NAME)
        # Peer (https://opentelemetry.io/docs/specs/semconv/registry/attributes/server/)
        # server.* always describes the server, but the legacy net.* fallback depends on span kind:
        # net.peer.* is the remote end of the connection and net.host.* the local end. On SERVER spans
        # the server is therefore net.host.*, while net.peer.* is the client (net.peer.port is its
        # ephemeral port), which must never become a dimension. See the HTTP semconv migration guide:
        # https://opentelemetry.io/docs/specs/semconv/non-normative/http-migration/
        if span.kind == SpanKind.SERVER:
            self._copy(attributes, span_attributes, SERVER_ADDRESS, NET_HOST_NAME)
            self._copy(attributes, span_attributes, SERVER_PORT, NET_HOST_PORT)
        else:
            self._copy(attributes, span_attributes, SERVER_ADDRESS, NET_PEER_NAME, NET_HOST_NAME)
            self._copy(attributes, span_attributes, SERVER_PORT, NET_PEER_PORT, NET_HOST_PORT)
        # GenAI (https://opentelemetry.io/docs/specs/semconv/gen-ai/gen-ai-metrics/)
        self._copy(attributes, span_attributes, GEN_AI_REQUEST_MODEL)
        self._copy(attributes, span_attributes, GEN_AI_PROVIDER_NAME)
        self._copy(attributes, span_attributes, GEN_AI_OPERATION_NAME)
        # AWS resource identity (https://opentelemetry.io/docs/specs/semconv/registry/attributes/aws/)
        self._copy(attributes, span_attributes, AWS_S3_BUCKET)
        # aws.dynamodb.table_names is a string array per semconv; copied through unchanged, not normalized.
        self._copy(attributes, span_attributes, AWS_DYNAMODB_TABLE_NAMES)
        self._copy(attributes, span_attributes, AWS_LAMBDA_INVOKED_ARN)
        self._copy(attributes, span_attributes, AWS_SNS_TOPIC_ARN)
        self._copy(attributes, span_attributes, AWS_SQS_QUEUE_URL)
        # FaaS (https://opentelemetry.io/docs/specs/semconv/registry/attributes/faas/)
        self._copy(attributes, span_attributes, FAAS_INVOKED_NAME)
        self._copy(attributes, span_attributes, FAAS_INVOKED_PROVIDER)
        self._copy(attributes, span_attributes, FAAS_INVOKED_REGION)
        self._copy(attributes, span_attributes, FAAS_TRIGGER)

        if (
            span_attributes.get(MESSAGING_DESTINATION_TEMPORARY) is not True
            and span_attributes.get(MESSAGING_DESTINATION_ANONYMOUS) is not True
        ):
            self._copy(
                attributes,
                span_attributes,
                MESSAGING_DESTINATION_NAME,
                MESSAGING_DESTINATION,
            )

        return attributes

    @staticmethod
    def _copy(metric_attributes: Dict[str, Any], span_attributes, *keys: str) -> None:
        """Copies the first attribute found in the span to metrics."""
        for key in keys:
            if key in span_attributes:
                metric_attributes[key] = span_attributes[key]
                return
