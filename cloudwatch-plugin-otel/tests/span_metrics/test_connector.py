# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import os
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import patch

import botocore.session
import requests
from botocore.exceptions import ClientError
from botocore.stub import Stubber
from flask import Flask
from plugins.opentelemetry.cloudwatch.span_metrics._constants import _SpanMetrics
from plugins.opentelemetry.cloudwatch.span_metrics.connector import SpanMetricsConnector
from plugins.opentelemetry.cloudwatch.version import __version__
from sqlalchemy import create_engine, text

from opentelemetry.environment_variables import OTEL_METRICS_EXPORTER
from opentelemetry.instrumentation._semconv import _OpenTelemetrySemanticConventionStability
from opentelemetry.instrumentation.botocore import BotocoreInstrumentor
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.instrumentation.sqlite3 import SQLite3Instrumentor
from opentelemetry.metrics import NoOpMeterProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.semconv._incubating.attributes.aws_attributes import (
    AWS_DYNAMODB_TABLE_NAMES,
    AWS_LAMBDA_INVOKED_ARN,
    AWS_S3_BUCKET,
    AWS_SNS_TOPIC_ARN,
    AWS_SQS_QUEUE_URL,
)
from opentelemetry.semconv._incubating.attributes.db_attributes import (
    DB_CASSANDRA_TABLE,
    DB_COLLECTION_NAME,
    DB_COSMOSDB_CONTAINER,
    DB_MONGODB_COLLECTION,
    DB_OPERATION,
    DB_OPERATION_NAME,
    DB_SQL_TABLE,
    DB_SYSTEM,
    DB_SYSTEM_NAME,
)
from opentelemetry.semconv._incubating.attributes.faas_attributes import (
    FAAS_INVOKED_NAME,
    FAAS_INVOKED_PROVIDER,
    FAAS_INVOKED_REGION,
    FAAS_TRIGGER,
)
from opentelemetry.semconv._incubating.attributes.gen_ai_attributes import (
    GEN_AI_OPERATION_NAME,
    GEN_AI_PROVIDER_NAME,
    GEN_AI_REQUEST_MODEL,
)
from opentelemetry.semconv._incubating.attributes.http_attributes import HTTP_METHOD, HTTP_STATUS_CODE
from opentelemetry.semconv._incubating.attributes.messaging_attributes import (
    MESSAGING_CONSUMER_GROUP_NAME,
    MESSAGING_DESTINATION_ANONYMOUS,
    MESSAGING_DESTINATION_NAME,
    MESSAGING_DESTINATION_TEMPORARY,
    MESSAGING_OPERATION_NAME,
    MESSAGING_OPERATION_TYPE,
    MESSAGING_SYSTEM,
)
from opentelemetry.semconv._incubating.attributes.rpc_attributes import (
    RPC_METHOD,
    RPC_SERVICE,
    RPC_SYSTEM,
    RPC_SYSTEM_NAME,
)
from opentelemetry.semconv.attributes.error_attributes import ERROR_TYPE
from opentelemetry.semconv.attributes.http_attributes import HTTP_REQUEST_METHOD, HTTP_RESPONSE_STATUS_CODE, HTTP_ROUTE
from opentelemetry.semconv.attributes.server_attributes import SERVER_ADDRESS, SERVER_PORT
from opentelemetry.semconv.attributes.service_attributes import SERVICE_NAME
from opentelemetry.semconv.trace import SpanAttributes
from opentelemetry.test.test_base import TestBase
from opentelemetry.trace import SpanKind, Status, StatusCode


class SpanMetricsConnectorTestBase(TestBase):
    def setUp(self):
        super().setUp()
        self.processor = SpanMetricsConnector(meter_provider=self.meter_provider)
        self.tracer_provider.add_span_processor(self.processor)

    def record_span(self, name, *, kind=SpanKind.INTERNAL, attributes=None, status=None):
        tracer = self.tracer_provider.get_tracer(__name__)
        with tracer.start_as_current_span(name, kind=kind, attributes=attributes) as span:
            if status is not None:
                span.set_status(status)
        return self.get_metric_data_point(_SpanMetrics.CALLS_NAME, name)

    def get_metric_data_point(self, metric_name, span_name):
        data_point = None
        for metric in self.get_sorted_metrics():
            if metric.name != metric_name:
                continue
            for point in metric.data.data_points:
                if point.attributes.get(_SpanMetrics.SPAN_NAME) == span_name:
                    self.assertIsNone(data_point, f"found multiple {metric_name} points for span {span_name!r}")
                    data_point = point
        self.assertIsNotNone(data_point, f"found no {metric_name} point for span {span_name!r}")
        return data_point

    def assert_span_metrics(self, span_name, *, span_kind, status_code):
        calls = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, span_name)
        self.assertEqual(calls.value, 1)
        # service.name lives on the metric resource, never on the datapoint.
        self.assertNotIn(SERVICE_NAME, calls.attributes)
        self.assertEqual(calls.attributes[_SpanMetrics.SPAN_NAME], span_name)
        self.assertEqual(calls.attributes[_SpanMetrics.SPAN_KIND], span_kind)
        self.assertEqual(calls.attributes[_SpanMetrics.STATUS_CODE], status_code)
        self.assertEqual(calls.attributes[_SpanMetrics.SCHEMA], _SpanMetrics.SCHEMA_VERSION)
        self.assertEqual(calls.attributes[_SpanMetrics.LIB_VERSION], __version__)

        span = self.get_finished_spans().by_name(span_name)
        expected_seconds = (span.end_time - span.start_time) / _SpanMetrics.NANOS_PER_SECOND
        duration = self.get_metric_data_point(_SpanMetrics.DURATION_NAME, span_name)
        self.assertEqual(duration.count, 1)
        self.assertEqual(duration.sum, expected_seconds)
        self.assertEqual(duration.min, expected_seconds)
        self.assertEqual(duration.max, expected_seconds)
        self.assertEqual(tuple(duration.explicit_bounds), tuple(_SpanMetrics.DURATION_BUCKET_BOUNDARIES))
        self.assertEqual(dict(duration.attributes), dict(calls.attributes))
        return calls, duration


class TestSpanMetricsConnector(SpanMetricsConnectorTestBase):
    def test_canonical_attributes_take_precedence_over_legacy(self):
        calls = self.record_span(
            "precedence",
            kind=SpanKind.CLIENT,
            attributes={
                HTTP_REQUEST_METHOD: "GET",
                HTTP_METHOD: "POST",
                HTTP_RESPONSE_STATUS_CODE: 200,
                HTTP_STATUS_CODE: 500,
                DB_SYSTEM_NAME: "postgresql",
                DB_SYSTEM: "mysql",
                DB_OPERATION_NAME: "SELECT",
                DB_OPERATION: "INSERT",
                DB_COLLECTION_NAME: "users",
                DB_SQL_TABLE: "accounts",
            },
        )
        self.assertEqual(calls.attributes[HTTP_REQUEST_METHOD], "GET")
        self.assertEqual(calls.attributes[HTTP_RESPONSE_STATUS_CODE], 200)
        self.assertEqual(calls.attributes[DB_SYSTEM_NAME], "postgresql")
        self.assertEqual(calls.attributes[DB_OPERATION_NAME], "SELECT")
        self.assertEqual(calls.attributes[DB_COLLECTION_NAME], "users")

    def test_all_allowlisted_attributes_copied(self):
        attributes = {
            HTTP_REQUEST_METHOD: "GET",
            HTTP_RESPONSE_STATUS_CODE: 200,
            HTTP_ROUTE: "/items/<item_id>",
            ERROR_TYPE: "timeout",
            RPC_SYSTEM_NAME: "grpc",
            RPC_SERVICE: "Greeter",
            RPC_METHOD: "SayHello",
            DB_SYSTEM_NAME: "postgresql",
            DB_OPERATION_NAME: "SELECT",
            DB_COLLECTION_NAME: "users",
            MESSAGING_SYSTEM: "kafka",
            MESSAGING_OPERATION_NAME: "publish",
            MESSAGING_DESTINATION_NAME: "orders",
        }
        calls = self.record_span("all-attrs", kind=SpanKind.CLIENT, attributes=attributes)
        for key, value in attributes.items():
            self.assertEqual(calls.attributes[key], value)

    def test_messaging_destination_kept_when_normal(self):
        calls = self.record_span(
            "messaging-normal",
            kind=SpanKind.PRODUCER,
            attributes={MESSAGING_SYSTEM: "kafka", MESSAGING_DESTINATION_NAME: "orders"},
        )
        self.assertEqual(calls.attributes[MESSAGING_SYSTEM], "kafka")
        self.assertEqual(calls.attributes[MESSAGING_DESTINATION_NAME], "orders")

    def test_messaging_destination_dropped_when_temporary(self):
        calls = self.record_span(
            "messaging-temporary",
            kind=SpanKind.PRODUCER,
            attributes={
                MESSAGING_SYSTEM: "kafka",
                MESSAGING_DESTINATION_NAME: "orders",
                MESSAGING_DESTINATION_TEMPORARY: True,
            },
        )
        self.assertEqual(calls.attributes[MESSAGING_SYSTEM], "kafka")
        self.assertNotIn(MESSAGING_DESTINATION_NAME, calls.attributes)

    def test_messaging_destination_dropped_when_anonymous(self):
        calls = self.record_span(
            "messaging-anonymous",
            kind=SpanKind.PRODUCER,
            attributes={
                MESSAGING_SYSTEM: "kafka",
                MESSAGING_DESTINATION_NAME: "orders",
                MESSAGING_DESTINATION_ANONYMOUS: True,
            },
        )
        self.assertEqual(calls.attributes[MESSAGING_SYSTEM], "kafka")
        self.assertNotIn(MESSAGING_DESTINATION_NAME, calls.attributes)

    def test_legacy_messaging_destination_copied_under_own_key(self):
        calls = self.record_span(
            "messaging-legacy-dest",
            kind=SpanKind.PRODUCER,
            attributes={MESSAGING_SYSTEM: "kafka", SpanAttributes.MESSAGING_DESTINATION: "orders"},
        )
        self.assertEqual(calls.attributes[SpanAttributes.MESSAGING_DESTINATION], "orders")
        self.assertNotIn(MESSAGING_DESTINATION_NAME, calls.attributes)

    def test_canonical_messaging_destination_takes_precedence_over_legacy(self):
        calls = self.record_span(
            "messaging-dest-precedence",
            kind=SpanKind.PRODUCER,
            attributes={
                MESSAGING_SYSTEM: "kafka",
                MESSAGING_DESTINATION_NAME: "orders",
                SpanAttributes.MESSAGING_DESTINATION: "legacy-orders",
            },
        )
        self.assertEqual(calls.attributes[MESSAGING_DESTINATION_NAME], "orders")

    def test_legacy_messaging_destination_dropped_when_temporary(self):
        calls = self.record_span(
            "messaging-legacy-temporary",
            kind=SpanKind.PRODUCER,
            attributes={
                MESSAGING_SYSTEM: "kafka",
                SpanAttributes.MESSAGING_DESTINATION: "orders",
                MESSAGING_DESTINATION_TEMPORARY: True,
            },
        )
        self.assertNotIn(MESSAGING_DESTINATION_NAME, calls.attributes)

    def test_messaging_operation_name_copied(self):
        calls = self.record_span(
            "messaging-op-name",
            kind=SpanKind.PRODUCER,
            attributes={MESSAGING_SYSTEM: "kafka", MESSAGING_OPERATION_NAME: "publish"},
        )
        self.assertEqual(calls.attributes[MESSAGING_OPERATION_NAME], "publish")

    def test_legacy_rpc_system_copied_under_own_key(self):
        calls = self.record_span(
            "rpc-legacy-system",
            kind=SpanKind.CLIENT,
            attributes={RPC_SYSTEM: "grpc", RPC_METHOD: "SayHello"},
        )
        self.assertEqual(calls.attributes[RPC_SYSTEM], "grpc")
        self.assertNotIn(RPC_SYSTEM_NAME, calls.attributes)

    def test_canonical_rpc_system_name_takes_precedence_over_legacy(self):
        calls = self.record_span(
            "rpc-system-precedence",
            kind=SpanKind.CLIENT,
            attributes={RPC_SYSTEM_NAME: "grpc", RPC_SYSTEM: "apache_dubbo"},
        )
        self.assertEqual(calls.attributes[RPC_SYSTEM_NAME], "grpc")

    def test_cassandra_table_copied_under_own_key(self):
        calls = self.record_span(
            "cassandra-select",
            kind=SpanKind.CLIENT,
            attributes={DB_SYSTEM: "cassandra", DB_CASSANDRA_TABLE: "users"},
        )
        self.assertEqual(calls.attributes[DB_CASSANDRA_TABLE], "users")
        self.assertNotIn(DB_COLLECTION_NAME, calls.attributes)

    def test_cosmosdb_container_copied_under_own_key(self):
        calls = self.record_span(
            "cosmos-read",
            kind=SpanKind.CLIENT,
            attributes={DB_SYSTEM: "cosmosdb", DB_COSMOSDB_CONTAINER: "users"},
        )
        self.assertEqual(calls.attributes[DB_COSMOSDB_CONTAINER], "users")
        self.assertNotIn(DB_COLLECTION_NAME, calls.attributes)

    def test_db_collection_legacy_precedence_order(self):
        calls = self.record_span(
            "collection-precedence",
            kind=SpanKind.CLIENT,
            attributes={
                DB_SQL_TABLE: "sql_table",
                DB_MONGODB_COLLECTION: "mongo_coll",
                DB_CASSANDRA_TABLE: "cassandra_table",
                DB_COSMOSDB_CONTAINER: "cosmos_container",
            },
        )
        self.assertEqual(calls.attributes[DB_SQL_TABLE], "sql_table")
        self.assertNotIn(DB_COLLECTION_NAME, calls.attributes)

    def test_mongodb_collection_copied_under_own_key(self):
        calls = self.record_span(
            "mongo-find",
            kind=SpanKind.CLIENT,
            attributes={DB_SYSTEM: "mongodb", DB_MONGODB_COLLECTION: "users"},
        )
        self.assertEqual(calls.attributes[DB_MONGODB_COLLECTION], "users")
        self.assertNotIn(DB_COLLECTION_NAME, calls.attributes)

    def test_absent_attributes_not_copied(self):
        calls = self.record_span("bare", kind=SpanKind.INTERNAL)
        self.assertEqual(
            set(calls.attributes),
            {
                _SpanMetrics.SPAN_NAME,
                _SpanMetrics.SPAN_KIND,
                _SpanMetrics.STATUS_CODE,
                _SpanMetrics.SCHEMA,
                _SpanMetrics.LIB_VERSION,
            },
        )

    def test_all_span_kinds_mapped(self):
        for kind in (SpanKind.SERVER, SpanKind.CLIENT, SpanKind.INTERNAL, SpanKind.PRODUCER, SpanKind.CONSUMER):
            calls = self.record_span(f"kind-{kind.name}", kind=kind)
            self.assertEqual(calls.attributes[_SpanMetrics.SPAN_KIND], kind.name)

    def test_status_ok_recorded(self):
        calls = self.record_span("status-ok", status=Status(StatusCode.OK))
        self.assertEqual(calls.attributes[_SpanMetrics.STATUS_CODE], "OK")

    def test_status_error_recorded(self):
        calls = self.record_span("status-error", status=Status(StatusCode.ERROR))
        self.assertEqual(calls.attributes[_SpanMetrics.STATUS_CODE], "ERROR")

    def test_status_unset_by_default(self):
        calls = self.record_span("status-unset")
        self.assertEqual(calls.attributes[_SpanMetrics.STATUS_CODE], "UNSET")

    def test_counter_accumulates_for_repeated_span(self):
        self.record_span("repeat", kind=SpanKind.CLIENT, attributes={HTTP_REQUEST_METHOD: "GET"})
        calls = self.record_span("repeat", kind=SpanKind.CLIENT, attributes={HTTP_REQUEST_METHOD: "GET"})
        self.assertEqual(calls.value, 2)
        duration = self.get_metric_data_point(_SpanMetrics.DURATION_NAME, "repeat")
        self.assertEqual(duration.count, 2)

    def test_service_name_never_on_datapoint_even_with_resource(self):
        # service.name lives on the metric's resource (the host MeterProvider's resource); the
        # datapoint must not duplicate it, even when the span's resource carries it.
        tracer_provider, _ = self.create_tracer_provider(resource=Resource.create({SERVICE_NAME: "orders-service"}))
        tracer_provider.add_span_processor(self.processor)
        with tracer_provider.get_tracer(__name__).start_as_current_span("resource-span", kind=SpanKind.CLIENT):
            pass
        calls = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "resource-span")
        self.assertNotIn(SERVICE_NAME, calls.attributes)

    def test_calls_counter_uses_call_annotation_unit_and_resource_carries_service_name(self):
        self.record_span("unit-span")
        for resource_metric in self.memory_metrics_reader.get_metrics_data().resource_metrics:
            for scope_metric in resource_metric.scope_metrics:
                for metric in scope_metric.metrics:
                    if metric.name == _SpanMetrics.CALLS_NAME:
                        # Assert the literal, not _SpanMetrics.CALLS_UNIT — comparing the exported
                        # unit against the same constant the connector passes would be circular and
                        # let a typo in the constant slip through.
                        self.assertEqual(metric.unit, "{call}")
                        # The positive half of the service.name contract: the metric RESOURCE
                        # carries it (datapoint absence alone would also pass if it were dropped
                        # everywhere).
                        self.assertIn(SERVICE_NAME, resource_metric.resource.attributes)
                        return
        self.fail("calls metric not found")

    def test_default_meter_uses_global_provider_with_package_scope(self):
        self.tracer_provider.add_span_processor(SpanMetricsConnector())
        with self.tracer_provider.get_tracer(__name__).start_as_current_span("default-meter"):
            pass

        metrics_data = self.memory_metrics_reader.get_metrics_data()
        scope_metrics = [
            scope_metric
            for resource_metric in metrics_data.resource_metrics
            for scope_metric in resource_metric.scope_metrics
            if scope_metric.scope.name == _SpanMetrics.SCOPE_NAME
        ]

        self.assertEqual(len(scope_metrics), 1)
        self.assertEqual(scope_metrics[0].scope.version, __version__)
        self.assertIn(_SpanMetrics.CALLS_NAME, {metric.name for metric in scope_metrics[0].metrics})

    def test_shutdown_and_force_flush(self):
        self.assertIsNone(self.processor.shutdown())
        self.assertTrue(self.processor.force_flush())

    def test_shutdown_disables_recording(self):
        tracer = self.tracer_provider.get_tracer(__name__)
        with tracer.start_as_current_span("before_shutdown"):
            pass
        self.assertEqual(self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "before_shutdown").value, 1)

        self.processor.shutdown()

        with tracer.start_as_current_span("after_shutdown"):
            pass

        after_points = [
            point
            for metric in self.get_sorted_metrics()
            if metric.name == _SpanMetrics.CALLS_NAME
            for point in metric.data.data_points
            if point.attributes.get(_SpanMetrics.SPAN_NAME) == "after_shutdown"
        ]
        self.assertEqual(after_points, [])
        span = self.get_finished_spans().by_name("after_shutdown")
        self.assertNotIn(_SpanMetrics.SCHEMA, span.attributes or {})

    def test_malformed_span_never_raises(self):
        self.processor.on_start(object())
        self.processor.on_end(object())
        self.assertEqual(self.get_sorted_metrics(), [])

    def test_missing_end_time_still_counts_the_call(self):
        span = ReadableSpan(name="no_end_time", kind=SpanKind.INTERNAL, start_time=1, end_time=None)
        self.processor.on_end(span)

        calls = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "no_end_time")
        self.assertEqual(calls.value, 1)

        duration_points = [
            point
            for metric in self.get_sorted_metrics()
            if metric.name == _SpanMetrics.DURATION_NAME
            for point in metric.data.data_points
            if point.attributes.get(_SpanMetrics.SPAN_NAME) == "no_end_time"
        ]
        self.assertEqual(duration_points, [])


class TestSpanMetricsConnectorDerivedAttributes(SpanMetricsConnectorTestBase):
    """Deterministic per-family checks for the derived semantic-convention attributes.

    Each family (messaging op/consumer-group, peer, GenAI, AWS resource identity, FaaS) is copied
    through when present on the span, and keys outside the allowlist are dropped.
    """

    def test_messaging_operation_type_and_consumer_group_copied(self):
        calls = self.record_span(
            "messaging-op-type",
            kind=SpanKind.CONSUMER,
            attributes={
                MESSAGING_SYSTEM: "kafka",
                MESSAGING_OPERATION_TYPE: "receive",
                MESSAGING_CONSUMER_GROUP_NAME: "order-processors",
            },
        )
        self.assertEqual(calls.attributes[MESSAGING_OPERATION_TYPE], "receive")
        self.assertEqual(calls.attributes[MESSAGING_CONSUMER_GROUP_NAME], "order-processors")

    def test_peer_attributes_copied(self):
        calls = self.record_span(
            "peer",
            kind=SpanKind.CLIENT,
            attributes={
                SERVER_ADDRESS: "payments.example.com",
                SERVER_PORT: 8443,
                "network.peer.address": "10.0.0.1",  # not allowlisted
            },
        )
        self.assertEqual(calls.attributes[SERVER_ADDRESS], "payments.example.com")
        # server.port is an int per semconv, not a string dimension.
        self.assertEqual(calls.attributes[SERVER_PORT], 8443)
        self.assertNotIn("network.peer.address", calls.attributes)

    def test_legacy_peer_attributes_pass_through_under_legacy_keys(self):
        calls = self.record_span(
            "peer-legacy-client",
            kind=SpanKind.CLIENT,
            attributes={"net.peer.name": "payments.example.com", "net.peer.port": 8443},
        )
        self.assertEqual(calls.attributes["net.peer.name"], "payments.example.com")
        self.assertEqual(calls.attributes["net.peer.port"], 8443)
        self.assertNotIn(SERVER_ADDRESS, calls.attributes)
        self.assertNotIn(SERVER_PORT, calls.attributes)

    def test_legacy_server_span_peer_attributes_pass_through(self):
        calls = self.record_span(
            "peer-legacy-server",
            kind=SpanKind.SERVER,
            attributes={"net.host.name": "payments.example.com", "net.host.port": 8443},
        )
        self.assertEqual(calls.attributes["net.host.name"], "payments.example.com")
        self.assertEqual(calls.attributes["net.host.port"], 8443)
        self.assertNotIn(SERVER_ADDRESS, calls.attributes)
        self.assertNotIn(SERVER_PORT, calls.attributes)

    def test_current_peer_attributes_win_over_legacy(self):
        calls = self.record_span(
            "peer-precedence",
            kind=SpanKind.CLIENT,
            attributes={SERVER_ADDRESS: "payments.example.com", "net.peer.name": "legacy.example.com"},
        )
        self.assertEqual(calls.attributes[SERVER_ADDRESS], "payments.example.com")
        self.assertNotIn("net.peer.name", calls.attributes)

    def test_legacy_server_span_prefers_host_over_client_peer(self):
        # On a SERVER span the legacy net.peer.* keys describe the client; net.peer.port is the client's
        # ephemeral port and would make every connection a new metric series.
        calls = self.record_span(
            "peer-legacy-server-with-client",
            kind=SpanKind.SERVER,
            attributes={
                "net.peer.name": "client.example.com",
                "net.peer.port": 54321,
                "net.host.name": "payments.example.com",
                "net.host.port": 8443,
            },
        )
        self.assertEqual(calls.attributes["net.host.name"], "payments.example.com")
        self.assertEqual(calls.attributes["net.host.port"], 8443)
        self.assertNotIn("net.peer.name", calls.attributes)
        self.assertNotIn("net.peer.port", calls.attributes)
        self.assertNotIn(SERVER_ADDRESS, calls.attributes)
        self.assertNotIn(SERVER_PORT, calls.attributes)

    def test_legacy_server_span_with_only_client_peer_emits_no_peer_dimension(self):
        calls = self.record_span(
            "peer-legacy-server-client-only",
            kind=SpanKind.SERVER,
            attributes={"net.peer.name": "client.example.com", "net.peer.port": 54321},
        )
        for key in ("net.peer.name", "net.peer.port", "net.host.name", "net.host.port", SERVER_ADDRESS, SERVER_PORT):
            self.assertNotIn(key, calls.attributes)

    def test_legacy_peer_attributes_kept_for_non_server_kinds(self):
        # On CLIENT/PRODUCER/CONSUMER spans net.peer.* is the remote server or broker, so it is kept.
        for kind in (SpanKind.CLIENT, SpanKind.PRODUCER, SpanKind.CONSUMER, SpanKind.INTERNAL):
            with self.subTest(kind=kind.name):
                calls = self.record_span(
                    f"peer-legacy-{kind.name}",
                    kind=kind,
                    attributes={
                        "net.peer.name": "payments.example.com",
                        "net.peer.port": 8443,
                        "net.host.name": "local.example.com",
                        "net.host.port": 54321,
                    },
                )
                self.assertEqual(calls.attributes["net.peer.name"], "payments.example.com")
                self.assertEqual(calls.attributes["net.peer.port"], 8443)
                self.assertNotIn("net.host.name", calls.attributes)
                self.assertNotIn("net.host.port", calls.attributes)

    def test_stable_server_attributes_win_for_all_kinds(self):
        for kind in (SpanKind.SERVER, SpanKind.CLIENT):
            with self.subTest(kind=kind.name):
                calls = self.record_span(
                    f"peer-stable-{kind.name}",
                    kind=kind,
                    attributes={
                        SERVER_ADDRESS: "payments.example.com",
                        SERVER_PORT: 8443,
                        "net.peer.name": "other.example.com",
                        "net.peer.port": 54321,
                        "net.host.name": "local.example.com",
                        "net.host.port": 8080,
                    },
                )
                self.assertEqual(calls.attributes[SERVER_ADDRESS], "payments.example.com")
                self.assertEqual(calls.attributes[SERVER_PORT], 8443)
                for key in ("net.peer.name", "net.peer.port", "net.host.name", "net.host.port"):
                    self.assertNotIn(key, calls.attributes)

    def test_gen_ai_attributes_copied(self):
        calls = self.record_span(
            "gen-ai",
            kind=SpanKind.CLIENT,
            attributes={
                GEN_AI_REQUEST_MODEL: "claude-sonnet-4",
                GEN_AI_PROVIDER_NAME: "aws.bedrock",
                GEN_AI_OPERATION_NAME: "chat",
            },
        )
        self.assertEqual(calls.attributes[GEN_AI_REQUEST_MODEL], "claude-sonnet-4")
        self.assertEqual(calls.attributes[GEN_AI_PROVIDER_NAME], "aws.bedrock")
        self.assertEqual(calls.attributes[GEN_AI_OPERATION_NAME], "chat")

    def test_aws_resource_identity_attributes_copied(self):
        calls = self.record_span(
            "aws-resource-identity",
            kind=SpanKind.CLIENT,
            attributes={
                AWS_S3_BUCKET: "my-bucket",
                AWS_DYNAMODB_TABLE_NAMES: ("orders", "items"),
                AWS_LAMBDA_INVOKED_ARN: "arn:aws:lambda:us-east-1:123:function:fn",
                AWS_SNS_TOPIC_ARN: "arn:aws:sns:us-east-1:123:topic",
                AWS_SQS_QUEUE_URL: "https://sqs.us-east-1.amazonaws.com/123/queue",
            },
        )
        self.assertEqual(calls.attributes[AWS_S3_BUCKET], "my-bucket")
        # table_names stays a sequence per semconv; copied through unchanged, not normalized to a scalar.
        self.assertEqual(tuple(calls.attributes[AWS_DYNAMODB_TABLE_NAMES]), ("orders", "items"))
        self.assertEqual(calls.attributes[AWS_LAMBDA_INVOKED_ARN], "arn:aws:lambda:us-east-1:123:function:fn")
        self.assertEqual(calls.attributes[AWS_SNS_TOPIC_ARN], "arn:aws:sns:us-east-1:123:topic")
        self.assertEqual(calls.attributes[AWS_SQS_QUEUE_URL], "https://sqs.us-east-1.amazonaws.com/123/queue")

    def test_faas_attributes_copied(self):
        calls = self.record_span(
            "faas",
            kind=SpanKind.CLIENT,
            attributes={
                FAAS_INVOKED_NAME: "my-function",
                FAAS_INVOKED_PROVIDER: "aws",
                FAAS_INVOKED_REGION: "us-east-1",
                FAAS_TRIGGER: "http",
            },
        )
        self.assertEqual(calls.attributes[FAAS_INVOKED_NAME], "my-function")
        self.assertEqual(calls.attributes[FAAS_INVOKED_PROVIDER], "aws")
        self.assertEqual(calls.attributes[FAAS_INVOKED_REGION], "us-east-1")
        self.assertEqual(calls.attributes[FAAS_TRIGGER], "http")

    def test_not_allowlisted_key_dropped(self):
        calls = self.record_span(
            "not-allowlisted",
            kind=SpanKind.CLIENT,
            attributes={
                SERVER_ADDRESS: "payments.example.com",
                "aws.dynamodb.item_collection_metrics": "x",  # not allowlisted
                "gen_ai.prompt": "secret",  # not allowlisted
                "faas.name": "local-fn",  # not allowlisted (only faas.invoked_* are)
            },
        )
        self.assertEqual(calls.attributes[SERVER_ADDRESS], "payments.example.com")
        self.assertNotIn("aws.dynamodb.item_collection_metrics", calls.attributes)
        self.assertNotIn("gen_ai.prompt", calls.attributes)
        self.assertNotIn("faas.name", calls.attributes)


class TestSpanMetricsConnectorHttpClient(SpanMetricsConnectorTestBase):
    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            status = 500 if self.path.startswith("/boom") else 200
            self.send_response(status)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *args):
            return

    def setUp(self):
        super().setUp()
        self.server = HTTPServer(("127.0.0.1", 0), self._Handler)
        self.port = self.server.server_address[1]
        self.server_thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.server_thread.start()
        RequestsInstrumentor().instrument(tracer_provider=self.tracer_provider)

    def tearDown(self):
        RequestsInstrumentor().uninstrument()
        self.server.shutdown()
        self.server_thread.join(timeout=5)
        super().tearDown()

    def url(self, path):
        return f"http://127.0.0.1:{self.port}{path}"

    def test_successful_request_records_calls_and_duration(self):
        response = requests.get(self.url("/ok"), timeout=5)
        self.assertEqual(response.status_code, 200)

        span = self.get_finished_spans().by_name("GET")
        self.assertEqual(span.kind, SpanKind.CLIENT)
        self.assertSpanHasAttributes(
            span,
            {
                _SpanMetrics.SCHEMA: _SpanMetrics.SCHEMA_VERSION,
                _SpanMetrics.LIB_VERSION: __version__,
            },
        )

        calls, _ = self.assert_span_metrics("GET", span_kind="CLIENT", status_code="UNSET")
        self.assertEqual(calls.attributes[HTTP_METHOD], "GET")
        self.assertEqual(calls.attributes[HTTP_STATUS_CODE], 200)

    def test_server_error_marks_status_error(self):
        response = requests.get(self.url("/boom"), timeout=5)
        self.assertEqual(response.status_code, 500)

        calls = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "GET")
        self.assertEqual(calls.attributes[_SpanMetrics.STATUS_CODE], "ERROR")
        self.assertEqual(calls.attributes[HTTP_METHOD], "GET")
        self.assertEqual(calls.attributes[HTTP_STATUS_CODE], 500)

    def test_legacy_http_attributes_copied_under_own_key(self):
        calls = self.record_span(
            "legacy-http",
            kind=SpanKind.CLIENT,
            attributes={HTTP_METHOD: "POST", HTTP_STATUS_CODE: 201},
        )
        self.assertEqual(calls.attributes[HTTP_METHOD], "POST")
        self.assertEqual(calls.attributes[HTTP_STATUS_CODE], 201)
        self.assertNotIn(HTTP_REQUEST_METHOD, calls.attributes)
        self.assertNotIn(HTTP_RESPONSE_STATUS_CODE, calls.attributes)


class TestSpanMetricsConnectorPeerFromRealClientSpan(SpanMetricsConnectorTestBase):
    """End-to-end check that server.address flows from a real, instrumented client span.

    Mirrors the Java contract test that drives a real gRPC client call: here a real HTTP request
    through the requests instrumentor produces the client span. server.address is copied as a string
    dimension, and the HTTP client span reliably carries it once the instrumentation emits the stable
    HTTP semantic conventions (OTEL_SEMCONV_STABILITY_OPT_IN=http). This is the end-to-end check for
    the peer family.

    The other new families (GenAI, FaaS, and the AWS resource-identity keys) stay unit-only: the test
    harness has no real instrumentation that produces those spans, so they are covered deterministically
    in TestSpanMetricsConnector instead.
    """

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *args):
            return

    def setUp(self):
        super().setUp()
        self.server = HTTPServer(("127.0.0.1", 0), self._Handler)
        self.port = self.server.server_address[1]
        self.server_thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.server_thread.start()
        # The requests instrumentor emits server.address only under the stable HTTP semconv, gated by
        # this opt-in. The stability mode is a process-global initialized once from the environment,
        # so patch the env and reset the cached state to force re-initialization for this test.
        self._semconv_patch = patch.dict(os.environ, {"OTEL_SEMCONV_STABILITY_OPT_IN": "http"})
        self._semconv_patch.start()
        _OpenTelemetrySemanticConventionStability._initialized = False
        _OpenTelemetrySemanticConventionStability._initialize()
        RequestsInstrumentor().instrument(tracer_provider=self.tracer_provider)

    def tearDown(self):
        RequestsInstrumentor().uninstrument()
        self._semconv_patch.stop()
        # Reset the process-global stability state so later tests re-read the default environment.
        _OpenTelemetrySemanticConventionStability._initialized = False
        _OpenTelemetrySemanticConventionStability._initialize()
        self.server.shutdown()
        self.server_thread.join(timeout=5)
        super().tearDown()

    def test_server_address_flows_from_client_span(self):
        response = requests.get(f"http://127.0.0.1:{self.port}/ok", timeout=5)
        self.assertEqual(response.status_code, 200)

        span = self.get_finished_spans().by_name("GET")
        self.assertEqual(span.kind, SpanKind.CLIENT)

        calls = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "GET")
        # Older instrumentation emits the pre-1.21 net.peer.* keys, newer emits the stable server.*
        # keys; either spelling is a valid peer dimension, so accept whichever the installed version
        # produces.
        peer_address = calls.attributes.get(SERVER_ADDRESS, calls.attributes.get("net.peer.name"))
        peer_port = calls.attributes.get(SERVER_PORT, calls.attributes.get("net.peer.port"))
        self.assertEqual(peer_address, "127.0.0.1")
        # The peer port is an int per semconv, copied through as a numeric dimension.
        self.assertEqual(peer_port, self.port)


class TestSpanMetricsConnectorHttpServer(SpanMetricsConnectorTestBase):
    def setUp(self):
        super().setUp()
        self.app = Flask(__name__)

        @self.app.route("/items/<item_id>")
        def get_item(item_id):
            return {"status": "ok"}

        FlaskInstrumentor().instrument_app(
            self.app,
            tracer_provider=self.tracer_provider,
            meter_provider=self.meter_provider,
        )
        self.client = self.app.test_client()

    def tearDown(self):
        FlaskInstrumentor().uninstrument_app(self.app)
        super().tearDown()

    def test_server_request_records_route_and_kind(self):
        response = self.client.get("/items/42")
        self.assertEqual(response.status_code, 200)

        span = self.get_finished_spans().by_name("GET /items/<item_id>")
        self.assertEqual(span.kind, SpanKind.SERVER)

        calls, _ = self.assert_span_metrics("GET /items/<item_id>", span_kind="SERVER", status_code="UNSET")
        self.assertEqual(calls.attributes[HTTP_METHOD], "GET")
        self.assertEqual(calls.attributes[HTTP_STATUS_CODE], 200)
        self.assertEqual(calls.attributes[HTTP_ROUTE], "/items/<item_id>")

    def test_client_port_not_a_dimension_on_server_span(self):
        # Under the default (legacy) HTTP semconv the server span carries the client's ephemeral port as
        # net.peer.port; requests from different client ports must still aggregate into one series.
        for remote_port in (50001, 50002, 50003):
            response = self.client.get("/items/42", environ_base={"REMOTE_PORT": str(remote_port)})
            self.assertEqual(response.status_code, 200)

        peer_ports = {span.attributes.get("net.peer.port") for span in self.get_finished_spans()}
        self.assertEqual(peer_ports, {50001, 50002, 50003})

        calls = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "GET /items/<item_id>")
        self.assertEqual(calls.value, 3)
        self.assertNotIn("net.peer.port", calls.attributes)
        self.assertNotIn("net.peer.name", calls.attributes)


class TestSpanMetricsConnectorDb(SpanMetricsConnectorTestBase):
    def setUp(self):
        super().setUp()
        SQLite3Instrumentor().instrument(tracer_provider=self.tracer_provider)
        self.connection = sqlite3.connect(":memory:")
        cursor = self.connection.cursor()
        cursor.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        cursor.close()
        self.memory_exporter.clear()

    def tearDown(self):
        self.connection.close()
        SQLite3Instrumentor().uninstrument()
        super().tearDown()

    def test_select_records_db_attributes(self):
        cursor = self.connection.cursor()
        cursor.execute("SELECT name FROM users WHERE id = 1")
        cursor.fetchall()
        cursor.close()

        span = self.get_finished_spans().by_name("SELECT")
        self.assertEqual(span.kind, SpanKind.CLIENT)

        calls, _ = self.assert_span_metrics("SELECT", span_kind="CLIENT", status_code="UNSET")
        self.assertEqual(calls.attributes[DB_SYSTEM], "sqlite")

    def test_operations_recorded_under_distinct_span_names(self):
        cursor = self.connection.cursor()
        cursor.execute("INSERT INTO users (name) VALUES ('alice')")
        cursor.execute("SELECT name FROM users")
        cursor.fetchall()
        cursor.close()

        insert = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "INSERT")
        select = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "SELECT")
        self.assertEqual(insert.value, 1)
        self.assertEqual(select.value, 1)
        self.assertEqual(insert.attributes[DB_SYSTEM], "sqlite")
        self.assertEqual(select.attributes[DB_SYSTEM], "sqlite")

    def test_legacy_db_attributes_copied_under_own_key(self):
        calls = self.record_span(
            "legacy-db",
            kind=SpanKind.CLIENT,
            attributes={
                DB_SYSTEM: "postgresql",
                DB_OPERATION: "SELECT",
                DB_SQL_TABLE: "users",
            },
        )
        self.assertEqual(calls.attributes[DB_SYSTEM], "postgresql")
        self.assertEqual(calls.attributes[DB_OPERATION], "SELECT")
        self.assertEqual(calls.attributes[DB_SQL_TABLE], "users")
        self.assertNotIn(DB_SYSTEM_NAME, calls.attributes)
        self.assertNotIn(DB_OPERATION_NAME, calls.attributes)
        self.assertNotIn(DB_COLLECTION_NAME, calls.attributes)


class TestSpanMetricsConnectorRpc(SpanMetricsConnectorTestBase):
    def setUp(self):
        super().setUp()
        BotocoreInstrumentor().instrument(tracer_provider=self.tracer_provider)
        self.client = botocore.session.get_session().create_client(
            "s3",
            region_name="us-east-1",
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )

    def tearDown(self):
        BotocoreInstrumentor().uninstrument()
        super().tearDown()

    def test_successful_call_records_rpc_attributes(self):
        stubber = Stubber(self.client)
        stubber.add_response("list_buckets", {"Buckets": [{"Name": "my-bucket"}]})
        with stubber:
            self.client.list_buckets()

        span = self.get_finished_spans().by_name("S3.ListBuckets")
        self.assertEqual(span.kind, SpanKind.CLIENT)

        calls, _ = self.assert_span_metrics("S3.ListBuckets", span_kind="CLIENT", status_code="UNSET")
        self.assertEqual(span.attributes[RPC_SYSTEM], "aws-api")
        self.assertEqual(calls.attributes[RPC_SYSTEM], "aws-api")
        self.assertNotIn(RPC_SYSTEM_NAME, calls.attributes)
        self.assertEqual(calls.attributes[RPC_SERVICE], "S3")
        self.assertEqual(calls.attributes[RPC_METHOD], "ListBuckets")

    def test_error_call_marks_status_error(self):
        stubber = Stubber(self.client)
        stubber.add_client_error("list_buckets", service_error_code="AccessDenied", http_status_code=403)
        with stubber:
            with self.assertRaises(ClientError):
                self.client.list_buckets()

        calls = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "S3.ListBuckets")
        self.assertEqual(calls.attributes[_SpanMetrics.STATUS_CODE], "ERROR")
        self.assertEqual(calls.attributes[RPC_SERVICE], "S3")
        self.assertEqual(calls.attributes[RPC_METHOD], "ListBuckets")


class TestSpanMetricsConnectorMessaging(SpanMetricsConnectorTestBase):
    QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123456789012/orders"

    def setUp(self):
        super().setUp()
        BotocoreInstrumentor().instrument(tracer_provider=self.tracer_provider)
        self.client = botocore.session.get_session().create_client(
            "sqs",
            region_name="us-east-1",
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )

    def tearDown(self):
        BotocoreInstrumentor().uninstrument()
        super().tearDown()

    def test_send_message_records_messaging_attributes(self):
        stubber = Stubber(self.client)
        stubber.add_response("send_message", {"MessageId": "msg-1", "MD5OfMessageBody": "abc"})
        with stubber:
            self.client.send_message(QueueUrl=self.QUEUE_URL, MessageBody="hello")

        span = self.get_finished_spans().by_name("SQS.SendMessage")
        self.assertEqual(span.kind, SpanKind.CLIENT)
        self.assertEqual(span.attributes[SpanAttributes.MESSAGING_DESTINATION], "orders")

        calls, _ = self.assert_span_metrics("SQS.SendMessage", span_kind="CLIENT", status_code="UNSET")
        self.assertEqual(calls.attributes[MESSAGING_SYSTEM], "aws.sqs")
        self.assertEqual(calls.attributes[SpanAttributes.MESSAGING_DESTINATION], "orders")
        self.assertNotIn(MESSAGING_DESTINATION_NAME, calls.attributes)
        self.assertEqual(calls.attributes[RPC_SYSTEM], "aws-api")
        self.assertEqual(calls.attributes[RPC_SERVICE], "SQS")
        self.assertEqual(calls.attributes[RPC_METHOD], "SendMessage")

    def test_send_message_error_marks_status_error(self):
        stubber = Stubber(self.client)
        stubber.add_client_error(
            "send_message",
            service_error_code="AWS.SimpleQueueService.NonExistentQueue",
            http_status_code=400,
        )
        with stubber:
            with self.assertRaises(ClientError):
                self.client.send_message(QueueUrl=self.QUEUE_URL, MessageBody="hello")

        calls = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "SQS.SendMessage")
        self.assertEqual(calls.attributes[_SpanMetrics.STATUS_CODE], "ERROR")
        self.assertEqual(calls.attributes[MESSAGING_SYSTEM], "aws.sqs")
        self.assertEqual(calls.attributes[SpanAttributes.MESSAGING_DESTINATION], "orders")


class TestSpanMetricsConnectorSqlAlchemy(SpanMetricsConnectorTestBase):
    def setUp(self):
        super().setUp()
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        SQLAlchemyInstrumentor().instrument(engine=self.engine, tracer_provider=self.tracer_provider)
        self.connection = self.engine.connect()
        self.connection.execute(text("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)"))
        self.memory_exporter.clear()

    def tearDown(self):
        self.connection.close()
        SQLAlchemyInstrumentor().uninstrument()
        self.engine.dispose()
        super().tearDown()

    def test_select_records_db_attributes(self):
        self.connection.execute(text("SELECT name FROM users WHERE id = 1")).fetchall()

        span = self.get_finished_spans().by_name("SELECT :memory:")
        self.assertEqual(span.kind, SpanKind.CLIENT)
        self.assertEqual(span.attributes[DB_SYSTEM], "sqlite")

        calls, _ = self.assert_span_metrics("SELECT :memory:", span_kind="CLIENT", status_code="UNSET")
        self.assertEqual(calls.attributes[DB_SYSTEM], "sqlite")
        self.assertEqual(calls.attributes[DB_OPERATION], "SELECT :memory:")
        self.assertNotIn(DB_SYSTEM_NAME, calls.attributes)
        self.assertNotIn(DB_OPERATION_NAME, calls.attributes)

    def test_operations_recorded_under_distinct_span_names(self):
        self.connection.execute(text("INSERT INTO users (name) VALUES ('alice')"))
        self.connection.execute(text("SELECT name FROM users")).fetchall()

        insert = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "INSERT :memory:")
        select = self.get_metric_data_point(_SpanMetrics.CALLS_NAME, "SELECT :memory:")
        self.assertEqual(insert.value, 1)
        self.assertEqual(select.value, 1)
        self.assertEqual(insert.attributes[DB_SYSTEM], "sqlite")
        self.assertEqual(select.attributes[DB_SYSTEM], "sqlite")
        self.assertEqual(insert.attributes[DB_OPERATION], "INSERT :memory:")
        self.assertEqual(select.attributes[DB_OPERATION], "SELECT :memory:")


class TestSpanMetricsConnectorActivation(TestBase):
    def assert_signing_and_recording(self, *, exporter, recording, signs_span, records_metrics):
        connector, reader = self.build_connector(exporter=exporter, recording=recording)
        span = self.record_span(connector)

        self.assertEqual(_SpanMetrics.SCHEMA in (span.attributes or {}), signs_span)
        self.assertEqual(self.metrics_recorded(reader), records_metrics)

    def test_if_metrics_exporter_unset_then_spans_are_signed_and_metrics_recorded(self):
        self.assert_signing_and_recording(exporter=None, recording=True, signs_span=True, records_metrics=True)

    def test_if_otlp_metrics_exporter_configured_then_spans_are_signed_and_metrics_recorded(self):
        self.assert_signing_and_recording(exporter="otlp", recording=True, signs_span=True, records_metrics=True)

    def test_if_otlp_metrics_exporter_configured_uppercase_then_spans_are_signed(self):
        self.assert_signing_and_recording(exporter="OTLP", recording=True, signs_span=True, records_metrics=True)

    def test_if_otlp_among_configured_metrics_exporters_then_spans_are_signed(self):
        self.assert_signing_and_recording(
            exporter="otlp,console", recording=True, signs_span=True, records_metrics=True
        )

    def test_if_metrics_exporter_only_contains_otlp_then_spans_are_not_signed_but_metrics_recorded(self):
        self.assert_signing_and_recording(
            exporter="otlp-vendor", recording=True, signs_span=False, records_metrics=True
        )

    def test_if_metrics_exporter_is_none_then_spans_are_not_signed_but_metrics_recorded(self):
        self.assert_signing_and_recording(exporter="none", recording=True, signs_span=False, records_metrics=True)

    def test_if_prometheus_metrics_exporter_configured_then_spans_are_not_signed_but_metrics_recorded(self):
        self.assert_signing_and_recording(exporter="prometheus", recording=True, signs_span=False, records_metrics=True)

    def test_if_console_metrics_exporter_configured_then_spans_are_not_signed_but_metrics_recorded(self):
        self.assert_signing_and_recording(exporter="console", recording=True, signs_span=False, records_metrics=True)

    def test_if_metrics_exporter_is_empty_then_spans_are_not_signed_but_metrics_recorded(self):
        self.assert_signing_and_recording(exporter="", recording=True, signs_span=False, records_metrics=True)

    def test_if_noop_counter_and_otlp_metrics_exporter_configured_then_spans_are_not_signed_and_metrics_not_recorded(
        self,
    ):
        self.assert_signing_and_recording(exporter="otlp", recording=False, signs_span=False, records_metrics=False)

    def test_if_noop_counter_and_metrics_exporter_unset_then_spans_are_not_signed_and_metrics_not_recorded(self):
        self.assert_signing_and_recording(exporter=None, recording=False, signs_span=False, records_metrics=False)

    def test_if_host_asks_to_mark_spans_then_exporter_setting_is_ignored(self):
        for exporter in ("none", "console", "otlp/sigv4", None):
            with self.subTest(exporter=exporter):
                connector, reader = self.build_connector(exporter=exporter, recording=True, mark_spans=True)
                self.assertIn(_SpanMetrics.SCHEMA, self.record_span(connector).attributes)
                self.assertTrue(self.metrics_recorded(reader))

    def test_if_host_asks_not_to_mark_spans_then_spans_are_not_signed_but_metrics_recorded(self):
        connector, reader = self.build_connector(exporter="otlp", recording=True, mark_spans=False)
        self.assertNotIn(_SpanMetrics.SCHEMA, self.record_span(connector).attributes or {})
        self.assertTrue(self.metrics_recorded(reader))

    def test_if_host_asks_to_mark_spans_with_noop_meter_then_spans_are_not_signed(self):
        connector, _ = self.build_connector(exporter="otlp", recording=False, mark_spans=True)
        self.assertNotIn(_SpanMetrics.SCHEMA, self.record_span(connector).attributes or {})

    def build_connector(self, *, exporter, recording, mark_spans=None):
        environ = {key: value for key, value in os.environ.items() if key != OTEL_METRICS_EXPORTER}
        if exporter is not None:
            environ[OTEL_METRICS_EXPORTER] = exporter
        meter_provider, reader = self.create_meter_provider() if recording else (NoOpMeterProvider(), None)
        with patch.dict(os.environ, environ, clear=True):
            return SpanMetricsConnector(meter_provider=meter_provider, mark_spans=mark_spans), reader

    def record_span(self, connector):
        tracer_provider, span_exporter = self.create_tracer_provider()
        tracer_provider.add_span_processor(connector)
        with tracer_provider.get_tracer(__name__).start_as_current_span("activation"):
            pass
        tracer_provider.force_flush()
        return span_exporter.get_finished_spans()[0]

    @staticmethod
    def metrics_recorded(reader):
        if reader is None:
            return False
        return any(
            metric.name == _SpanMetrics.CALLS_NAME
            for resource_metric in reader.get_metrics_data().resource_metrics or []
            for scope_metric in resource_metric.scope_metrics
            for metric in scope_metric.metrics
        )
