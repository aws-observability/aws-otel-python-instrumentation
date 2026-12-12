# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Base for the CLOUDWATCH_APM_MODE contract tests: the Django app with Application Signals and a mode, the OTLP
metrics exporter and the Application Signals metrics exporter pointed at the mock collector over OTLP/HTTP."""

from typing import Dict, List, Set

from mock_collector_client import ResourceScopeMetric, ResourceScopeSpan
from requests import Response
from typing_extensions import override

from amazon.base.contract_test_base import ContractTestBase
from opentelemetry.proto.trace.v1.trace_pb2 import Span

SPAN_METRICS_SCOPE = "cloudwatch.plugin.otel.span_metrics"
SPAN_METRICS_CALLS = "traces.span.metrics.calls"
SPAN_METRICS_DURATION = "traces.span.metrics.duration"
APP_SIGNALS_SCOPE = "AwsSpanMetricsProcessor"
SPAN_MARKER = "aws.otel.span.metrics.schema"


class ApmModeContractTestBase(ContractTestBase):
    __test__ = False

    def apm_mode(self) -> str:
        raise NotImplementedError

    @override
    @staticmethod
    def get_application_image_name() -> str:
        return "aws-application-signals-tests-django-app"

    @override
    def get_application_wait_pattern(self) -> str:
        return "Quit the server with CONTROL-C."

    @override
    def get_application_otel_service_name(self) -> str:
        return f"apm-mode-{self.apm_mode()}"

    @override
    def get_application_extra_environment_variables(self) -> Dict[str, str]:
        # The base configuration sets OTEL_METRICS_EXPORTER=none explicitly, which the mode would otherwise default to
        # otlp. Point the OTLP metrics exporter at the mock collector's OTLP/HTTP port. That exporter exports every
        # metric of the app; leave out the system metrics, which at the 50 ms export interval of the contract tests grow
        # the mock collector's responses past the gRPC message size limit.
        return {
            "OTEL_PYTHON_DISABLED_INSTRUMENTATIONS": "system_metrics",
            "DJANGO_SETTINGS_MODULE": "django_server.settings",
            "CLOUDWATCH_APM_MODE": self.apm_mode(),
            "OTEL_METRICS_EXPORTER": "otlp",
            "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "http/protobuf",
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "http://collector:4316/v1/metrics",
            # OTEL_EXPORTER_OTLP_METRICS_PROTOCOL also selects the protocol of the Application Signals metrics exporter,
            # so point that one at the mock collector's OTLP/HTTP port too, as the CloudWatch agent operator does.
            "OTEL_AWS_APPLICATION_SIGNALS_EXPORTER_ENDPOINT": "http://collector:4316/v1/metrics",
        }

    def call_success(self) -> None:
        response: Response = self.send_request("GET", "success")
        self.assertEqual(200, response.status_code)

    @staticmethod
    def scopes_of(metrics: List[ResourceScopeMetric], metric_name: str) -> Set[str]:
        return {
            metric.scope_metrics.scope.name for metric in metrics if metric.metric.name.lower() == metric_name.lower()
        }

    def server_span(self, spans: List[ResourceScopeSpan]) -> Span:
        for resource_scope_span in spans:
            span = resource_scope_span.span
            if span.name == "GET success" and span.kind == Span.SPAN_KIND_SERVER:
                return span
        self.fail("no SERVER span GET success")
        return None

    @staticmethod
    def attribute_keys(span: Span) -> Set[str]:
        return {attribute.key for attribute in span.attributes}
