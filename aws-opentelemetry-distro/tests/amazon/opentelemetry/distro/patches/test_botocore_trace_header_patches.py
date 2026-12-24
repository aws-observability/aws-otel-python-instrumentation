# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import os
from typing import Optional
from unittest import TestCase
from unittest.mock import MagicMock, patch

from botocore.awsrequest import AWSRequest

from amazon.opentelemetry.distro.patches._botocore_patches import (
    _apply_botocore_prepare_request_patch,
    _inject_trace_headers,
)
from opentelemetry import baggage, context
from opentelemetry.baggage.propagation import W3CBaggagePropagator
from opentelemetry.instrumentation.botocore import AiobotocoreInstrumentor, BotocoreInstrumentor
from opentelemetry.propagators.aws.aws_xray_propagator import TRACE_HEADER_KEY, AwsXRayPropagator
from opentelemetry.propagators.composite import CompositePropagator
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import Span
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

_LAMBDA_TRACE_HEADER = "Root=1-11111111-111111111111111111111111;Parent=2222222222222222;Sampled=0;Lineage=2:a87bd80c:1"
_LAMBDA_ENV = {"AWS_LAMBDA_FUNCTION_NAME": "test-function", "_X_AMZN_TRACE_ID": _LAMBDA_TRACE_HEADER}


def _span_trace_header(span: Span) -> str:
    span_context = span.get_span_context()
    trace_id = f"{span_context.trace_id:032x}"
    return f"Root=1-{trace_id[:8]}-{trace_id[8:]};Parent={span_context.span_id:016x};Sampled=1"


def _new_request(trace_header: Optional[str] = None) -> AWSRequest:
    request = AWSRequest(method="POST", url="https://sqs.us-east-1.amazonaws.com/")
    if trace_header is not None:
        request.headers[TRACE_HEADER_KEY] = trace_header
    return request


class TestBotocoreTraceHeaderPatches(TestCase):
    def setUp(self):
        self.tracer = TracerProvider().get_tracer(__name__)
        self.propagator = CompositePropagator(
            [TraceContextTextMapPropagator(), W3CBaggagePropagator(), AwsXRayPropagator()]
        )
        # Run tests outside of Lambda unless a test opts in
        env_patcher = patch.dict(os.environ)
        env_patcher.start()
        self.addCleanup(env_patcher.stop)
        os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        os.environ.pop("_X_AMZN_TRACE_ID", None)

    def _inject(self, request: AWSRequest, times: int = 1) -> Span:
        with self.tracer.start_as_current_span("test") as span:
            for _ in range(times):
                _inject_trace_headers(self.propagator, request.headers)
        return span

    def _assert_single_trace_header(self, request: AWSRequest, expected: str):
        self.assertEqual(request.headers.get_all(TRACE_HEADER_KEY), [expected])

    def test_existing_header_with_lineage_is_merged(self):
        request = _new_request(_LAMBDA_TRACE_HEADER)
        span = self._inject(request)
        self._assert_single_trace_header(request, _span_trace_header(span) + ";Lineage=2:a87bd80c:1")

    def test_existing_header_without_lineage_is_replaced(self):
        request = _new_request("Root=1-11111111-111111111111111111111111;Parent=2222222222222222;Sampled=0")
        span = self._inject(request)
        self._assert_single_trace_header(request, _span_trace_header(span))

    def test_unknown_fields_are_preserved_in_order(self):
        request = _new_request(
            "Self=1-33333333-333333333333333333333333;Root=1-11111111-111111111111111111111111;Foo=bar"
        )
        span = self._inject(request)
        self._assert_single_trace_header(
            request, _span_trace_header(span) + ";Self=1-33333333-333333333333333333333333;Foo=bar"
        )

    def test_header_is_untouched_without_active_span(self):
        request = _new_request(_LAMBDA_TRACE_HEADER)
        _inject_trace_headers(self.propagator, request.headers)
        self._assert_single_trace_header(request, _LAMBDA_TRACE_HEADER)
        self.assertNotIn("traceparent", request.headers)

    def test_baggage_is_injected_without_active_span(self):
        request = _new_request(_LAMBDA_TRACE_HEADER)
        token = context.attach(baggage.set_baggage("key", "value"))
        try:
            _inject_trace_headers(self.propagator, request.headers)
        finally:
            context.detach(token)
        self._assert_single_trace_header(request, _LAMBDA_TRACE_HEADER)
        self.assertEqual(request.headers.get_all("baggage"), ["key=value"])

    @patch.dict(os.environ, _LAMBDA_ENV)
    def test_lambda_environment_trace_header_is_used_when_header_is_absent(self):
        request = _new_request()
        span = self._inject(request)
        self._assert_single_trace_header(request, _span_trace_header(span) + ";Lineage=2:a87bd80c:1")

    @patch.dict(os.environ, {"_X_AMZN_TRACE_ID": _LAMBDA_TRACE_HEADER})
    def test_trace_header_environment_is_ignored_outside_lambda(self):
        request = _new_request()
        span = self._inject(request)
        self._assert_single_trace_header(request, _span_trace_header(span))

    @patch.dict(os.environ, _LAMBDA_ENV)
    def test_existing_header_takes_precedence_over_lambda_environment(self):
        request = _new_request("Root=1-11111111-111111111111111111111111;Lineage=5:11111111:2")
        span = self._inject(request)
        self._assert_single_trace_header(request, _span_trace_header(span) + ";Lineage=5:11111111:2")

    def test_repeated_injection_is_idempotent(self):
        request = _new_request(_LAMBDA_TRACE_HEADER)
        span = self._inject(request, times=2)
        self._assert_single_trace_header(request, _span_trace_header(span) + ";Lineage=2:a87bd80c:1")
        self.assertEqual(len(request.headers.get_all("traceparent")), 1)

    def test_all_propagator_headers_are_set_once(self):
        request = _new_request(_LAMBDA_TRACE_HEADER)
        request.headers["traceparent"] = "00-11111111111111111111111111111111-2222222222222222-00"
        request.headers["baggage"] = "stale=value"
        token = context.attach(baggage.set_baggage("key", "value"))
        try:
            span = self._inject(request)
        finally:
            context.detach(token)
        span_context = span.get_span_context()
        self.assertEqual(
            request.headers.get_all("traceparent"),
            [f"00-{span_context.trace_id:032x}-{span_context.span_id:016x}-{span_context.trace_flags:02x}"],
        )
        self.assertEqual(request.headers.get_all("baggage"), ["key=value"])
        self._assert_single_trace_header(request, _span_trace_header(span) + ";Lineage=2:a87bd80c:1")

    def test_patched_botocore_and_aiobotocore_instrumentors_inject_single_header(self):
        with patch.object(BotocoreInstrumentor, "_patched_endpoint_prepare_request"), patch.object(
            AiobotocoreInstrumentor, "_patched_endpoint_prepare_request"
        ):
            _apply_botocore_prepare_request_patch()
            botocore_instrumentor = BotocoreInstrumentor()
            botocore_instrumentor.propagator = self.propagator
            aiobotocore_instrumentor = AiobotocoreInstrumentor()
            request = _new_request(_LAMBDA_TRACE_HEADER)
            wrapped = MagicMock(return_value="prepared")

            with self.tracer.start_as_current_span("test") as span:
                # Both instrumentors wrap botocore.endpoint.Endpoint.prepare_request
                for instrumentor in (aiobotocore_instrumentor, botocore_instrumentor):
                    result = instrumentor._patched_endpoint_prepare_request(wrapped, None, (request,), {})
                    self.assertEqual(result, "prepared")

        self.assertEqual(wrapped.call_count, 2)
        self._assert_single_trace_header(request, _span_trace_header(span) + ";Lineage=2:a87bd80c:1")
        self.assertEqual(len(request.headers.get_all("traceparent")), 1)
