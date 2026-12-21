# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import os
from typing import List
from unittest import TestCase
from unittest.mock import MagicMock, patch

from amazon.opentelemetry.distro._aws_attribute_keys import AWS_CONSUMER_PARENT_SPAN_KIND, AWS_LOCAL_OPERATION
from amazon.opentelemetry.distro._aws_span_processing_util import (
    _AWS_LAMBDA_FUNCTION_NAME,
    MAX_KEYWORD_LENGTH,
    _get_dialect_keywords,
    extract_api_path_value,
    get_attribute_with_fallback,
    get_egress_operation,
    get_ingress_operation,
    get_key_with_fallback,
    is_aws_sdk_span,
    is_consumer_process_span,
    is_db_span,
    is_key_present,
    is_local_root,
    should_generate_dependency_metric_attributes,
    should_generate_service_metric_attributes,
    should_use_internal_operation,
)
from opentelemetry.sdk.trace import Span, SpanContext
from opentelemetry.sdk.util.instrumentation import InstrumentationScope
from opentelemetry.semconv._incubating.attributes.messaging_attributes import MESSAGING_OPERATION_TYPE
from opentelemetry.semconv.attributes.db_attributes import DB_OPERATION_NAME, DB_QUERY_TEXT, DB_SYSTEM_NAME
from opentelemetry.semconv.trace import MessagingOperationValues, SpanAttributes
from opentelemetry.trace import SpanKind
from opentelemetry.util.types import Attributes

_UNKNOWN_OPERATION: str = "UnknownOperation"
_INTERNAL_OPERATION: str = "InternalOperation"
_DEFAULT_PATH_VALUE: str = "/"


# pylint: disable=too-many-public-methods
class TestAwsSpanProcessingUtil(TestCase):
    def setUp(self):
        self.attributes_mock: Attributes = MagicMock()
        self.span_data_mock: Span = MagicMock()
        self.span_context_mock: SpanContext = MagicMock()
        self.span_data_mock.get_span_context.return_value = self.span_context_mock
        self.span_data_mock.attributes = self.attributes_mock
        self.attributes_mock.get = MagicMock(return_value=None)

    def test_get_ingress_operation_valid_name(self):
        valid_name: str = "ValidName"
        self.span_data_mock.name = valid_name
        self.span_data_mock.kind = SpanKind.SERVER
        actual_operation: str = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, valid_name)

    def test_get_ingress_operation_with_not_server(self):
        valid_name: str = "ValidName"
        self.span_data_mock.name = valid_name
        self.span_data_mock.kind = SpanKind.CLIENT
        actual_operation: str = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, _INTERNAL_OPERATION)

    @patch.dict(os.environ, {_AWS_LAMBDA_FUNCTION_NAME: "MyLambda"})
    def test_get_ingress_operation_in_lambda(self):
        valid_name: str = "ValidName"
        self.span_data_mock.name = valid_name
        self.span_data_mock.kind = SpanKind.SERVER
        actual_operation: str = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, "MyLambda/FunctionHandler")

    def test_get_ingress_operation_http_method_name_and_no_fallback(self):
        invalid_name: str = "GET"
        self.span_data_mock.name = invalid_name
        self.span_data_mock.kind = SpanKind.SERVER

        def attributes_get_side_effect(key):
            if key == SpanAttributes.HTTP_METHOD:
                return invalid_name
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        actual_operation: str = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, _UNKNOWN_OPERATION)

    def test_get_ingress_operation_null_name_and_no_fallback(self):
        invalid_name: str = None
        self.span_data_mock.name = invalid_name
        self.span_data_mock.kind = SpanKind.SERVER
        actual_operation: str = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, _UNKNOWN_OPERATION)

    def test_get_ingress_operation_unknown_name_and_no_fallback(self):
        invalid_name: str = _UNKNOWN_OPERATION
        self.span_data_mock.name = invalid_name
        self.span_data_mock.kind = SpanKind.SERVER
        actual_operation: str = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, _UNKNOWN_OPERATION)

    def test_get_ingress_operation_invalid_name_and_valid_target(self):
        invalid_name = None
        valid_target: str = "/"
        self.span_data_mock.name = invalid_name
        self.span_data_mock.kind = SpanKind.SERVER

        def attributes_get_side_effect(key):
            if key == SpanAttributes.HTTP_TARGET:
                return valid_target
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        actual_operation = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, valid_target)

    def test_get_ingress_operation_invalid_name_and_valid_target_and_method(self):
        invalid_name = None
        valid_target: str = "/"
        valid_method: str = "GET"
        self.span_data_mock.name = invalid_name
        self.span_data_mock.kind = SpanKind.SERVER

        def attributes_get_side_effect(key):
            if key == SpanAttributes.HTTP_TARGET:
                return valid_target
            if key == SpanAttributes.HTTP_METHOD:
                return valid_method
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        actual_operation = get_ingress_operation(self, self.span_data_mock)
        expected_operation = f"{valid_method} {valid_target}"
        self.assertEqual(actual_operation, expected_operation)

    def test_get_ingress_operation_invalid_name_and_stable_url_path(self):
        # Stable-only HTTP semconv (OTEL_SEMCONV_STABILITY_OPT_IN=http): legacy http.target/http.url
        # are absent, so the operation must fall back to stable url.path. Without this an unmatched
        # request yields UnknownOperation and is dropped.
        self.span_data_mock.name = None
        self.span_data_mock.kind = SpanKind.SERVER

        def attributes_get_side_effect(key):
            if key == SpanAttributes.URL_PATH:
                return "/wp-admin"
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        actual_operation = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, "/wp-admin")

    def test_get_ingress_operation_invalid_name_and_stable_url_path_and_method(self):
        # Stable url.path + stable http.request.method → "GET /wp-admin".
        self.span_data_mock.name = None
        self.span_data_mock.kind = SpanKind.SERVER

        def attributes_get_side_effect(key):
            if key == SpanAttributes.URL_PATH:
                return "/wp-admin"
            if key == SpanAttributes.HTTP_REQUEST_METHOD:
                return "GET"
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        actual_operation = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, "GET /wp-admin")

    def test_get_ingress_operation_invalid_name_and_stable_url_full(self):
        # Only stable url.full present → path extracted via urlparse.
        self.span_data_mock.name = None
        self.span_data_mock.kind = SpanKind.SERVER

        def attributes_get_side_effect(key):
            if key == SpanAttributes.URL_FULL:
                return "https://example.com/wp-admin/login?a=b"
            if key == SpanAttributes.HTTP_REQUEST_METHOD:
                return "POST"
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        actual_operation = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, "POST /wp-admin")

    def test_get_ingress_operation_legacy_target_preferred_over_stable_url_path(self):
        # When both legacy http.target and stable url.path are present, legacy wins (legacy-first
        # ordering) so App Signals behavior under default/legacy semconv is unchanged.
        self.span_data_mock.name = None
        self.span_data_mock.kind = SpanKind.SERVER

        def attributes_get_side_effect(key):
            if key == SpanAttributes.HTTP_TARGET:
                return "/legacy"
            if key == SpanAttributes.URL_PATH:
                return "/stable"
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        actual_operation = get_ingress_operation(self, self.span_data_mock)
        self.assertEqual(actual_operation, "/legacy")

    def test_get_egress_operation_use_internal_operation(self):
        invalid_name = None
        self.span_data_mock.name = invalid_name
        self.span_data_mock.kind = SpanKind.CONSUMER

        actual_operation = get_egress_operation(self.span_data_mock)
        self.assertEqual(actual_operation, _INTERNAL_OPERATION)

    def test_get_egress_operation_get_local_operation(self):
        operation: str = "TestOperation"

        def attributes_get_side_effect(key):
            if key == AWS_LOCAL_OPERATION:
                return operation
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        self.span_data_mock.kind = SpanKind.SERVER

        actual_operation = get_egress_operation(self.span_data_mock)
        self.assertEqual(actual_operation, operation)

    def test_is_key_present_key_present(self):
        def attributes_get_side_effect(key):
            if key == SpanAttributes.HTTP_TARGET:
                return "target"
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        self.assertTrue(is_key_present(self.span_data_mock, SpanAttributes.HTTP_TARGET))

    def test_is_key_present_key_absent(self):
        self.attributes_mock.get.return_value = None
        self.assertFalse(is_key_present(self.span_data_mock, "HTTP_TARGET"))

    def _mock_attributes(self, attributes: dict) -> None:
        self.attributes_mock.get.side_effect = attributes.get

    def test_get_key_and_attribute_with_fallback(self):
        self._mock_attributes({"new.key": "new"})
        self.assertEqual(get_key_with_fallback(self.span_data_mock, "old.key", "new.key"), "new.key")
        self.assertEqual(get_attribute_with_fallback(self.span_data_mock, "old.key", "new.key"), "new")

        # First present key wins, even when a later key also has a value
        self._mock_attributes({"old.key": "old", "new.key": "new"})
        self.assertEqual(get_key_with_fallback(self.span_data_mock, "old.key", "new.key"), "old.key")
        self.assertEqual(get_attribute_with_fallback(self.span_data_mock, "old.key", "new.key"), "old")

        # Falsy but present values still count as present
        self._mock_attributes({"old.key": 0, "new.key": 500})
        self.assertEqual(get_attribute_with_fallback(self.span_data_mock, "old.key", "new.key"), 0)

        self._mock_attributes({})
        self.assertIsNone(get_key_with_fallback(self.span_data_mock, "old.key", "new.key"))
        self.assertIsNone(get_attribute_with_fallback(self.span_data_mock, "old.key", "new.key"))

    def test_is_db_span(self):
        self._mock_attributes({})
        self.assertFalse(is_db_span(self.span_data_mock))
        for key in [
            SpanAttributes.DB_SYSTEM,
            SpanAttributes.DB_OPERATION,
            SpanAttributes.DB_STATEMENT,
            DB_SYSTEM_NAME,
            DB_OPERATION_NAME,
            DB_QUERY_TEXT,
        ]:
            self._mock_attributes({key: "value"})
            self.assertTrue(is_db_span(self.span_data_mock), key)

    def test_is_aws_span_true(self):
        def attributes_get_side_effect(key):
            if key == SpanAttributes.RPC_SYSTEM:
                return "aws-api"
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        self.assertTrue(is_aws_sdk_span(self.span_data_mock))

    def test_is_aws_span_false(self):
        self.attributes_mock.get.return_value = None
        self.assertFalse(is_aws_sdk_span(self.span_data_mock))

    def test_should_use_internal_operation_false(self):
        self.span_data_mock.kind = SpanKind.SERVER
        self.assertFalse(should_use_internal_operation(self.span_data_mock))

        parent_span_context: SpanContext = MagicMock()
        parent_span_context.is_remote = False
        parent_span_context.is_valid = True

        self.span_data_mock.kind = SpanKind.CONSUMER
        self.span_data_mock.parent = parent_span_context

        self.assertFalse(should_use_internal_operation(self.span_data_mock))

    def test_extract_api_path_value_empty_target(self):
        invalid_target = ""
        path_value = extract_api_path_value(invalid_target)
        self.assertEqual(path_value, _DEFAULT_PATH_VALUE)

    def test_extract_api_path_value_null_target(self):
        invalid_target = None
        path_value = extract_api_path_value(invalid_target)
        self.assertEqual(path_value, _DEFAULT_PATH_VALUE)

    def test_extract_api_path_value_no_slash(self):
        invalid_target = "users"
        path_value = extract_api_path_value(invalid_target)
        self.assertEqual(path_value, _DEFAULT_PATH_VALUE)

    def test_extract_api_path_value_only_slash(self):
        invalid_target = "/"
        path_value = extract_api_path_value(invalid_target)
        self.assertEqual(path_value, _DEFAULT_PATH_VALUE)

    def test_extract_api_path_value_only_slash_at_end(self):
        invalid_target = "users/"
        path_value = extract_api_path_value(invalid_target)
        self.assertEqual(path_value, _DEFAULT_PATH_VALUE)

    def test_extract_api_path_valid_path(self):
        valid_target = "/users/1/pet?query#fragment"
        path_value = extract_api_path_value(valid_target)
        self.assertEqual(path_value, "/users")

    def test_should_generate_service_metric_attributes(self):
        parent_span_context: SpanContext = MagicMock()
        parent_span_context.is_remote = False
        parent_span_context.is_valid = True
        self.span_data_mock.parent = parent_span_context

        self.span_data_mock.kind = SpanKind.SERVER
        self.assertTrue(should_generate_service_metric_attributes(self.span_data_mock))

        self.span_data_mock.kind = SpanKind.CONSUMER
        self.assertFalse(should_generate_service_metric_attributes(self.span_data_mock))

        self.span_data_mock.kind = SpanKind.INTERNAL
        self.assertFalse(should_generate_service_metric_attributes(self.span_data_mock))

        self.span_data_mock.kind = SpanKind.PRODUCER
        self.assertFalse(should_generate_service_metric_attributes(self.span_data_mock))

        self.span_data_mock.kind = SpanKind.CLIENT
        self.assertFalse(should_generate_service_metric_attributes(self.span_data_mock))

        # It's a local root, so should return true
        parent_span_context.is_remote = True
        self.span_data_mock.kind = SpanKind.PRODUCER
        self.span_data_mock.parent_span_context = parent_span_context
        self.assertTrue(should_generate_service_metric_attributes(self.span_data_mock))

    def test_should_generate_dependency_metric_attributes(self):
        self.span_data_mock.kind = SpanKind.SERVER
        self.assertFalse(should_generate_dependency_metric_attributes(self.span_data_mock))

        self.span_data_mock.kind = SpanKind.INTERNAL
        self.assertFalse(should_generate_dependency_metric_attributes(self.span_data_mock))

        self.span_data_mock.kind = SpanKind.CONSUMER
        self.assertTrue(should_generate_dependency_metric_attributes(self.span_data_mock))

        self.span_data_mock.kind = SpanKind.PRODUCER
        self.assertTrue(should_generate_dependency_metric_attributes(self.span_data_mock))

        self.span_data_mock.kind = SpanKind.CLIENT
        self.assertTrue(should_generate_dependency_metric_attributes(self.span_data_mock))

        parent_span_context_mock = MagicMock()
        parent_span_context_mock.is_valid = True
        parent_span_context_mock.is_remote = False
        self.span_data_mock.kind = SpanKind.CONSUMER
        self.span_data_mock.parent = parent_span_context_mock

        def attributes_get_side_effect(key):
            if key == SpanAttributes.MESSAGING_OPERATION:
                return MessagingOperationValues.PROCESS
            if key == AWS_CONSUMER_PARENT_SPAN_KIND:
                return SpanKind.CONSUMER
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect

        self.assertFalse(should_generate_dependency_metric_attributes(self.span_data_mock))

        parent_span_context_mock.is_valid = False
        self.assertTrue(should_generate_dependency_metric_attributes(self.span_data_mock))

    def test_is_local_root(self):
        # Parent Context is empty
        self.assertTrue(is_local_root(self.span_data_mock))

        parent_span_context = MagicMock()
        self.span_data_mock.parent = parent_span_context

        parent_span_context.is_remote = False
        parent_span_context.is_valid = True
        self.assertFalse(is_local_root(self.span_data_mock))

        parent_span_context.is_remote = True
        parent_span_context.is_valid = True
        self.assertTrue(is_local_root(self.span_data_mock))

        parent_span_context.is_remote = False
        parent_span_context.is_valid = False
        self.assertTrue(is_local_root(self.span_data_mock))

        parent_span_context.is_remote = True
        parent_span_context.is_valid = False
        self.assertTrue(is_local_root(self.span_data_mock))

    def test_is_consumer_process_span_false(self):
        self.assertFalse(is_consumer_process_span(self.span_data_mock))

    def test_is_consumer_process_span_true(self):
        def attributes_get_side_effect(key):
            if key == SpanAttributes.MESSAGING_OPERATION:
                return MessagingOperationValues.PROCESS
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect
        self.span_data_mock.kind = SpanKind.CONSUMER

        self.assertTrue(is_consumer_process_span(self.span_data_mock))

    def test_is_consumer_process_span_true_with_stable_operation_type(self):
        self._mock_attributes({MESSAGING_OPERATION_TYPE: MessagingOperationValues.PROCESS})
        self.span_data_mock.kind = SpanKind.CONSUMER
        self.assertTrue(is_consumer_process_span(self.span_data_mock))

    def test_is_consumer_process_span_prefers_legacy_operation(self):
        self._mock_attributes(
            {
                SpanAttributes.MESSAGING_OPERATION: MessagingOperationValues.RECEIVE,
                MESSAGING_OPERATION_TYPE: MessagingOperationValues.PROCESS,
            }
        )
        self.span_data_mock.kind = SpanKind.CONSUMER
        self.assertFalse(is_consumer_process_span(self.span_data_mock))

    # check that boto3 SQS spans metrics are suppressed
    def test_no_metric_attributes_for_boto3sqs_producer_span(self):
        instrumentation_scope_mock: InstrumentationScope = MagicMock()
        instrumentation_scope_mock.name = "opentelemetry.instrumentation.boto3sqs"
        self.span_data_mock.instrumentation_scope = instrumentation_scope_mock
        self.span_data_mock.kind = SpanKind.PRODUCER
        self.span_data_mock.name = "testQueue send"
        self.assertFalse(should_generate_service_metric_attributes(self.span_data_mock))
        self.assertFalse(should_generate_dependency_metric_attributes(self.span_data_mock))

    def test_no_metric_attributes_for_boto3sqs_consumer_span(self):
        instrumentation_scope_mock: InstrumentationScope = MagicMock()
        instrumentation_scope_mock.name = "opentelemetry.instrumentation.boto3sqs"
        self.span_data_mock.instrumentation_scope = instrumentation_scope_mock
        self.span_data_mock.kind = SpanKind.CONSUMER
        self.span_data_mock.name = "testQueue receive"

        self.assertFalse(should_generate_service_metric_attributes(self.span_data_mock))
        self.assertFalse(should_generate_dependency_metric_attributes(self.span_data_mock))

    def test_no_metric_attributes_for_boto3sqs_process_span(self):
        instrumentation_scope_info_mock = MagicMock()
        instrumentation_scope_info_mock.name = "opentelemetry.instrumentation.boto3sqs"
        self.span_data_mock.instrumentation_scope = instrumentation_scope_info_mock
        self.span_data_mock.kind = SpanKind.CONSUMER
        self.span_data_mock.name = "testQueue process"

        def attributes_get_side_effect_process(key):
            if key == SpanAttributes.MESSAGING_OPERATION:
                return MessagingOperationValues.PROCESS
            return None

        self.attributes_mock.get.side_effect = attributes_get_side_effect_process
        self.span_data_mock.attributes = self.attributes_mock

        self.assertFalse(should_generate_service_metric_attributes(self.span_data_mock))
        self.assertFalse(should_generate_dependency_metric_attributes(self.span_data_mock))

    # check that consumer spans metrics are still generated for other instrumentation
    def test_metric_attributes_generated_for_instrumentation_other_than_boto3sqs(self):
        instrumentation_scope_info_mock = MagicMock()
        instrumentation_scope_info_mock.name = "my-instrumentation"
        self.span_data_mock.instrumentation_scope = instrumentation_scope_info_mock
        self.span_data_mock.kind = SpanKind.CONSUMER
        self.span_data_mock.name = "testQueue receive"

        self.assertTrue(should_generate_service_metric_attributes(self.span_data_mock))
        self.assertTrue(should_generate_dependency_metric_attributes(self.span_data_mock))

    def test_sql_dialect_keywords_order(self):
        keywords: List[str] = _get_dialect_keywords()
        prev_char_length: int = None
        for keyword in keywords:
            cur_char_length: int = len(keyword)
            # Confirm the keywords are sorted based on descending order of keywords character length
            if prev_char_length is not None:
                self.assertGreaterEqual(prev_char_length, cur_char_length)
            prev_char_length = cur_char_length

    # Confirm maximum length of keywords is not longer than MAX_KEYWORD_LENGTH
    def test_sql_dialect_keywords_max_length(self):
        keywords: List[str] = _get_dialect_keywords()
        for keyword in keywords:
            self.assertLessEqual(len(keyword), MAX_KEYWORD_LENGTH)


class TestOperationPaths(TestCase):
    """Tests for OTEL_AWS_HTTP_OPERATION_PATHS and apply_operation_path_span_name."""

    def setUp(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import reset_operation_paths

        reset_operation_paths()
        self.span_mock = MagicMock()
        self.span_mock.attributes = {}
        self.span_mock.name = "GET /api"
        self.span_mock._name = "GET /api"

    def tearDown(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import reset_operation_paths

        reset_operation_paths()

    # --- _segments_match tests ---

    def test_segments_match_exact(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import _segments_match

        self.assertTrue(_segments_match("/api/contests".split("/"), "/api/contests".split("/")))

    def test_segments_match_no_match(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import _segments_match

        self.assertFalse(_segments_match("/api/players".split("/"), "/api/contests".split("/")))

    def test_segments_match_extra_url_segments_allowed(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import _segments_match

        self.assertTrue(_segments_match("/api/contests/123/extra".split("/"), "/api/contests".split("/")))

    def test_segments_match_pattern_longer_than_url(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import _segments_match

        self.assertFalse(_segments_match("/api".split("/"), "/api/contests/{id}".split("/")))

    def test_segments_match_curly_brace_wildcard(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import _segments_match

        self.assertTrue(_segments_match("/api/contests/123".split("/"), "/api/contests/{id}".split("/")))

    def test_segments_match_colon_param_wildcard(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import _segments_match

        self.assertTrue(_segments_match("/api/users/42".split("/"), "/api/users/:userId".split("/")))

    def test_segments_match_star_wildcard(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import _segments_match

        self.assertTrue(
            _segments_match("/api/contests/123/leaderboard".split("/"), "/api/contests/*/leaderboard".split("/"))
        )

    def test_segments_match_wildcard_does_not_match_empty(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import _segments_match

        self.assertFalse(_segments_match("/api/contests/".split("/"), "/api/contests/{id}".split("/")))

    # --- apply_operation_path_span_name tests ---

    @patch.dict(
        os.environ,
        {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/contests/{id}/leaderboard, /api/contests/{id}, /api/contests"},
    )
    def test_apply_matches_url_path(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/api/contests/123/leaderboard", "http.request.method": "GET"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "GET /api/contests/{id}/leaderboard")

    @patch.dict(os.environ, {"OTEL_AWS_HTTP_OPERATION_PATHS": "/smart/v1/getAppraisers, /smart/v1"})
    def test_apply_is_idempotent(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/smart/v1/getAppraisers", "http.request.method": "POST"}
        once = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(once._name, "POST /smart/v1/getAppraisers")
        twice = apply_operation_path_span_name(once)
        self.assertEqual(twice._name, "POST /smart/v1/getAppraisers")

    @patch.dict(os.environ, {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/teams/{id}, /api/teams"})
    def test_apply_matches_http_target_with_query(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"http.target": "/api/teams/5?include=roster", "http.request.method": "GET"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "GET /api/teams/{id}")

    @patch.dict(
        os.environ,
        {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/contests/{id}/leaderboard, /api/contests/{id}, /api/contests, /api"},
    )
    def test_apply_longest_match_wins(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/api/contests/42", "http.request.method": "GET"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "GET /api/contests/{id}")

    @patch.dict(os.environ, {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/contests/{id}"})
    def test_apply_no_match_returns_original(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/unknown/path", "http.request.method": "GET"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "GET /api")  # unchanged

    def test_apply_empty_config_returns_original(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import apply_operation_path_span_name

        result = apply_operation_path_span_name(self.span_mock)
        self.assertIs(result, self.span_mock)

    @patch.dict(os.environ, {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/contests"})
    def test_apply_no_http_method(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/api/contests"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "/api/contests")

    @patch.dict(os.environ, {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/v1/{userId}, /api/{version}/user1"})
    def test_apply_same_length_first_config_wins(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/api/v1/user1", "http.request.method": "GET"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "GET /api/v1/{userId}")

    @patch.dict(os.environ, {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/contests"})
    def test_apply_trailing_slash_normalized(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/api/contests/", "http.request.method": "GET"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "GET /api/contests")

    @patch.dict(os.environ, {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/contests"})
    def test_apply_query_string_stripped(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/api/contests?page=1&size=10", "http.request.method": "GET"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "GET /api/contests")

    @patch.dict(os.environ, {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/users/:userId/stats"})
    def test_apply_colon_param_in_config(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/api/users/42/stats", "http.request.method": "GET"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "GET /api/users/:userId/stats")

    @patch.dict(os.environ, {"OTEL_AWS_HTTP_OPERATION_PATHS": "/api/*/users/*"})
    def test_apply_star_wildcard_in_config(self):
        from amazon.opentelemetry.distro._aws_span_processing_util import (
            apply_operation_path_span_name,
            reset_operation_paths,
        )

        reset_operation_paths()
        self.span_mock.attributes = {"url.path": "/api/v2/users/42", "http.request.method": "GET"}
        result = apply_operation_path_span_name(self.span_mock)
        self.assertEqual(result._name, "GET /api/*/users/*")
