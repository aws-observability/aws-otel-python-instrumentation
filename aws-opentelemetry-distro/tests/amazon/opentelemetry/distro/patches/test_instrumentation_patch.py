# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import asyncio
import os
import warnings
from contextlib import asynccontextmanager, closing
from importlib.metadata import PackageNotFoundError
from itertools import product
from typing import Any, Dict
from unittest import TestCase
from unittest.mock import MagicMock, Mock, patch

from aiobotocore.session import get_session as get_async_session
from aiobotocore.stub import AioStubber
from botocore.session import get_session
from botocore.stub import Stubber

from amazon.opentelemetry.distro._aws_attribute_keys import (
    AWS_AUTH_ACCESS_KEY,
    AWS_AUTH_CREDENTIAL_PROVIDER,
    AWS_AUTH_REGION,
    AWS_BEDROCK_AGENT_ID,
    AWS_BEDROCK_AGENTCORE_BROWSER_ARN,
    AWS_BEDROCK_AGENTCORE_CODE_INTERPRETER_ARN,
    AWS_BEDROCK_AGENTCORE_GATEWAY_ARN,
    AWS_BEDROCK_AGENTCORE_MEMORY_ARN,
    AWS_BEDROCK_AGENTCORE_RUNTIME_ARN,
    AWS_BEDROCK_AGENTCORE_RUNTIME_ENDPOINT_ARN,
    AWS_BEDROCK_AGENTCORE_WORKLOAD_IDENTITY_ARN,
    AWS_BEDROCK_DATA_SOURCE_ID,
    AWS_DYNAMODB_TABLE_ARN,
    AWS_GATEWAY_TARGET_ID,
    AWS_KINESIS_STREAM_ARN,
    AWS_LAMBDA_FUNCTION_NAME,
    AWS_REGION,
    AWS_SQS_QUEUE_NAME,
)
from amazon.opentelemetry.distro.patches._botocore_patches import _apply_botocore_bedrock_patch
from amazon.opentelemetry.distro.patches._instrumentation_patch import apply_instrumentation_patches
from amazon.opentelemetry.distro.semconv._incubating.attributes.gen_ai_attributes import (
    GEN_AI_BROWSER_ID,
    GEN_AI_CODE_INTERPRETER_ID,
    GEN_AI_GATEWAY_ID,
    GEN_AI_MEMORY_ID,
    GEN_AI_RUNTIME_ID,
)
from opentelemetry import baggage, context
from opentelemetry.baggage.propagation import W3CBaggagePropagator
from opentelemetry.instrumentation.botocore import AiobotocoreInstrumentor, BotocoreInstrumentor
from opentelemetry.instrumentation.botocore.extensions import (
    _AIOBOTOCORE_EXTENSIONS,
    _BOTOCORE_EXTENSIONS,
    bedrock_utils,
)
from opentelemetry.instrumentation.environment_variables import OTEL_PYTHON_DISABLED_INSTRUMENTATIONS
from opentelemetry.instrumentation.utils import suppress_instrumentation
from opentelemetry.propagate import get_global_textmap
from opentelemetry.propagators.aws.aws_xray_propagator import AwsXRayPropagator
from opentelemetry.propagators.composite import CompositePropagator
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.semconv._incubating.attributes.aws_attributes import (
    AWS_BEDROCK_GUARDRAIL_ID,
    AWS_BEDROCK_KNOWLEDGE_BASE_ID,
    AWS_KINESIS_STREAM_NAME,
    AWS_LAMBDA_RESOURCE_MAPPING_ID,
    AWS_S3_BUCKET,
    AWS_SECRETSMANAGER_SECRET_ARN,
    AWS_SNS_TOPIC_ARN,
    AWS_SQS_QUEUE_URL,
    AWS_STEP_FUNCTIONS_ACTIVITY_ARN,
    AWS_STEP_FUNCTIONS_STATE_MACHINE_ARN,
)
from opentelemetry.trace import SpanKind
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from opentelemetry.trace.span import Span

_STREAM_ARN: str = "arn:aws:kinesis:us-west-2:000000000000:stream/streamName"
_STREAM_NAME: str = "streamName"
_BUCKET_NAME: str = "bucketName"
_QUEUE_NAME: str = "queueName"
_QUEUE_URL: str = "queueUrl"
_BEDROCK_AGENT_ID: str = "agentId"
_BEDROCK_DATASOURCE_ID: str = "DataSourceId"
_BEDROCK_GUARDRAIL_ID: str = "GuardrailId"
_BEDROCK_KNOWLEDGEBASE_ID: str = "KnowledgeBaseId"
_GEN_AI_SYSTEM: str = "aws.bedrock"
_GEN_AI_REQUEST_MODEL: str = "genAiReuqestModelId"
_SECRET_ARN: str = "arn:aws:secretsmanager:us-west-2:000000000000:secret:testSecret-ABCDEF"
_TOPIC_ARN: str = "topicArn"
_STATE_MACHINE_ARN: str = "arn:aws:states:us-west-2:000000000000:stateMachine:testStateMachine"
_ACTIVITY_ARN: str = "arn:aws:states:us-east-1:007003123456789012:activity:testActivity"
_LAMBDA_FUNCTION_NAME: str = "lambdaFunctionName"
_LAMBDA_SOURCE_MAPPING_ID: str = "lambdaEventSourceMappingID"
_TABLE_ARN: str = "arn:aws:dynamodb:us-west-2:123456789012:table/testTable"
_AGENTCORE_RUNTIME_ARN: str = "arn:aws:bedrock-agentcore:us-east-1:123456789012:runtime/test-runtime-123"
_AGENTCORE_RUNTIME_ENDPOINT_ARN: str = "arn:aws:bedrock-agentcore:us-east-1:123456789012:runtime-endpoint/test-endpoint"
_AGENTCORE_RUNTIME_ID: str = "test-runtime-123"
_AGENTCORE_BROWSER_ARN: str = "arn:aws:bedrock-agentcore:us-east-1:123456789012:browser/testBrowser-1234567890"
_AGENTCORE_BROWSER_ID: str = "testBrowser-1234567890"
_AGENTCORE_CODE_INTERPRETER_ARN: str = (
    "arn:aws:bedrock-agentcore:us-east-1:123456789012:code-interpreter/testCodeInt-1234567890"
)
_AGENTCORE_CODE_INTERPRETER_ID: str = "testCodeInt-1234567890"
_AGENTCORE_GATEWAY_ARN: str = "arn:aws:bedrock-agentcore:us-east-1:123456789012:gateway/agentGateway-123456789"
_AGENTCORE_GATEWAY_ID: str = "agentGateway-123456789"
_AGENTCORE_TARGET_ID: str = "target-123456789"
_AGENTCORE_MEMORY_ARN: str = "arn:aws:bedrock-agentcore:us-east-1:123456789012:memory/agentMemory-123456789"
_AGENTCORE_MEMORY_ID: str = "agentMemory-123456789"
_AGENTCORE_CREDENTIAL_PROVIDER_ARN: str = (
    "arn:aws:acps:us-east-1:123456789012:token-vault/test-vault/apikeycredentialprovider/test-provider"
)
_AGENTCORE_CREDENTIAL_PROVIDER_NAME: str = "test-oauth2-provider-123"
_AGENTCORE_WORKLOAD_IDENTITY_ARN: str = "arn:aws:bedrock-agentcore:us-east-1:123456789012:workload-identity/test-wi"

# Patch names
IMPORTLIB_METADATA_VERSION_PATCH: str = "amazon.opentelemetry.distro._utils.version"


class TestInstrumentationPatch(TestCase):
    """
    This test class has exactly one test, test_instrumentation_patch. This is an anti-pattern, but the scenario is
    fairly unusual and we feel justifies the code smell. Essentially the _instrumentation_patch module monkey-patches
    upstream components, so once it's run, it's challenging to "undo" between tests. To work around this, we have a
    monolith test framework that tests two major categories of test scenarios:
    1. Patch behaviour
    2. Patch mechanism

    Patch behaviour tests validate upstream behaviour without patches, apply patches, and validate patched behaviour.
    Patch mechanism tests validate the logic that is used to actually apply patches, and can be run regardless of the
    pre- or post-patch behaviour.
    """

    method_patches: Dict[str, patch] = {}
    mock_metric_exporter_init: patch

    def test_instrumentation_patch(self):
        # Set up method patches used by all tests
        self.method_patches[IMPORTLIB_METADATA_VERSION_PATCH] = patch(IMPORTLIB_METADATA_VERSION_PATCH).start()

        # Run tests that validate patch behaviour before and after patching
        self._run_patch_behaviour_tests()
        # Run tests not specifically related to patch behaviour
        self._run_patch_mechanism_tests()

        # Clean up method patches
        for method_patch in self.method_patches.values():
            method_patch.stop()

    def _run_patch_behaviour_tests(self):
        # Test setup
        self.method_patches[IMPORTLIB_METADATA_VERSION_PATCH].return_value = "1.0.0"

        # Validate unpatched upstream behaviour - important to detect upstream changes that may break instrumentation
        self._test_unpatched_botocore_instrumentation()
        self._test_unpatched_botocore_propagator()
        self._test_unpatched_starlette_instrumentation()
        for use_async in (False, True):
            asyncio.run(
                self._test_apply_botocore_prepare_request_patch_merges_xray_trace_header(
                    use_async, both_enabled=False, check_unpatched_upstream=True
                )
            )

        # Apply patches
        apply_instrumentation_patches()

        # Validate patched upstream behaviour - important to detect downstream changes that may break instrumentation
        self._test_patched_botocore_instrumentation()
        self._test_patched_botocore_propagator()
        for use_async, both_enabled in product((False, True), repeat=2):
            asyncio.run(
                self._test_apply_botocore_prepare_request_patch_merges_xray_trace_header(use_async, both_enabled)
            )
        self._test_patched_starlette_instrumentation()

        # Apply patches
        apply_instrumentation_patches()

        # Apply patches again.
        apply_instrumentation_patches()

        # Test teardown
        self._reset_mocks()

    def _run_patch_mechanism_tests(self):
        """
        Each test should be invoked, resetting mocks in between each test. E.g.:
            self.test_x()
            self.reset_mocks()
            self.test_y()
            self.reset_mocks()
            etc.
        """
        self._test_botocore_installed_flag()
        self._reset_mocks()
        self._test_starlette_installed_flag()
        self._reset_mocks()

    def _test_unpatched_botocore_instrumentation(self):
        # Kinesis
        self.assertFalse("kinesis" in _BOTOCORE_EXTENSIONS, "Upstream has added a Kinesis extension")

        # S3
        self.assertFalse("s3" in _BOTOCORE_EXTENSIONS, "Upstream has added a S3 extension")

        # SQS
        self.assertTrue("sqs" in _BOTOCORE_EXTENSIONS, "Upstream has removed the SQS extension")

        # Bedrock
        self.assertFalse("bedrock" in _BOTOCORE_EXTENSIONS, "Upstream has added a Bedrock extension")

        # Bedrock Agent
        self.assertFalse("bedrock-agent" in _BOTOCORE_EXTENSIONS, "Upstream has added a Bedrock Agent extension")

        # Bedrock Agent Runtime
        self.assertFalse(
            "bedrock-agent-runtime" in _BOTOCORE_EXTENSIONS, "Upstream has added a Bedrock Agent Runtime extension"
        )

        # Bedrock AgentCore
        self.assertFalse(
            "bedrock-agentcore" in _BOTOCORE_EXTENSIONS, "Upstream has added a Bedrock AgentCore extension"
        )

        # Bedrock AgentCore Control
        self.assertFalse(
            "bedrock-agentcore-control" in _BOTOCORE_EXTENSIONS,
            "Upstream has added a Bedrock AgentCore Control extension",
        )

        # BedrockRuntime
        self.assertTrue("bedrock-runtime" in _BOTOCORE_EXTENSIONS, "Upstream has added a bedrock-runtime extension")

        # SecretsManager
        self.assertTrue("secretsmanager" in _BOTOCORE_EXTENSIONS, "Upstream has removed the SecretsManager extension")

        # SNS
        self.assertTrue("sns" in _BOTOCORE_EXTENSIONS, "Upstream has removed the SNS extension")

        # StepFunctions
        self.assertTrue("stepfunctions" in _BOTOCORE_EXTENSIONS, "Upstream has removed the StepFunctions extension")

        # Lambda
        self.assertTrue("lambda" in _BOTOCORE_EXTENSIONS, "Upstream has removed the Lambda extension")

        # DynamoDB
        self.assertTrue("dynamodb" in _BOTOCORE_EXTENSIONS, "Upstream has removed a DynamoDB extension")

    # pylint: disable=too-many-statements, too-many-locals
    def _test_patched_botocore_instrumentation(self):
        # Kinesis
        self.assertTrue("kinesis" in _BOTOCORE_EXTENSIONS)
        kinesis_attributes: Dict[str, str] = _do_extract_kinesis_attributes()
        self.assertTrue(AWS_KINESIS_STREAM_NAME in kinesis_attributes)
        self.assertEqual(kinesis_attributes[AWS_KINESIS_STREAM_NAME], _STREAM_NAME)
        self.assertTrue(AWS_KINESIS_STREAM_ARN in kinesis_attributes)
        self.assertEqual(kinesis_attributes[AWS_KINESIS_STREAM_ARN], _STREAM_ARN)

        # S3
        self.assertTrue("s3" in _BOTOCORE_EXTENSIONS)
        s3_attributes: Dict[str, str] = _do_extract_s3_attributes()
        self.assertTrue(AWS_S3_BUCKET in s3_attributes)
        self.assertEqual(s3_attributes[AWS_S3_BUCKET], _BUCKET_NAME)

        # SQS
        self.assertTrue("sqs" in _BOTOCORE_EXTENSIONS)
        sqs_attributes: Dict[str, str] = _do_extract_sqs_attributes()
        self.assertTrue(AWS_SQS_QUEUE_URL in sqs_attributes)
        self.assertEqual(sqs_attributes[AWS_SQS_QUEUE_URL], _QUEUE_URL)
        self.assertTrue(AWS_SQS_QUEUE_NAME in sqs_attributes)
        self.assertEqual(sqs_attributes[AWS_SQS_QUEUE_NAME], _QUEUE_NAME)

        # Bedrock
        self._test_patched_bedrock_instrumentation()
        for use_async in (False, True):
            with self.subTest(async_sdk=use_async):
                asyncio.run(self._test_apply_botocore_bedrock_patch_disables_spans_when_env_is_set(use_async))

        # Bedrock Agent Operation
        self._test_patched_bedrock_agent_instrumentation()

        # Bedrock Runtime
        # TODO: remove these tests once we bump botocore instrumentation version to 0.56b0
        self._test_patched_converse_stream_wrapper()
        self._test_patched_extract_tool_calls()
        # TODO: remove these tests once we bump botocore instrumentation version to 0.60b0
        self._test_patched_process_anthropic_claude_chunk({"location": "Seattle"}, {"location": "Seattle"})
        self._test_patched_process_anthropic_claude_chunk(None, None)
        self._test_patched_process_anthropic_claude_chunk({}, {})
        self._test_patched_from_converse_with_malformed_response()

        # Bedrock Agent Runtime
        self.assertTrue("bedrock-agent-runtime" in _BOTOCORE_EXTENSIONS)
        bedrock_agent_runtime_attributes: Dict[str, str] = _do_extract_attributes_bedrock("bedrock-agent-runtime")
        self.assertEqual(len(bedrock_agent_runtime_attributes), 2)
        self.assertEqual(bedrock_agent_runtime_attributes[AWS_BEDROCK_AGENT_ID], _BEDROCK_AGENT_ID)
        self.assertEqual(bedrock_agent_runtime_attributes[AWS_BEDROCK_KNOWLEDGE_BASE_ID], _BEDROCK_KNOWLEDGEBASE_ID)
        bedrock_agent_runtime_sucess_attributes: Dict[str, str] = _do_on_success_bedrock("bedrock-agent-runtime")
        self.assertEqual(len(bedrock_agent_runtime_sucess_attributes), 0)

        # Bedrock AgentCore
        self.assertTrue("bedrock-agentcore" in _BOTOCORE_EXTENSIONS)
        self.assertTrue("bedrock-agentcore-control" in _BOTOCORE_EXTENSIONS)

        _do_extract_bedrock_agentcore_attributes, _do_on_success_bedrock_agentcore = _do_bedrock_agentcore_tests()
        bedrock_agentcore_attributes: Dict[str, str] = _do_extract_bedrock_agentcore_attributes()
        bedrock_agentcore_success_attributes: Dict[str, str] = _do_on_success_bedrock_agentcore()

        expected_attrs = {
            AWS_BEDROCK_AGENTCORE_RUNTIME_ARN: _AGENTCORE_RUNTIME_ARN,
            AWS_BEDROCK_AGENTCORE_RUNTIME_ENDPOINT_ARN: _AGENTCORE_RUNTIME_ENDPOINT_ARN,
            GEN_AI_RUNTIME_ID: _AGENTCORE_RUNTIME_ID,
            AWS_BEDROCK_AGENTCORE_BROWSER_ARN: _AGENTCORE_BROWSER_ARN,
            GEN_AI_BROWSER_ID: _AGENTCORE_BROWSER_ID,
            AWS_BEDROCK_AGENTCORE_CODE_INTERPRETER_ARN: _AGENTCORE_CODE_INTERPRETER_ARN,
            GEN_AI_CODE_INTERPRETER_ID: _AGENTCORE_CODE_INTERPRETER_ID,
            AWS_BEDROCK_AGENTCORE_GATEWAY_ARN: _AGENTCORE_GATEWAY_ARN,
            GEN_AI_GATEWAY_ID: _AGENTCORE_GATEWAY_ID,
            AWS_GATEWAY_TARGET_ID: _AGENTCORE_TARGET_ID,
            GEN_AI_MEMORY_ID: _AGENTCORE_MEMORY_ID,
            AWS_BEDROCK_AGENTCORE_MEMORY_ARN: _AGENTCORE_MEMORY_ARN,
            AWS_AUTH_CREDENTIAL_PROVIDER: _AGENTCORE_CREDENTIAL_PROVIDER_ARN,
            AWS_BEDROCK_AGENTCORE_WORKLOAD_IDENTITY_ARN: _AGENTCORE_WORKLOAD_IDENTITY_ARN,
        }

        for attr_key, expected_value in expected_attrs.items():
            self.assertEqual(bedrock_agentcore_attributes[attr_key], expected_value)
            self.assertEqual(bedrock_agentcore_success_attributes[attr_key], expected_value)

        # Test resourceCredentialProviderName
        name_attrs = _do_extract_attributes(
            "bedrock-agentcore",
            {"resourceCredentialProviderName": _AGENTCORE_CREDENTIAL_PROVIDER_NAME},
        )
        name_success_attrs = _do_on_success(
            "bedrock-agentcore",
            {"resourceCredentialProviderName": _AGENTCORE_CREDENTIAL_PROVIDER_NAME},
        )
        self.assertEqual(name_attrs[AWS_AUTH_CREDENTIAL_PROVIDER], _AGENTCORE_CREDENTIAL_PROVIDER_NAME)
        self.assertEqual(name_success_attrs[AWS_AUTH_CREDENTIAL_PROVIDER], _AGENTCORE_CREDENTIAL_PROVIDER_NAME)

        # BedrockRuntime
        self.assertTrue("bedrock-runtime" in _BOTOCORE_EXTENSIONS)

        # SecretsManager
        self.assertTrue("secretsmanager" in _BOTOCORE_EXTENSIONS)
        secretsmanager_attributes: Dict[str, str] = _do_extract_secretsmanager_attributes()
        self.assertTrue(AWS_SECRETSMANAGER_SECRET_ARN in secretsmanager_attributes)
        self.assertEqual(secretsmanager_attributes[AWS_SECRETSMANAGER_SECRET_ARN], _SECRET_ARN)
        secretsmanager_success_attributes: Dict[str, str] = _do_on_success_secretsmanager()
        self.assertTrue(AWS_SECRETSMANAGER_SECRET_ARN in secretsmanager_success_attributes)
        self.assertEqual(secretsmanager_success_attributes[AWS_SECRETSMANAGER_SECRET_ARN], _SECRET_ARN)

        # SNS
        self.assertTrue("sns" in _BOTOCORE_EXTENSIONS)
        sns_attributes: Dict[str, str] = _do_extract_sns_attributes()
        self.assertTrue(AWS_SNS_TOPIC_ARN in sns_attributes)
        self.assertEqual(sns_attributes[AWS_SNS_TOPIC_ARN], _TOPIC_ARN)

        # StepFunctions
        self.assertTrue("stepfunctions" in _BOTOCORE_EXTENSIONS)
        stepfunctions_attributes: Dict[str, str] = _do_extract_stepfunctions_attributes()
        self.assertTrue(AWS_STEP_FUNCTIONS_STATE_MACHINE_ARN in stepfunctions_attributes)
        self.assertEqual(stepfunctions_attributes[AWS_STEP_FUNCTIONS_STATE_MACHINE_ARN], _STATE_MACHINE_ARN)
        self.assertTrue(AWS_STEP_FUNCTIONS_ACTIVITY_ARN in stepfunctions_attributes)
        self.assertEqual(stepfunctions_attributes[AWS_STEP_FUNCTIONS_ACTIVITY_ARN], _ACTIVITY_ARN)

        # Lambda
        self.assertTrue("lambda" in _BOTOCORE_EXTENSIONS)
        lambda_attributes: Dict[str, str] = _do_extract_lambda_attributes()
        self.assertTrue(AWS_LAMBDA_FUNCTION_NAME in lambda_attributes)
        self.assertEqual(lambda_attributes[AWS_LAMBDA_FUNCTION_NAME], _LAMBDA_FUNCTION_NAME)
        self.assertTrue(AWS_LAMBDA_RESOURCE_MAPPING_ID in lambda_attributes)
        self.assertEqual(lambda_attributes[AWS_LAMBDA_RESOURCE_MAPPING_ID], _LAMBDA_SOURCE_MAPPING_ID)

        # DynamoDB
        self.assertTrue("dynamodb" in _BOTOCORE_EXTENSIONS)
        dynamodb_success_attributes: Dict[str, str] = _do_on_success_dynamodb()
        self.assertTrue(AWS_DYNAMODB_TABLE_ARN in dynamodb_success_attributes)
        self.assertEqual(dynamodb_success_attributes[AWS_DYNAMODB_TABLE_ARN], _TABLE_ARN)

        # Access key
        self._test_patched_api_call_with_credentials()
        self._test_patched_api_call_with_no_credentials()
        self._test_patched_api_call_with_no_access_key()

    def _test_patched_api_call_with_credentials(self):
        # Create mocks
        mock_tracer = MagicMock()
        original_func: MagicMock = MagicMock(return_value={"ResponseMetadata": {"RequestId": "12345"}})
        instance: MagicMock = MagicMock()
        span: MagicMock = MagicMock()
        args = ("operation_name",)
        kwargs = {}
        initial_attributes = {}
        mock_extension = _get_mock_extension()
        mock_call_context = _get_mock_call_context()

        def mock_start_span(*args, **kwargs):
            attributes = kwargs.get("attributes", {})
            initial_attributes.update(attributes)
            cm = MagicMock()
            cm.__enter__ = MagicMock(return_value=span)
            cm.__exit__ = MagicMock(return_value=None)
            return cm

        mock_tracer.start_as_current_span.side_effect = mock_start_span

        # Mock credentials
        mock_credentials = MagicMock()
        mock_credentials.access_key = "test-access-key"
        instance._get_credentials.return_value = mock_credentials
        instance.meta.region_name = "us-west-2"

        with patch(
            "opentelemetry.instrumentation.botocore._determine_call_context", return_value=mock_call_context
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_extension",
            return_value=mock_extension,
        ), patch(
            "opentelemetry.instrumentation.botocore.is_instrumentation_enabled", return_value=True
        ), patch(
            "amazon.opentelemetry.distro.patches._botocore_patches.get_server_attributes", return_value={}
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_tracer",
            return_value=mock_tracer,
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_logger",
            return_value=MagicMock(),
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_metrics",
            return_value={},
        ):
            instrumentor = BotocoreInstrumentor()
            instrumentor.instrument()
            instrumentor._patched_api_call(original_func, instance, args, kwargs)

            self.assertIn(AWS_AUTH_ACCESS_KEY, initial_attributes)
            self.assertEqual(initial_attributes[AWS_AUTH_ACCESS_KEY], "test-access-key")
            self.assertIn(AWS_AUTH_REGION, initial_attributes)
            self.assertEqual(initial_attributes[AWS_AUTH_REGION], "us-west-2")
            instrumentor.uninstrument()

    # TODO: Remove this test with the patch once ADOT upgrades opentelemetry-instrumentation-botocore
    # to a release that includes https://github.com/open-telemetry/opentelemetry-python-contrib/pull/5554
    @patch.dict(os.environ, {"AWS_LAMBDA_FUNCTION_NAME": "test-function"})
    async def _test_apply_botocore_prepare_request_patch_merges_xray_trace_header(
        self, use_async, both_enabled, *, check_unpatched_upstream=False
    ):
        test_cases = [
            "Root=1-11111111-111111111111111111111111;Parent=2222222222222222;Sampled=0;Lineage=2:abc:1",
            "Root=1-11111111-111111111111111111111111;Parent=2222222222222222;Sampled=0",
            "Extra=keep;Root=1-11111111-111111111111111111111111;Parent=2222222222222222;Sampled=0;Lineage=2:abc:1",
        ]
        lambda_trace_id, trace_id_without_lineage, trace_id_with_extra_field = test_cases
        sdk_config = {"async_sdk": use_async, "both_enabled": both_enabled}
        request_trace_id = "Root=1-33333333-333333333333333333333333;Lineage=5:def:2"

        stale_headers = {
            "traceparent": "00-11111111111111111111111111111111-2222222222222222-00",
            "baggage": "stale=value",
        }

        class _RequestCaptured(Exception):
            """Stop the SDK call once the send spy has recorded the prepared request."""

        async def setup_botocore_client(*, use_async, both_enabled):
            self.use_async = use_async
            self.sqs = None
            self.botocore_instrumentor = BotocoreInstrumentor() if not use_async or both_enabled else None
            self.aiobotocore_instrumentor = AiobotocoreInstrumentor() if use_async or both_enabled else None
            self.provider = TracerProvider(sampler=ALWAYS_ON)
            self.exporter = InMemorySpanExporter()
            self.provider.add_span_processor(SimpleSpanProcessor(self.exporter))
            self.tracer = self.provider.get_tracer(__name__)
            if self.botocore_instrumentor is not None:
                propagator = CompositePropagator(
                    [TraceContextTextMapPropagator(), AwsXRayPropagator(), W3CBaggagePropagator()]
                )
                self.botocore_instrumentor.instrument(tracer_provider=self.provider, propagator=propagator)
            if self.aiobotocore_instrumentor is not None:
                self.aiobotocore_instrumentor.instrument(tracer_provider=self.provider)

            session = get_async_session() if use_async else get_session()
            session.set_credentials("test-access-key", "test-secret-key")
            self.send_spy = Mock(side_effect=_RequestCaptured)
            self.request_headers = {}

            def on_request_created(request, **kwargs):
                self.raw_request = request
                for name, value in self.request_headers.items():
                    del request.headers[name]
                    if value is not None:
                        request.headers[name] = value

            session.register("request-created.sqs.ListQueues", on_request_created)
            session.register("before-send.sqs.ListQueues", self.send_spy)
            client = session.create_client("sqs", region_name="us-east-1", endpoint_url="https://sqs.invalid")
            if use_async:
                self.async_client_context = client
                self.sqs = await client.__aenter__()
            else:
                self.sqs = client

        async def teardown_botocore_client(*, use_async):
            try:
                if self.sqs is not None:
                    if use_async:
                        await self.async_client_context.__aexit__(None, None, None)
                    else:
                        self.sqs.close()
            finally:
                if self.aiobotocore_instrumentor is not None:
                    self.aiobotocore_instrumentor.uninstrument()
                if self.botocore_instrumentor is not None:
                    self.botocore_instrumentor.uninstrument()
                self.provider.shutdown()

        async def _capture_headers(request_headers=None, *, with_baggage=False):
            self.request_headers = request_headers or {}
            self.raw_request = None
            self.send_spy.reset_mock()
            token = context.attach(baggage.set_baggage("key", "value") if with_baggage else baggage.clear())
            try:
                with self.assertRaises(_RequestCaptured):
                    if self.use_async:
                        await self.sqs.list_queues()
                    else:
                        self.sqs.list_queues()
            finally:
                context.detach(token)

            self.send_spy.assert_called_once()
            prepared = self.send_spy.call_args.kwargs["request"].headers
            headers = {}
            for name in ("X-Amzn-Trace-Id", "traceparent", "baggage"):
                if name in prepared:
                    headers[name] = prepared[name].decode("ascii")
                # Botocore appends a bytes copy of each text value before flattening duplicate headers.
                values = [value for value in self.raw_request.headers.get_all(name, []) if isinstance(value, str)]
                self.assertEqual(values, [headers[name]] if name in headers else [], name)
            return headers

        async def _assert_sdk_span_headers(
            x_amzn_trace_id, *, request_headers=None, in_lambda=True, expected_source=None, with_baggage=False
        ):
            self.exporter.clear()
            with patch.dict(os.environ, {"_X_AMZN_TRACE_ID": x_amzn_trace_id}):
                if not in_lambda:
                    del os.environ["AWS_LAMBDA_FUNCTION_NAME"]
                with self.tracer.start_as_current_span("handler") as handler:
                    headers = await _capture_headers(request_headers, with_baggage=with_baggage)

            (sdk_span,) = (span for span in self.exporter.get_finished_spans() if span.kind == SpanKind.CLIENT)
            self.assertEqual(sdk_span.parent, handler.get_span_context())
            self.assertEqual(sdk_span.context.trace_id, handler.get_span_context().trace_id)
            expected_trace_id = f"{handler.get_span_context().trace_id:032x}"
            expected_span_id = f"{sdk_span.context.span_id:016x}"
            expected_root = f"1-{expected_trace_id[:8]}-{expected_trace_id[8:]}"
            fields = headers["X-Amzn-Trace-Id"].split(";")
            self.assertEqual(fields[:3], [f"Root={expected_root}", f"Parent={expected_span_id}", "Sampled=1"])
            source = x_amzn_trace_id if expected_source is None else expected_source
            self.assertEqual(
                fields[3:],
                [
                    field
                    for field in source.split(";")
                    if field and not field.startswith(("Root=", "Parent=", "Sampled="))
                ],
                (x_amzn_trace_id, request_headers),
            )

            if self.botocore_instrumentor is not None:
                expected_traceparent = f"00-{expected_trace_id}-{expected_span_id}-{sdk_span.context.trace_flags:02x}"
                self.assertEqual(headers["traceparent"], expected_traceparent)
            else:
                self.assertNotIn("traceparent", headers)
            self.assertEqual(headers.get("baggage"), "key=value" if with_baggage else None)

        try:
            await setup_botocore_client(use_async=use_async, both_enabled=both_enabled)

            if check_unpatched_upstream:
                with self.subTest("should flag an upstream change to Lambda trace-header propagation", **sdk_config):
                    os.environ["_X_AMZN_TRACE_ID"] = lambda_trace_id
                    with self.tracer.start_as_current_span("handler") as handler:
                        headers = await _capture_headers()
                    (sdk_span,) = (span for span in self.exporter.get_finished_spans() if span.kind == SpanKind.CLIENT)
                    self.assertEqual(sdk_span.parent, handler.get_span_context())
                    self.assertEqual(
                        headers["X-Amzn-Trace-Id"],
                        lambda_trace_id,
                        "Upstream no longer leaves the Lambda X-Ray header unchanged. "
                        "Verify open-telemetry/opentelemetry-python-contrib#5554 and remove "
                        "_apply_botocore_prepare_request_patch once both SDKs pass without it.",
                    )
                return

            with self.subTest("should propagate the SDK span and preserve Lambda Lineage", **sdk_config):
                await _assert_sdk_span_headers(lambda_trace_id)

            with self.subTest("should propagate the SDK span without adding Lineage", **sdk_config):
                await _assert_sdk_span_headers(trace_id_without_lineage)

            with self.subTest("should preserve unknown fields and Lineage in their original order", **sdk_config):
                await _assert_sdk_span_headers(trace_id_with_extra_field)

            with self.subTest("should use _X_AMZN_TRACE_ID when the request header is missing in Lambda", **sdk_config):
                await _assert_sdk_span_headers(lambda_trace_id, request_headers={"X-Amzn-Trace-Id": None})

            with self.subTest("should prefer the request header when its Lineage differs from Lambda's", **sdk_config):
                await _assert_sdk_span_headers(
                    lambda_trace_id,
                    request_headers={"X-Amzn-Trace-Id": request_trace_id},
                    expected_source=request_trace_id,
                )

            with self.subTest("should ignore _X_AMZN_TRACE_ID outside Lambda", **sdk_config):
                await _assert_sdk_span_headers(lambda_trace_id, in_lambda=False, expected_source="")

            if self.botocore_instrumentor is not None:
                with self.subTest("should replace stale traceparent and baggage values exactly once", **sdk_config):
                    await _assert_sdk_span_headers(lambda_trace_id, request_headers=stale_headers, with_baggage=True)

            if both_enabled:
                with self.subTest("should inject each header once with both instrumentors enabled", **sdk_config):
                    await _assert_sdk_span_headers(lambda_trace_id, with_baggage=True)

            os.environ["_X_AMZN_TRACE_ID"] = lambda_trace_id
            with self.subTest(
                "should preserve the Lambda header without an active span", **sdk_config
            ), suppress_instrumentation():
                self.exporter.clear()
                self.assertEqual(await _capture_headers(), {"X-Amzn-Trace-Id": lambda_trace_id})
                self.assertEqual(self.exporter.get_finished_spans(), ())

            if self.botocore_instrumentor is not None:
                with self.subTest(
                    "should propagate baggage without an active span", **sdk_config
                ), suppress_instrumentation():
                    self.assertEqual(
                        await _capture_headers(with_baggage=True),
                        {"X-Amzn-Trace-Id": lambda_trace_id, "baggage": "key=value"},
                    )
            else:
                with self.subTest(
                    "should omit baggage when only X-Ray is enabled", **sdk_config
                ), suppress_instrumentation():
                    self.assertEqual(await _capture_headers(with_baggage=True), {"X-Amzn-Trace-Id": lambda_trace_id})
        finally:
            await teardown_botocore_client(use_async=use_async)

    # TODO: Remove this temporary Bedrock disable test once upstream PR #5266 is merged
    # and we've consumed the upstream change: https://github.com/open-telemetry/opentelemetry-python-contrib/pull/5266
    # pylint: disable=too-many-locals
    async def _test_apply_botocore_bedrock_patch_disables_spans_when_env_is_set(self, use_async):
        context = MagicMock(operation="ConverseStream")  # This test should fail once the upstream migration begins.
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            extension = _BOTOCORE_EXTENSIONS["bedrock-runtime"]()(context)
            self.assertFalse(extension.should_end_span_on_exit())

        exporter = InMemorySpanExporter()
        started_spans = []
        provider = TracerProvider()
        processor = SimpleSpanProcessor(exporter)
        # Record starts too so a broken streaming gate fails even if its span never ends.
        processor.on_start = lambda span, parent_context=None: started_spans.append(span)
        provider.add_span_processor(processor)
        session = get_async_session() if use_async else get_session()
        session.set_credentials("test-access-key", "test-secret-key")

        @asynccontextmanager
        async def create_client(service):
            if use_async:
                async with session.create_client(service, region_name="us-east-1") as client:
                    yield client
            else:
                with closing(session.create_client(service, region_name="us-east-1")) as client:
                    yield client

        async def call(api, **params):
            result = api(**params)
            return await result if use_async else result

        async with create_client("bedrock-runtime") as runtime, create_client("bedrock-agent-runtime") as agents:
            converse_params = {
                "modelId": "amazon.nova-lite-v1:0",
                "messages": [{"role": "user", "content": [{"text": "Hello"}]}],
            }
            model_params = {"modelId": "amazon.nova-lite-v1:0", "body": b"{}"}
            converse_response = {
                "output": {"message": {"role": "assistant", "content": [{"text": "Hello"}]}},
                "stopReason": "end_turn",
                "usage": {"inputTokens": 1, "outputTokens": 1, "totalTokens": 2},
                "metrics": {"latencyMs": 1},
            }
            stubber_class = AioStubber if use_async else Stubber
            runtime_stubber = stubber_class(runtime)
            runtime_stubber.add_response("converse", converse_response, converse_params)
            runtime_stubber.add_response("converse_stream", {"stream": {}}, converse_params)
            runtime_stubber.add_response(
                "invoke_model", {"body": b"{}", "contentType": "application/json"}, model_params
            )
            runtime_stubber.add_response(
                "invoke_model_with_response_stream", {"body": {}, "contentType": "application/json"}, model_params
            )
            agents_stubber = stubber_class(agents)
            agents_stubber.add_response(
                "invoke_agent", {"completion": {}, "contentType": "application/json", "sessionId": "test-session"}
            )
            agents_stubber.add_response("retrieve", {"retrievalResults": []})

            instrumentor = AiobotocoreInstrumentor() if use_async else BotocoreInstrumentor()
            with runtime_stubber, agents_stubber, patch.dict(
                os.environ, {OTEL_PYTHON_DISABLED_INSTRUMENTATIONS: "bedrock"}
            ), patch.dict(_BOTOCORE_EXTENSIONS), patch.dict(_AIOBOTOCORE_EXTENSIONS):
                try:
                    _apply_botocore_bedrock_patch()
                    instrumentor.instrument(tracer_provider=provider)
                    self.assertTrue(instrumentor.is_instrumented_by_opentelemetry)
                    await call(runtime.converse, **converse_params)
                    await call(runtime.converse_stream, **converse_params)
                    await call(runtime.invoke_model, **model_params)
                    await call(runtime.invoke_model_with_response_stream, **model_params)
                    await call(
                        agents.invoke_agent,
                        agentId="1234567890",
                        agentAliasId="1234567890",
                        sessionId="test-session",
                        inputText="Hello",
                    )
                    await call(agents.retrieve, knowledgeBaseId="1234567890", retrievalQuery={"text": "Hello"})

                    runtime_stubber.assert_no_pending_responses()
                    agents_stubber.assert_no_pending_responses()
                    self.assertEqual(started_spans, [])
                    self.assertEqual(exporter.get_finished_spans(), ())
                finally:
                    instrumentor.uninstrument()
                    provider.shutdown()

    def _test_patched_api_call_with_no_credentials(self):
        # Create mocks
        mock_tracer = MagicMock()
        original_func: MagicMock = MagicMock(return_value={"ResponseMetadata": {"RequestId": "12345"}})
        instance: MagicMock = MagicMock()
        span: MagicMock = MagicMock()
        args = ("operation_name",)
        kwargs = {}
        initial_attributes = {}
        mock_extension = _get_mock_extension()
        mock_call_context = _get_mock_call_context()

        def mock_start_span(*args, **kwargs):
            attributes = kwargs.get("attributes", {})
            initial_attributes.update(attributes)
            cm = MagicMock()
            cm.__enter__ = MagicMock(return_value=span)
            cm.__exit__ = MagicMock(return_value=None)
            return cm

        mock_tracer.start_as_current_span.side_effect = mock_start_span

        # Mock credentials
        instance._get_credentials.return_value = None

        with patch(
            "opentelemetry.instrumentation.botocore._determine_call_context", return_value=mock_call_context
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_extension",
            return_value=mock_extension,
        ), patch(
            "opentelemetry.instrumentation.botocore.is_instrumentation_enabled", return_value=True
        ), patch(
            "amazon.opentelemetry.distro.patches._botocore_patches.get_server_attributes", return_value={}
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_tracer",
            return_value=mock_tracer,
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_logger",
            return_value=MagicMock(),
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_metrics",
            return_value={},
        ):
            instrumentor = BotocoreInstrumentor()
            instrumentor.instrument()
            instrumentor._patched_api_call(original_func, instance, args, kwargs)

            self.assertFalse(AWS_AUTH_ACCESS_KEY in initial_attributes)
            self.assertTrue(AWS_REGION in initial_attributes)
            instrumentor.uninstrument()

    def _test_patched_api_call_with_no_access_key(self):
        # Create mocks
        mock_tracer = MagicMock()
        original_func: MagicMock = MagicMock(return_value={"ResponseMetadata": {"RequestId": "12345"}})
        instance: MagicMock = MagicMock()
        span: MagicMock = MagicMock()
        args = ("operation_name",)
        kwargs = {}
        initial_attributes = {}
        mock_extension = _get_mock_extension()
        mock_call_context = _get_mock_call_context()

        def mock_start_span(*args, **kwargs):
            attributes = kwargs.get("attributes", {})
            initial_attributes.update(attributes)
            cm = MagicMock()
            cm.__enter__ = MagicMock(return_value=span)
            cm.__exit__ = MagicMock(return_value=None)
            return cm

        mock_tracer.start_as_current_span.side_effect = mock_start_span

        # Mock credentials
        mock_credentials = MagicMock()
        mock_credentials.access_key = None
        instance._get_credentials.return_value = mock_credentials

        with patch(
            "opentelemetry.instrumentation.botocore._determine_call_context", return_value=mock_call_context
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_extension",
            return_value=mock_extension,
        ), patch(
            "opentelemetry.instrumentation.botocore.is_instrumentation_enabled", return_value=True
        ), patch(
            "amazon.opentelemetry.distro.patches._botocore_patches.get_server_attributes", return_value={}
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_tracer",
            return_value=mock_tracer,
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_logger",
            return_value=MagicMock(),
        ), patch(
            "opentelemetry.instrumentation.botocore.extensions.registry.ExtensionRegistry.get_metrics",
            return_value={},
        ):
            instrumentor = BotocoreInstrumentor()
            instrumentor.instrument()
            instrumentor._patched_api_call(original_func, instance, args, kwargs)

            self.assertFalse(AWS_AUTH_ACCESS_KEY in initial_attributes)
            self.assertTrue(AWS_REGION in initial_attributes)
            instrumentor.uninstrument()

    def _test_botocore_installed_flag(self):
        with patch(
            "amazon.opentelemetry.distro.patches._botocore_patches._apply_botocore_instrumentation_patches"
        ) as mock_apply_patches:
            get_distribution_patch: patch = self.method_patches[IMPORTLIB_METADATA_VERSION_PATCH]
            get_distribution_patch.side_effect = PackageNotFoundError
            apply_instrumentation_patches()
            mock_apply_patches.assert_not_called()

            get_distribution_patch.side_effect = None
            get_distribution_patch.return_value = "1.0.0"
            apply_instrumentation_patches()
            mock_apply_patches.assert_called()

    def _test_patched_bedrock_instrumentation(self):
        """For bedrock service, only on_success provides attributes, and we only expect to see guardrail"""
        bedrock_sucess_attributes: Dict[str, str] = _do_on_success_bedrock("bedrock")
        self.assertEqual(len(bedrock_sucess_attributes), 1)
        self.assertEqual(bedrock_sucess_attributes[AWS_BEDROCK_GUARDRAIL_ID], _BEDROCK_GUARDRAIL_ID)

    def _test_unpatched_extract_tool_calls(self):
        """Test unpatched extract_tool_calls with string content throws AttributeError"""
        message_with_string_content = {"role": "assistant", "content": "{"}
        with self.assertRaises(AttributeError):
            bedrock_utils.extract_tool_calls(message_with_string_content, True)

    def _test_unpatched_converse_stream_wrapper(self):
        """Test unpatched bedrock-runtime where input values remain as numbers"""

        mock_stream = MagicMock()
        mock_span = MagicMock()
        mock_stream_error_callback = MagicMock()

        wrapper = bedrock_utils.ConverseStreamWrapper(mock_stream, mock_span, mock_stream_error_callback)
        wrapper._record_message = True
        wrapper._message = {"role": "assistant", "content": []}

        start_event = {
            "contentBlockStart": {
                "start": {
                    "toolUse": {
                        "toolUseId": "random_id",
                        "name": "example",
                        "input": '{"input": 999999999999999999}',
                    }
                },
                "contentBlockIndex": 0,
            }
        }
        wrapper._process_event(start_event)

        # Validate that _content_block contains toolUse input that has been JSON decoded
        self.assertIn("toolUse", wrapper._content_block)
        self.assertIn("input", wrapper._content_block["toolUse"])
        self.assertIn("input", wrapper._content_block["toolUse"]["input"])
        # Validate that input values are numbers (unpatched behavior)
        self.assertIsInstance(wrapper._content_block["toolUse"]["input"]["input"], int)
        self.assertEqual(wrapper._content_block["toolUse"]["input"]["input"], 999999999999999999)

        stop_event = {"contentBlockStop": {"contentBlockIndex": 0}}
        wrapper._process_event(stop_event)

        expected_tool_use = {
            "toolUseId": "random_id",
            "name": "example",
            "input": {"input": 999999999999999999},
        }
        self.assertEqual(len(wrapper._message["content"]), 1)
        self.assertEqual(wrapper._message["content"][0]["toolUse"], expected_tool_use)

    def _test_patched_converse_stream_wrapper(self):
        """Test patched bedrock-runtime"""

        # Create mock arguments for ConverseStreamWrapper
        mock_stream = MagicMock()
        mock_span = MagicMock()
        mock_stream_error_callback = MagicMock()

        # Create real ConverseStreamWrapper with mocked arguments
        wrapper = bedrock_utils.ConverseStreamWrapper(mock_stream, mock_span, mock_stream_error_callback)
        wrapper._record_message = True
        wrapper._message = {"role": "assistant", "content": []}

        # Test contentBlockStart
        start_event = {
            "contentBlockStart": {
                "start": {
                    "toolUse": {
                        "toolUseId": "random_id",
                        "name": "example",
                        "input": '{"input": 999999999999999999}',
                    }
                },
                "contentBlockIndex": 0,
            }
        }

        wrapper._process_event(start_event)

        # Validate that _content_block contains toolUse input as literal string (patched behavior)
        self.assertIn("toolUse", wrapper._content_block)
        self.assertIn("input", wrapper._content_block["toolUse"])
        # Validate that input is a string containing the literal JSON (not decoded)
        self.assertIsInstance(wrapper._content_block["toolUse"]["input"], str)
        self.assertEqual(wrapper._content_block["toolUse"]["input"], '{"input": 999999999999999999}')

        # Test contentBlockDelta events
        delta_events = [
            {"contentBlockDelta": {"delta": {"toolUse": {"input": '{"in'}}, "contentBlockIndex": 0}},
            {"contentBlockDelta": {"delta": {"toolUse": {"input": 'put": 9'}}, "contentBlockIndex": 0}},
            {"contentBlockDelta": {"delta": {"toolUse": {"input": "99"}}, "contentBlockIndex": 0}},
            {"contentBlockDelta": {"delta": {"toolUse": {"input": "99"}}, "contentBlockIndex": 0}},
        ]

        for delta_event in delta_events:
            wrapper._process_event(delta_event)

        # Verify accumulated input buffer
        self.assertEqual(wrapper._tool_json_input_buf, '{"input": 99999')

        # Test contentBlockStop
        stop_event = {"contentBlockStop": {"contentBlockIndex": 0}}
        wrapper._process_event(stop_event)

        # Verify final content_block toolUse value (input becomes the accumulated JSON string)
        expected_tool_use = {
            "toolUseId": "random_id",
            "name": "example",
            "input": '{"input": 99999',
        }
        self.assertEqual(len(wrapper._message["content"]), 1)
        self.assertEqual(wrapper._message["content"][0]["toolUse"], expected_tool_use)

    def _test_patched_extract_tool_calls(self):
        """Test patched extract_tool_calls with string content"""

        # Test extract_tool_calls with string content (should return None)
        message_with_string_content = {"role": "assistant", "content": "{"}
        result = bedrock_utils.extract_tool_calls(message_with_string_content, True)
        self.assertIsNone(result)

        # Test with toolUse format to exercise the for loop
        message_with_tool_use = {"role": "assistant", "content": [{"toolUse": {"toolUseId": "id1", "name": "func1"}}]}
        result = bedrock_utils.extract_tool_calls(message_with_tool_use, True)
        self.assertEqual(len(result), 1)

        # Test with tool_use format to exercise the for loop
        message_with_type_tool_use = {
            "role": "assistant",
            "content": [{"type": "tool_use", "id": "id2", "name": "func2"}],
        }
        result = bedrock_utils.extract_tool_calls(message_with_type_tool_use, True)
        self.assertEqual(len(result), 1)

    def _test_patched_from_converse_with_malformed_response(self):
        """Test patched from_converse handles malformed response missing output key"""
        malformed_response = {"stopReason": "end_turn"}
        choice = bedrock_utils._Choice.from_converse(malformed_response, capture_content=False)

        self.assertEqual(choice.finish_reason, "end_turn")
        self.assertEqual(choice.message, {})
        self.assertEqual(choice.index, 0)

    def _test_patched_process_anthropic_claude_chunk(
        self, input_value: Dict[str, str], expected_output: Dict[str, str]
    ):
        self._test_process_anthropic_claude_chunk(input_value, expected_output, False)

    def _test_unpatched_process_anthropic_claude_chunk(
        self, input_value: Dict[str, str], expected_output: Dict[str, str]
    ):
        self._test_process_anthropic_claude_chunk(input_value, expected_output, True)

    def _test_process_anthropic_claude_chunk(
        self, input_value: Dict[str, str], expected_output: Dict[str, str], expect_exception: bool
    ):
        """Test that _process_anthropic_claude_chunk handles various tool_use input formats."""
        wrapper = bedrock_utils.InvokeModelWithResponseStreamWrapper(
            stream=MagicMock(),
            stream_done_callback=MagicMock,
            stream_error_callback=MagicMock,
            model_id="anthropic.claude-3-5-sonnet-20240620-v1:0",
        )

        # Simulate message_start
        wrapper._process_anthropic_claude_chunk(
            {
                "type": "message_start",
                "message": {
                    "role": "assistant",
                    "content": [],
                },
            }
        )

        # Simulate content_block_start with specified input
        content_block = {
            "type": "tool_use",
            "id": "test_id",
            "name": "test_tool",
        }
        if input_value is not None:
            content_block["input"] = input_value

        wrapper._process_anthropic_claude_chunk(
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": content_block,
            }
        )

        # Simulate content_block_stop
        try:
            wrapper._process_anthropic_claude_chunk({"type": "content_block_stop", "index": 0})
        except TypeError:
            if expect_exception:
                return
            else:
                raise

        # Verify the message content
        self.assertEqual(len(wrapper._message["content"]), 1)
        tool_block = wrapper._message["content"][0]
        self.assertEqual(tool_block["type"], "tool_use")
        self.assertEqual(tool_block["id"], "test_id")
        self.assertEqual(tool_block["name"], "test_tool")

        if expected_output is not None:
            self.assertEqual(tool_block["input"], expected_output)
            self.assertIsInstance(tool_block["input"], dict)
        else:
            self.assertNotIn("input", tool_block)

        # Just adding this to do basic sanity checks and increase code coverage
        wrapper._process_anthropic_claude_chunk({"type": "content_block_delta", "index": 0})
        wrapper._process_anthropic_claude_chunk({"type": "message_delta"})
        wrapper._process_anthropic_claude_chunk({"type": "message_stop"})

    def _test_patched_bedrock_agent_instrumentation(self):
        """For bedrock-agent service, both extract_attributes and on_success provides attributes,
        the attributes depend on the API being invoked."""
        self.assertTrue("bedrock-agent" in _BOTOCORE_EXTENSIONS)
        operation_to_expected_attribute = {
            "CreateAgentActionGroup": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "CreateAgentAlias": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "DeleteAgentActionGroup": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "DeleteAgentAlias": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "DeleteAgent": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "DeleteAgentVersion": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "GetAgentActionGroup": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "GetAgentAlias": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "GetAgent": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "GetAgentVersion": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "ListAgentActionGroups": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "ListAgentAliases": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "ListAgentKnowledgeBases": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "ListAgentVersions": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "PrepareAgent": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "UpdateAgentActionGroup": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "UpdateAgentAlias": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "UpdateAgent": (AWS_BEDROCK_AGENT_ID, _BEDROCK_AGENT_ID),
            "AssociateAgentKnowledgeBase": (AWS_BEDROCK_KNOWLEDGE_BASE_ID, _BEDROCK_KNOWLEDGEBASE_ID),
            "CreateDataSource": (AWS_BEDROCK_KNOWLEDGE_BASE_ID, _BEDROCK_KNOWLEDGEBASE_ID),
            "DeleteKnowledgeBase": (AWS_BEDROCK_KNOWLEDGE_BASE_ID, _BEDROCK_KNOWLEDGEBASE_ID),
            "DisassociateAgentKnowledgeBase": (AWS_BEDROCK_KNOWLEDGE_BASE_ID, _BEDROCK_KNOWLEDGEBASE_ID),
            "GetAgentKnowledgeBase": (AWS_BEDROCK_KNOWLEDGE_BASE_ID, _BEDROCK_KNOWLEDGEBASE_ID),
            "GetKnowledgeBase": (AWS_BEDROCK_KNOWLEDGE_BASE_ID, _BEDROCK_KNOWLEDGEBASE_ID),
            "ListDataSources": (AWS_BEDROCK_KNOWLEDGE_BASE_ID, _BEDROCK_KNOWLEDGEBASE_ID),
            "UpdateAgentKnowledgeBase": (AWS_BEDROCK_KNOWLEDGE_BASE_ID, _BEDROCK_KNOWLEDGEBASE_ID),
            "DeleteDataSource": (AWS_BEDROCK_DATA_SOURCE_ID, _BEDROCK_DATASOURCE_ID),
            "GetDataSource": (AWS_BEDROCK_DATA_SOURCE_ID, _BEDROCK_DATASOURCE_ID),
            "UpdateDataSource": (AWS_BEDROCK_DATA_SOURCE_ID, _BEDROCK_DATASOURCE_ID),
        }

        data_source_operations = ["DeleteDataSource", "GetDataSource", "UpdateDataSource"]

        for operation, attribute_tuple in operation_to_expected_attribute.items():
            bedrock_agent_extract_attributes: Dict[str, str] = _do_extract_attributes_bedrock(
                "bedrock-agent", operation
            )

            if operation in data_source_operations:
                self.assertEqual(len(bedrock_agent_extract_attributes), 2)
                self.assertEqual(bedrock_agent_extract_attributes[attribute_tuple[0]], attribute_tuple[1])
                self.assertEqual(
                    bedrock_agent_extract_attributes[AWS_BEDROCK_KNOWLEDGE_BASE_ID],
                    _BEDROCK_KNOWLEDGEBASE_ID,
                )
            else:
                self.assertEqual(len(bedrock_agent_extract_attributes), 1)
                self.assertEqual(bedrock_agent_extract_attributes[attribute_tuple[0]], attribute_tuple[1])

            bedrock_agent_success_attributes: Dict[str, str] = _do_on_success_bedrock("bedrock-agent", operation)
            self.assertEqual(len(bedrock_agent_success_attributes), 1)
            self.assertEqual(bedrock_agent_success_attributes[attribute_tuple[0]], attribute_tuple[1])

    def _test_unpatched_botocore_propagator(self):
        """Test that BotocoreInstrumentor uses its own propagator by default."""
        # Create a fresh instrumentor to test its initial state
        test_instrumentor = BotocoreInstrumentor()
        # Check that it has its own propagator (not the global one)
        self.assertIsNotNone(test_instrumentor.propagator)
        # The default propagator should not be the global propagator initially
        # This test ensures upstream hasn't changed their default behavior
        # Upstream botocore and aiobotocore instrumentors have their own trace header injection
        self.assertIsNot(
            BotocoreInstrumentor._patched_endpoint_prepare_request,
            AiobotocoreInstrumentor._patched_endpoint_prepare_request,
        )

    def _test_patched_botocore_propagator(self):
        """Test that BotocoreInstrumentor uses global propagator after patching."""
        # Create a new instrumentor after patches have been applied
        test_instrumentor = BotocoreInstrumentor()
        # After patching, the propagator should be the global one
        self.assertEqual(test_instrumentor.propagator, get_global_textmap())
        # After patching, botocore and aiobotocore instrumentors share the merging trace header injection
        self.assertIs(
            BotocoreInstrumentor._patched_endpoint_prepare_request,
            AiobotocoreInstrumentor._patched_endpoint_prepare_request,
        )

    def _test_unpatched_starlette_instrumentation(self):
        """Test unpatched starlette instrumentation dependencies."""
        try:
            # pylint: disable=import-outside-toplevel
            from opentelemetry.instrumentation.starlette import StarletteInstrumentor

            # Store original method to verify it hasn't been patched yet
            original_deps = StarletteInstrumentor.instrumentation_dependencies
            # Create an instance to test the method
            instrumentor = StarletteInstrumentor()
            deps = original_deps(instrumentor)
            # Default should have version constraint
            self.assertEqual(deps, ("starlette >= 0.13",))
        except ImportError:
            # If starlette instrumentation is not installed, skip this test
            pass

    def _test_patched_starlette_instrumentation(self):
        """Test patched starlette instrumentation dependencies."""
        try:
            # pylint: disable=import-outside-toplevel
            from opentelemetry.instrumentation.starlette import StarletteInstrumentor

            # After patching, the version constraint should be relaxed
            instrumentor = StarletteInstrumentor()
            deps = instrumentor.instrumentation_dependencies()
            self.assertEqual(deps, ("starlette >= 0.13",))
        except ImportError:
            # If starlette instrumentation is not installed, skip this test
            pass

    def _test_starlette_installed_flag(self):  # pylint: disable=no-self-use
        """Test that starlette patches are only applied when starlette is installed."""
        with patch(
            "amazon.opentelemetry.distro.patches._starlette_patches._apply_starlette_instrumentation_patches"
        ) as mock_apply_patches:
            # Test when starlette is not installed
            with patch(
                "amazon.opentelemetry.distro.patches._instrumentation_patch.is_installed", return_value=False
            ) as mock_is_installed:
                apply_instrumentation_patches()
                # Check that is_installed was called for starlette
                mock_is_installed.assert_any_call("starlette")
                # Patches should not be applied when starlette is not installed
                mock_apply_patches.assert_not_called()

            mock_apply_patches.reset_mock()

            # Test when starlette is installed
            with patch(
                "amazon.opentelemetry.distro.patches._instrumentation_patch.is_installed", return_value=True
            ) as mock_is_installed:
                apply_instrumentation_patches()
                # Check that is_installed was called for starlette
                mock_is_installed.assert_any_call("starlette")
                mock_apply_patches.assert_called()

    def _reset_mocks(self):
        for method_patch in self.method_patches.values():
            method_patch.reset_mock()


def _do_extract_kinesis_attributes() -> Dict[str, str]:
    service_name: str = "kinesis"
    params: Dict[str, str] = {"StreamName": _STREAM_NAME, "StreamARN": _STREAM_ARN}
    return _do_extract_attributes(service_name, params)


def _do_extract_s3_attributes() -> Dict[str, str]:
    service_name: str = "s3"
    params: Dict[str, str] = {"Bucket": _BUCKET_NAME}
    return _do_extract_attributes(service_name, params)


def _do_extract_sqs_attributes() -> Dict[str, str]:
    service_name: str = "sqs"
    params: Dict[str, str] = {"QueueUrl": _QUEUE_URL, "QueueName": _QUEUE_NAME}
    return _do_extract_attributes(service_name, params)


def _do_extract_attributes_bedrock(service, operation=None, model_id=None, request_body=None) -> Dict[str, str]:
    params: Dict[str, Any] = {
        "agentId": _BEDROCK_AGENT_ID,
        "dataSourceId": _BEDROCK_DATASOURCE_ID,
        "knowledgeBaseId": _BEDROCK_KNOWLEDGEBASE_ID,
        "guardrailId": _BEDROCK_GUARDRAIL_ID,
        "modelId": model_id,
        "body": request_body,
    }
    return _do_extract_attributes(service, params, operation)


def _do_on_success_bedrock(service, operation=None, model_id=None, streaming_body=None) -> Dict[str, str]:
    result: Dict[str, Any] = {
        "agentId": _BEDROCK_AGENT_ID,
        "dataSourceId": _BEDROCK_DATASOURCE_ID,
        "knowledgeBaseId": _BEDROCK_KNOWLEDGEBASE_ID,
        "guardrailId": _BEDROCK_GUARDRAIL_ID,
        "body": streaming_body,
    }
    return _do_on_success(service, result, operation, params={"modelId": model_id})


def _do_extract_secretsmanager_attributes() -> Dict[str, str]:
    service_name: str = "secretsmanager"
    params: Dict[str, str] = {"SecretId": _SECRET_ARN}
    return _do_extract_attributes(service_name, params)


def _do_on_success_secretsmanager() -> Dict[str, str]:
    service_name: str = "secretsmanager"
    result: Dict[str, Any] = {"ARN": _SECRET_ARN}
    return _do_on_success(service_name, result)


def _do_extract_sns_attributes() -> Dict[str, str]:
    service_name: str = "sns"
    params: Dict[str, str] = {"TopicArn": _TOPIC_ARN}
    return _do_extract_attributes(service_name, params)


def _do_extract_stepfunctions_attributes() -> Dict[str, str]:
    service_name: str = "stepfunctions"
    params: Dict[str, str] = {"stateMachineArn": _STATE_MACHINE_ARN, "activityArn": _ACTIVITY_ARN}
    return _do_extract_attributes(service_name, params)


def _do_extract_lambda_attributes() -> Dict[str, str]:
    service_name: str = "lambda"
    params: Dict[str, str] = {"FunctionName": _LAMBDA_FUNCTION_NAME, "UUID": _LAMBDA_SOURCE_MAPPING_ID}
    return _do_extract_attributes(service_name, params)


def _do_bedrock_agentcore_tests():
    test_data = {
        "agentRuntimeArn": _AGENTCORE_RUNTIME_ARN,
        "agentRuntimeEndpointArn": _AGENTCORE_RUNTIME_ENDPOINT_ARN,
        "agentRuntimeId": _AGENTCORE_RUNTIME_ID,
        "browserArn": _AGENTCORE_BROWSER_ARN,
        "browserId": _AGENTCORE_BROWSER_ID,
        "browserIdentifier": _AGENTCORE_BROWSER_ID,
        "codeInterpreterArn": _AGENTCORE_CODE_INTERPRETER_ARN,
        "codeInterpreterId": _AGENTCORE_CODE_INTERPRETER_ID,
        "codeInterpreterIdentifier": _AGENTCORE_CODE_INTERPRETER_ID,
        "gatewayArn": _AGENTCORE_GATEWAY_ARN,
        "gatewayId": _AGENTCORE_GATEWAY_ID,
        "gatewayIdentifier": _AGENTCORE_GATEWAY_ID,
        "targetId": _AGENTCORE_TARGET_ID,
        "memoryId": _AGENTCORE_MEMORY_ID,
        "credentialProviderArn": _AGENTCORE_CREDENTIAL_PROVIDER_ARN,
        "workloadIdentityArn": _AGENTCORE_WORKLOAD_IDENTITY_ARN,
        "memory": {"arn": _AGENTCORE_MEMORY_ARN, "id": _AGENTCORE_MEMORY_ID},
        "workloadIdentityDetails": {"workloadIdentityArn": _AGENTCORE_WORKLOAD_IDENTITY_ARN},
    }

    def extract_attributes():
        return _do_extract_attributes("bedrock-agentcore", test_data)

    def on_success():
        return _do_on_success("bedrock-agentcore", test_data)

    return extract_attributes, on_success


def _do_extract_attributes(service_name: str, params: Dict[str, Any], operation: str = None) -> Dict[str, str]:
    mock_call_context: MagicMock = MagicMock()
    mock_call_context.params = params
    if operation:
        mock_call_context.operation = operation
    attributes: Dict[str, str] = {}
    sqs_extension = _BOTOCORE_EXTENSIONS[service_name]()(mock_call_context)
    sqs_extension.extract_attributes(attributes)
    return attributes


def _do_on_success_dynamodb() -> Dict[str, str]:
    service_name: str = "dynamodb"
    result: Dict[str, Any] = {"Table": {"TableArn": _TABLE_ARN}}
    return _do_on_success(service_name, result)


def _do_on_success(
    service_name: str, result: Dict[str, Any], operation: str = None, params: Dict[str, Any] = None
) -> Dict[str, str]:
    span_mock: Span = MagicMock()
    mock_call_context = MagicMock()
    mock_instrumentor_context = MagicMock()
    span_attributes: Dict[str, str] = {}

    def set_side_effect(set_key, set_value):
        span_attributes[set_key] = set_value

    span_mock.set_attribute.side_effect = set_side_effect

    if operation:
        mock_call_context.operation = operation

    if params:
        mock_call_context.params = params

    extension = _BOTOCORE_EXTENSIONS[service_name]()(mock_call_context)
    extension.on_success(span_mock, result, mock_instrumentor_context)

    return span_attributes


def _get_mock_extension():
    # Mock extension
    mock_extension = MagicMock()
    mock_extension.should_trace_service_call.return_value = True
    mock_extension.tracer_schema_version.return_value = "1.0.0"
    mock_extension.event_logger_schema_version.return_value = "1.0.0"
    mock_extension.meter_schema_version.return_value = "1.0.0"
    mock_extension.should_end_span_on_exit.return_value = True
    mock_extension.extract_attributes = lambda x: None
    mock_extension.before_service_call = lambda *args, **kwargs: None
    mock_extension.after_service_call = lambda *args, **kwargs: None
    mock_extension.on_success = lambda *args, **kwargs: None
    mock_extension.on_error = lambda *args, **kwargs: None
    mock_extension.setup_metrics = lambda meter, metrics: None
    return mock_extension


def _get_mock_call_context():
    # Mock call context
    mock_call_context = MagicMock()
    mock_call_context.service = "test-service"
    mock_call_context.service_id = "test-service"
    mock_call_context.operation = "test-operation"
    mock_call_context.region = "us-west-2"
    mock_call_context.span_name = "test-span"
    mock_call_context.span_kind = "CLIENT"
    mock_call_context.endpoint_url = "https://www.awsmocktest.com"
    return mock_call_context
