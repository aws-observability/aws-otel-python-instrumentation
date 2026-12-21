# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# pylint: disable=too-many-lines
import os
import re
from logging import DEBUG, Logger, getLogger
from typing import Match, Optional
from urllib.parse import ParseResult, urlparse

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
    AWS_BEDROCK_DATA_SOURCE_ID,
    AWS_BEDROCK_GUARDRAIL_ARN,
    AWS_CLOUDFORMATION_PRIMARY_IDENTIFIER,
    AWS_DYNAMODB_TABLE_ARN,
    AWS_GATEWAY_TARGET_ID,
    AWS_KINESIS_STREAM_ARN,
    AWS_LAMBDA_FUNCTION_ARN,
    AWS_LAMBDA_FUNCTION_NAME,
    AWS_LOCAL_OPERATION,
    AWS_LOCAL_SERVICE,
    AWS_REMOTE_DB_USER,
    AWS_REMOTE_ENVIRONMENT,
    AWS_REMOTE_OPERATION,
    AWS_REMOTE_RESOURCE_ACCESS_KEY,
    AWS_REMOTE_RESOURCE_ACCOUNT_ID,
    AWS_REMOTE_RESOURCE_IDENTIFIER,
    AWS_REMOTE_RESOURCE_REGION,
    AWS_REMOTE_RESOURCE_TYPE,
    AWS_REMOTE_SERVICE,
    AWS_SPAN_KIND,
    AWS_SQS_QUEUE_NAME,
)
from amazon.opentelemetry.distro._aws_resource_attribute_configurator import get_service_attribute
from amazon.opentelemetry.distro._aws_span_processing_util import (
    LOCAL_ROOT,
    MAX_KEYWORD_LENGTH,
    SQL_KEYWORD_PATTERN,
    UNKNOWN_OPERATION,
    UNKNOWN_REMOTE_OPERATION,
    UNKNOWN_REMOTE_SERVICE,
    extract_api_path_value,
    get_attribute_with_fallback,
    get_egress_operation,
    get_ingress_operation,
    get_key_with_fallback,
    is_aws_sdk_span,
    is_db_span,
    is_key_present,
    is_local_root,
    should_generate_dependency_metric_attributes,
    should_generate_service_metric_attributes,
)
from amazon.opentelemetry.distro.metric_attribute_generator import (
    DEPENDENCY_METRIC,
    SERVICE_METRIC,
    MetricAttributeGenerator,
)
from amazon.opentelemetry.distro.presigned_url_attributor import PresignedUrlAttribution, PresignedUrlAttributor
from amazon.opentelemetry.distro.regional_resource_arn_parser import RegionalResourceArnParser
from amazon.opentelemetry.distro.semconv._incubating.attributes.gen_ai_attributes import (
    GEN_AI_BROWSER_ID,
    GEN_AI_CODE_INTERPRETER_ID,
    GEN_AI_GATEWAY_ID,
    GEN_AI_MEMORY_ID,
    GEN_AI_RUNTIME_ID,
)
from amazon.opentelemetry.distro.sqs_url_parser import SqsUrlParser
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import BoundedAttributes, ReadableSpan
from opentelemetry.semconv._incubating.attributes.aws_attributes import (
    AWS_BEDROCK_GUARDRAIL_ID,
    AWS_BEDROCK_KNOWLEDGE_BASE_ID,
    AWS_KINESIS_STREAM_NAME,
    AWS_LAMBDA_RESOURCE_MAPPING_ID,
    AWS_SECRETSMANAGER_SECRET_ARN,
    AWS_SNS_TOPIC_ARN,
    AWS_SQS_QUEUE_URL,
    AWS_STEP_FUNCTIONS_ACTIVITY_ARN,
    AWS_STEP_FUNCTIONS_STATE_MACHINE_ARN,
)
from opentelemetry.semconv._incubating.attributes.gen_ai_attributes import GEN_AI_REQUEST_MODEL
from opentelemetry.semconv._incubating.attributes.messaging_attributes import MESSAGING_OPERATION_TYPE
from opentelemetry.semconv.attributes.db_attributes import (
    DB_NAMESPACE,
    DB_OPERATION_NAME,
    DB_QUERY_TEXT,
    DB_SYSTEM_NAME,
)
from opentelemetry.semconv.attributes.network_attributes import NETWORK_PEER_ADDRESS, NETWORK_PEER_PORT
from opentelemetry.semconv.trace import SpanAttributes

# Pertinent OTEL attribute keys
_DB_CONNECTION_STRING: str = SpanAttributes.DB_CONNECTION_STRING
_DB_NAME: str = SpanAttributes.DB_NAME
_DB_OPERATION: str = SpanAttributes.DB_OPERATION
_DB_STATEMENT: str = SpanAttributes.DB_STATEMENT
_DB_SYSTEM: str = SpanAttributes.DB_SYSTEM
_DB_NAMESPACE: str = DB_NAMESPACE
_DB_OPERATION_NAME: str = DB_OPERATION_NAME
_DB_QUERY_TEXT: str = DB_QUERY_TEXT
_DB_SYSTEM_NAME: str = DB_SYSTEM_NAME
_DB_USER: str = SpanAttributes.DB_USER
_FAAS_INVOKED_NAME: str = SpanAttributes.FAAS_INVOKED_NAME
_FAAS_TRIGGER: str = SpanAttributes.FAAS_TRIGGER
_GRAPHQL_OPERATION_TYPE: str = SpanAttributes.GRAPHQL_OPERATION_TYPE
_HTTP_METHOD: str = SpanAttributes.HTTP_METHOD
_HTTP_REQUEST_METHOD: str = SpanAttributes.HTTP_REQUEST_METHOD
_HTTP_URL: str = SpanAttributes.HTTP_URL
_MESSAGING_OPERATION: str = SpanAttributes.MESSAGING_OPERATION
_MESSAGING_OPERATION_TYPE: str = MESSAGING_OPERATION_TYPE
_MESSAGING_SYSTEM: str = SpanAttributes.MESSAGING_SYSTEM
_NET_PEER_NAME: str = SpanAttributes.NET_PEER_NAME
_NET_PEER_PORT: str = SpanAttributes.NET_PEER_PORT
_NET_SOCK_PEER_ADDR: str = SpanAttributes.NET_SOCK_PEER_ADDR
_NET_SOCK_PEER_PORT: str = SpanAttributes.NET_SOCK_PEER_PORT
_NETWORK_PEER_ADDRESS: str = NETWORK_PEER_ADDRESS
_NETWORK_PEER_PORT: str = NETWORK_PEER_PORT
_PEER_SERVICE: str = SpanAttributes.PEER_SERVICE
_RPC_METHOD: str = SpanAttributes.RPC_METHOD
_RPC_SERVICE: str = SpanAttributes.RPC_SERVICE
_SERVER_ADDRESS: str = SpanAttributes.SERVER_ADDRESS
_SERVER_PORT: str = SpanAttributes.SERVER_PORT
_SERVER_SOCKET_ADDRESS: str = SpanAttributes.SERVER_SOCKET_ADDRESS
_SERVER_SOCKET_PORT: str = SpanAttributes.SERVER_SOCKET_PORT
_URL_FULL: str = SpanAttributes.URL_FULL
_AWS_TABLE_NAMES: str = SpanAttributes.AWS_DYNAMODB_TABLE_NAMES
_AWS_BUCKET_NAME: str = SpanAttributes.AWS_S3_BUCKET

# Normalized remote service names for supported AWS services
_NORMALIZED_DYNAMO_DB_SERVICE_NAME: str = "AWS::DynamoDB"
_NORMALIZED_KINESIS_SERVICE_NAME: str = "AWS::Kinesis"
_NORMALIZED_S3_SERVICE_NAME: str = "AWS::S3"
_NORMALIZED_SQS_SERVICE_NAME: str = "AWS::SQS"
_NORMALIZED_BEDROCK_SERVICE_NAME: str = "AWS::Bedrock"
_NORMALIZED_BEDROCK_RUNTIME_SERVICE_NAME: str = "AWS::BedrockRuntime"
_NORMALIZED_BEDROCK_AGENTCORE_SERVICE_NAME: str = "AWS::BedrockAgentCore"
_NORMALIZED_SECRETSMANAGER_SERVICE_NAME: str = "AWS::SecretsManager"
_NORMALIZED_SNS_SERVICE_NAME: str = "AWS::SNS"
_NORMALIZED_STEPFUNCTIONS_SERVICE_NAME: str = "AWS::StepFunctions"
_NORMALIZED_LAMBDA_SERVICE_NAME: str = "AWS::Lambda"
_DB_CONNECTION_STRING_TYPE: str = "DB::Connection"

# Constants for Lambda operations
_LAMBDA_APPLICATION_SIGNALS_REMOTE_ENVIRONMENT: str = "LAMBDA_APPLICATION_SIGNALS_REMOTE_ENVIRONMENT"
_LAMBDA_INVOKE_OPERATION: str = "Invoke"

# Special DEPENDENCY attribute value if GRAPHQL_OPERATION_TYPE attribute key is present.
_GRAPHQL: str = "graphql"

# Opt-in (default off) config that enables attributing raw-HTTP presigned AWS URL calls (e.g.
# presigned S3 URLs) as AWS dependencies instead of generic HTTP calls.
_PRESIGNED_URL_ATTRIBUTION_ENABLED_CONFIG: str = "OTEL_AWS_APPLICATION_SIGNALS_PRESIGNED_URL_ATTRIBUTION_ENABLED"


def _is_presigned_url_attribution_enabled() -> bool:
    return os.environ.get(_PRESIGNED_URL_ATTRIBUTION_ENABLED_CONFIG, "false").strip().lower() == "true"


# AWS SDK service mapping for normalization
_AWS_SDK_SERVICE_MAPPING = {
    "Bedrock Agent": _NORMALIZED_BEDROCK_SERVICE_NAME,
    "Bedrock Agent Runtime": _NORMALIZED_BEDROCK_SERVICE_NAME,
    "Bedrock Runtime": _NORMALIZED_BEDROCK_RUNTIME_SERVICE_NAME,
    "Bedrock AgentCore Control": _NORMALIZED_BEDROCK_AGENTCORE_SERVICE_NAME,
    "Bedrock AgentCore": _NORMALIZED_BEDROCK_AGENTCORE_SERVICE_NAME,
    "Secrets Manager": _NORMALIZED_SECRETSMANAGER_SERVICE_NAME,
    "SNS": _NORMALIZED_SNS_SERVICE_NAME,
    "SFN": _NORMALIZED_STEPFUNCTIONS_SERVICE_NAME,
    "Lambda": _NORMALIZED_LAMBDA_SERVICE_NAME,
}

_logger: Logger = getLogger(__name__)


class _AwsMetricAttributeGenerator(MetricAttributeGenerator):
    """AwsMetricAttributeGenerator generates specific metric attributes for incoming and outgoing traffic.

    AwsMetricAttributeGenerator generates very specific metric attributes based on low-cardinality span and resource
    attributes. If such attributes are not present, we fallback to default values.

    The goal of these particular metric attributes is to get metrics for incoming and outgoing traffic for a service.
    Namely, SpanKind#SERVER and SpanKind#CONSUMER spans represent "incoming" traffic, SpanKind#CLIENT and
    SpanKind#PRODUCER spans represent "outgoing" traffic, and SpanKind#INTERNAL spans are ignored.
    """

    @staticmethod
    def generate_metric_attributes_dict_from_span(span: ReadableSpan, resource: Resource) -> [str, BoundedAttributes]:
        """This method is used by the AwsSpanMetricsProcessor to generate service and dependency metrics"""
        attributes_dict: [str, BoundedAttributes] = {}
        if should_generate_service_metric_attributes(span):
            attributes_dict[SERVICE_METRIC] = _generate_service_metric_attributes(span, resource)
        if should_generate_dependency_metric_attributes(span):
            attributes_dict[DEPENDENCY_METRIC] = _generate_dependency_metric_attributes(span, resource)
        return attributes_dict


def _generate_service_metric_attributes(span: ReadableSpan, resource: Resource) -> BoundedAttributes:
    attributes: BoundedAttributes = BoundedAttributes(immutable=False)
    _set_service(resource, span, attributes)
    _set_ingress_operation(span, attributes)
    _set_span_kind_for_service(span, attributes)
    return attributes


def _generate_dependency_metric_attributes(span: ReadableSpan, resource: Resource) -> BoundedAttributes:
    attributes: BoundedAttributes = BoundedAttributes(immutable=False)
    _set_service(resource, span, attributes)
    _set_egress_operation(span, attributes)
    # Presigned AWS URL attribution is resolved lazily as a fallback inside
    # _set_remote_service_and_operation (only when no higher-priority remote attribute matched). It
    # returns the resolved attribution, if any, so the remote resource can reuse it without
    # re-parsing the URL.
    presigned_attribution = _set_remote_service_and_operation(span, attributes)
    is_remote_identifier_present = _set_remote_type_and_identifier(span, attributes, presigned_attribution)
    if is_remote_identifier_present:
        is_remote_account_id_present = _set_remote_account_id_and_region(span, attributes)
        if not is_remote_account_id_present:
            _set_remote_access_key_and_region(span, attributes)
    _set_remote_environment(span, attributes)
    _set_remote_db_user(span, attributes)
    _set_span_kind_for_dependency(span, attributes)
    return attributes


def _set_service(resource: Resource, span: ReadableSpan, attributes: BoundedAttributes) -> None:
    service_name, is_unknown = get_service_attribute(resource)
    if is_unknown:
        _log_unknown_attribute(AWS_LOCAL_SERVICE, span)

    attributes[AWS_LOCAL_SERVICE] = service_name


def _set_ingress_operation(span: ReadableSpan, attributes: BoundedAttributes) -> None:
    """
    Ingress operation (i.e. operation for Server and Consumer spans) will be generated from "http.method + http.target/
    with the first API path parameter" if the default span name is None, UnknownOperation or http.method value.
    """
    operation: str = get_ingress_operation(None, span)
    if operation == UNKNOWN_OPERATION:
        _log_unknown_attribute(AWS_LOCAL_OPERATION, span)

    attributes[AWS_LOCAL_OPERATION] = operation


def _set_span_kind_for_service(span: ReadableSpan, attributes: BoundedAttributes) -> None:
    """Span kind is needed for differentiating metrics in the EMF exporter"""
    span_kind: str = span.kind.name
    if is_local_root(span):
        span_kind = LOCAL_ROOT

    attributes[AWS_SPAN_KIND] = span_kind


def _set_egress_operation(span: ReadableSpan, attributes: BoundedAttributes) -> None:
    """
    Egress operation (i.e. operation for Client and Producer spans) is always derived from a special span attribute,
    AwsAttributeKeys.AWS_LOCAL_OPERATION. This attribute is generated with a separate SpanProcessor,
    AttributePropagatingSpanProcessor
    """
    operation: str = get_egress_operation(span)
    if operation is None:
        _log_unknown_attribute(AWS_LOCAL_OPERATION, span)
        operation = UNKNOWN_OPERATION

    attributes[AWS_LOCAL_OPERATION] = operation


# pylint: disable=too-many-branches
def _set_remote_service_and_operation(
    span: ReadableSpan, attributes: BoundedAttributes
) -> Optional[PresignedUrlAttribution]:
    """
    Remote attributes (only for Client and Producer spans) are generated based on low-cardinality span attributes, in
    priority order.

    The first priority is the AWS Remote attributes, which are generated from manually instrumented span attributes, and
     are clear indications of customer intent. If AWS Remote attributes are not present, the next highest priority span
     attribute is Peer Service, which is also a reliable indicator of customer intent. If this is set, it will override
     AWS_REMOTE_SERVICE identified from any other span attribute, other than AWS Remote attributes.

    After this, we look for the following low-cardinality span attributes that can be used to determine the remote
    metric attributes:
    * RPC
    * DB
    * FAAS
    * Messaging
    * GraphQL - Special case, if GRAPHQL_OPERATION_TYPE is present, we use it for RemoteOperation and set RemoteService
      to GRAPHQL.

    In each case, these span attributes were selected from the OpenTelemetry trace semantic convention specifications as
     they adhere to the three following criteria:

    * Attributes are meaningfully indicative of remote service/operation names.
    * Attributes are defined in the specification to be low cardinality, usually with a low-cardinality list of values.
    * Attributes are confirmed to have low-cardinality values, based on code analysis.

    if the selected attributes are still producing the UnknownRemoteService or UnknownRemoteOperation, `net.peer.name`,
    `net.peer.port`, `net.peer.sock.addr`, `net.peer.sock.port`and 'http.url' will be used to derive the RemoteService,
    falling back to the stable `server.address`/`server.port`, `network.peer.address`/`network.peer.port` and
    `url.full`. And `http.method` (or `http.request.method`) and `http.url` (or `url.full`) will be used to derive the
    RemoteOperation.
    """
    remote_service: str = UNKNOWN_REMOTE_SERVICE
    remote_operation: str = UNKNOWN_REMOTE_OPERATION
    presigned_attribution: Optional[PresignedUrlAttribution] = None
    if is_key_present(span, AWS_REMOTE_SERVICE) or is_key_present(span, AWS_REMOTE_OPERATION):
        remote_service = _get_remote_service(span, AWS_REMOTE_SERVICE)
        remote_operation = _get_remote_operation(span, AWS_REMOTE_OPERATION)
    elif is_key_present(span, _RPC_SERVICE) or is_key_present(span, _RPC_METHOD):
        remote_service = _normalize_remote_service_name(span, _get_remote_service(span, _RPC_SERVICE))
        remote_operation = _get_remote_operation(span, _RPC_METHOD)
    elif is_db_span(span):
        remote_service = _get_remote_service(span, get_key_with_fallback(span, _DB_SYSTEM, _DB_SYSTEM_NAME))
        # Legacy db.operation / db.statement are checked before their stable replacements
        # (db.operation.name / db.query.text), so spans that carry any legacy attribute are unaffected.
        if is_key_present(span, _DB_OPERATION):
            remote_operation = _get_remote_operation(span, _DB_OPERATION)
        elif is_key_present(span, _DB_STATEMENT):
            remote_operation = _get_db_statement_remote_operation(span, _DB_STATEMENT)
        elif is_key_present(span, _DB_OPERATION_NAME):
            remote_operation = _get_remote_operation(span, _DB_OPERATION_NAME)
        else:
            remote_operation = _get_db_statement_remote_operation(span, _DB_QUERY_TEXT)
    elif is_key_present(span, _FAAS_INVOKED_NAME) or is_key_present(span, _FAAS_TRIGGER):
        remote_service = _get_remote_service(span, _FAAS_INVOKED_NAME)
        remote_operation = _get_remote_operation(span, _FAAS_TRIGGER)
    elif get_key_with_fallback(span, _MESSAGING_SYSTEM, _MESSAGING_OPERATION, _MESSAGING_OPERATION_TYPE) is not None:
        remote_service = _get_remote_service(span, _MESSAGING_SYSTEM)
        remote_operation = _get_remote_operation(
            span, get_key_with_fallback(span, _MESSAGING_OPERATION, _MESSAGING_OPERATION_TYPE)
        )
    elif is_key_present(span, _GRAPHQL_OPERATION_TYPE):
        remote_service = _GRAPHQL
        remote_operation = _get_remote_operation(span, _GRAPHQL_OPERATION_TYPE)
    elif _is_presigned_url_attribution_enabled() and not is_aws_sdk_span(span):
        # Fallback for raw HTTP calls using a presigned URL. Exclude AWS SDK spans explicitly: they
        # use the SDK attribution path even when their RPC service or method attributes are absent.
        # Parse the URL only when we reach this branch.
        presigned_attribution = PresignedUrlAttributor.attribute(span)
        if presigned_attribution is not None:
            remote_service = presigned_attribution.get_remote_service()
            remote_operation = presigned_attribution.get_remote_operation()

    # Peer service takes priority as RemoteService over everything but AWS Remote.
    if is_key_present(span, _PEER_SERVICE) and not is_key_present(span, AWS_REMOTE_SERVICE):
        remote_service = _get_remote_service(span, _PEER_SERVICE)

    # Try to derive RemoteService and RemoteOperation from the other related attributes.
    if remote_service == UNKNOWN_REMOTE_SERVICE:
        remote_service = _generate_remote_service(span)
    # When a presigned AWS URL was attributed, keep its remote operation as-is. Resolvers
    # intentionally return UnknownRemoteOperation for ambiguous calls (e.g. a bucket-level S3 GET),
    # and falling back to the generic HTTP path here would reintroduce the high-cardinality
    # "GET /<key>" operation this feature is meant to avoid.
    if remote_operation == UNKNOWN_REMOTE_OPERATION and presigned_attribution is None:
        remote_operation = _generate_remote_operation(span)

    attributes[AWS_REMOTE_SERVICE] = remote_service
    attributes[AWS_REMOTE_OPERATION] = remote_operation
    return presigned_attribution


def _get_remote_service(span: ReadableSpan, remote_service_key: str) -> str:
    remote_service: str = span.attributes.get(remote_service_key)
    if remote_service is None:
        remote_service = UNKNOWN_REMOTE_SERVICE

    return remote_service


def _get_remote_operation(span: ReadableSpan, remote_operation_key: str) -> str:
    remote_operation: str = span.attributes.get(remote_operation_key)
    if remote_operation is None:
        remote_operation = UNKNOWN_REMOTE_OPERATION

    return remote_operation


def _get_db_statement_remote_operation(span: ReadableSpan, statement_key: str) -> str:
    """
    If no db.operation attribute provided in the span,
    we use db.statement to compute a valid remote operation in a best-effort manner.
    To do this, we take the first substring of the statement
    and compare to a regex list of known SQL keywords.
    The substring length is determined by the longest known SQL keywords.
    """
    remote_operation: str = span.attributes.get(statement_key)

    if remote_operation is None:
        return UNKNOWN_REMOTE_OPERATION

    # Remove all whitespace and newline characters from the beginning of remote_operation
    # and retrieve the first MAX_KEYWORD_LENGTH characters
    remote_operation = remote_operation.lstrip()[:MAX_KEYWORD_LENGTH]
    match: Optional[Match[str]] = re.match(SQL_KEYWORD_PATTERN, remote_operation.upper())
    remote_operation = match.group(0) if match else UNKNOWN_REMOTE_OPERATION

    return remote_operation


def _normalize_remote_service_name(span: ReadableSpan, service_name: str) -> str:
    """
    If the span is an AWS SDK span, normalize the name to align with <a
    href="https://docs.aws.amazon.com/cloudcontrolapi/latest/userguide/supported-resources.html">AWS Cloud Control
    resource format</a> as much as possible. Long term, we would like to normalize service name in the upstream.

    For Bedrock, Bedrock Agent, and Bedrock Agent Runtime, we can align with AWS Cloud Control and use
    AWS::Bedrock for RemoteService. For BedrockRuntime, we are using AWS::BedrockRuntime
    as the associated remote resource (Model) is not listed in Cloud Control.
    """
    if is_aws_sdk_span(span):
        # Special handling for Lambda invoke operations
        if _is_lambda_invoke_operation(span):
            lambda_function_name = span.attributes.get(AWS_LAMBDA_FUNCTION_NAME)
            # If Lambda name is not present, use UnknownRemoteService
            # This is intentional - we want to clearly indicate when the Lambda function name
            # is missing rather than falling back to a generic service name
            return lambda_function_name if lambda_function_name else UNKNOWN_REMOTE_SERVICE

        return _AWS_SDK_SERVICE_MAPPING.get(service_name, "AWS::" + service_name)
    return service_name


def _generate_remote_service(span: ReadableSpan) -> str:
    remote_service: str = UNKNOWN_REMOTE_SERVICE
    if is_key_present(span, _NET_PEER_NAME):
        remote_service = _get_remote_service(span, _NET_PEER_NAME)
        if is_key_present(span, _NET_PEER_PORT):
            port: str = str(span.attributes.get(_NET_PEER_PORT))
            remote_service += ":" + port
    elif is_key_present(span, _NET_SOCK_PEER_ADDR):
        remote_service = _get_remote_service(span, _NET_SOCK_PEER_ADDR)
        if is_key_present(span, _NET_SOCK_PEER_PORT):
            port: str = str(span.attributes.get(_NET_SOCK_PEER_PORT))
            remote_service += ":" + port
    elif is_key_present(span, _HTTP_URL):
        remote_service = _get_remote_service_from_url(span.attributes.get(_HTTP_URL))
    # Stable semantic convention fallbacks, checked only after all the legacy attributes above.
    elif is_key_present(span, _SERVER_ADDRESS):
        remote_service = _get_remote_service(span, _SERVER_ADDRESS)
        if is_key_present(span, _SERVER_PORT):
            port: str = str(span.attributes.get(_SERVER_PORT))
            remote_service += ":" + port
    elif is_key_present(span, _NETWORK_PEER_ADDRESS):
        remote_service = _get_remote_service(span, _NETWORK_PEER_ADDRESS)
        if is_key_present(span, _NETWORK_PEER_PORT):
            port: str = str(span.attributes.get(_NETWORK_PEER_PORT))
            remote_service += ":" + port
    elif is_key_present(span, _URL_FULL):
        remote_service = _get_remote_service_from_url(span.attributes.get(_URL_FULL))
    else:
        _log_unknown_attribute(AWS_REMOTE_SERVICE, span)

    return remote_service


def _get_remote_service_from_url(http_url: Optional[str]) -> str:
    remote_service: str = UNKNOWN_REMOTE_SERVICE
    if http_url:
        url: ParseResult = urlparse(http_url)
        if url and url.netloc:
            remote_service = url.netloc

    return remote_service


def _generate_remote_operation(span: ReadableSpan) -> str:
    """
    When the remote call operation is undetermined for http use cases, will try to extract the remote operation name
    from http url string
    """
    remote_operation: str = UNKNOWN_REMOTE_OPERATION
    http_url: Optional[str] = get_attribute_with_fallback(span, _HTTP_URL, _URL_FULL)
    if http_url is not None:
        url: ParseResult = urlparse(http_url)
        remote_operation = extract_api_path_value(url.path)

    http_method: Optional[str] = get_attribute_with_fallback(span, _HTTP_METHOD, _HTTP_REQUEST_METHOD)
    if http_method is not None:
        remote_operation = http_method + " " + remote_operation

    if remote_operation == UNKNOWN_REMOTE_OPERATION:
        _log_unknown_attribute(AWS_REMOTE_OPERATION, span)

    return remote_operation


# pylint: disable=too-many-branches,too-many-statements
def _set_remote_type_and_identifier(
    span: ReadableSpan,
    attributes: BoundedAttributes,
    presigned_attribution: Optional[PresignedUrlAttribution] = None,
) -> bool:
    """
    Remote resource attributes {@link AwsAttributeKeys#AWS_REMOTE_RESOURCE_TYPE} and {@link
    AwsAttributeKeys#AWS_REMOTE_RESOURCE_IDENTIFIER} are used to store information about the resource associated with
    the remote invocation, such as S3 bucket name, etc. We should only ever set both type and identifier or neither.
    If any identifier value contains | or ^ , they will be replaced with ^| or ^^.

    AWS resources type and identifier adhere to <a
    href="https://docs.aws.amazon.com/cloudcontrolapi/latest/userguide/supported-resources.html">AWS Cloud Control
    resource format</a>.
    """
    remote_resource_type: Optional[str] = None
    remote_resource_identifier: Optional[str] = None
    cloudformation_primary_identifier: Optional[str] = None

    if is_aws_sdk_span(span):
        # Only extract the table name when _AWS_TABLE_NAMES has size equals to one
        if is_key_present(span, _AWS_TABLE_NAMES) and len(span.attributes.get(_AWS_TABLE_NAMES)) == 1:
            remote_resource_type = _NORMALIZED_DYNAMO_DB_SERVICE_NAME + "::Table"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(_AWS_TABLE_NAMES)[0])
        elif is_key_present(span, AWS_DYNAMODB_TABLE_ARN):
            remote_resource_type = _NORMALIZED_DYNAMO_DB_SERVICE_NAME + "::Table"
            remote_resource_identifier = _escape_delimiters(
                RegionalResourceArnParser.extract_dynamodb_table_name_from_arn(
                    span.attributes.get(AWS_DYNAMODB_TABLE_ARN)
                )
            )
        elif is_key_present(span, AWS_KINESIS_STREAM_NAME):
            remote_resource_type = _NORMALIZED_KINESIS_SERVICE_NAME + "::Stream"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(AWS_KINESIS_STREAM_NAME))
        elif is_key_present(span, AWS_KINESIS_STREAM_ARN):
            remote_resource_type = _NORMALIZED_KINESIS_SERVICE_NAME + "::Stream"
            remote_resource_identifier = _escape_delimiters(
                RegionalResourceArnParser.extract_kinesis_stream_name_from_arn(
                    span.attributes.get(AWS_KINESIS_STREAM_ARN)
                )
            )
        elif is_key_present(span, _AWS_BUCKET_NAME):
            remote_resource_type = _NORMALIZED_S3_SERVICE_NAME + "::Bucket"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(_AWS_BUCKET_NAME))
        elif is_key_present(span, AWS_SQS_QUEUE_NAME):
            remote_resource_type = _NORMALIZED_SQS_SERVICE_NAME + "::Queue"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(AWS_SQS_QUEUE_NAME))
            cloudformation_primary_identifier = _escape_delimiters(span.attributes.get(AWS_SQS_QUEUE_URL))
        elif is_key_present(span, AWS_SQS_QUEUE_URL):
            remote_resource_type = _NORMALIZED_SQS_SERVICE_NAME + "::Queue"
            remote_resource_identifier = _escape_delimiters(
                SqsUrlParser.get_queue_name(span.attributes.get(AWS_SQS_QUEUE_URL))
            )
            cloudformation_primary_identifier = _escape_delimiters(span.attributes.get(AWS_SQS_QUEUE_URL))
        elif is_key_present(span, AWS_BEDROCK_AGENT_ID):
            remote_resource_type = _NORMALIZED_BEDROCK_SERVICE_NAME + "::Agent"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(AWS_BEDROCK_AGENT_ID))
        elif is_key_present(span, AWS_BEDROCK_DATA_SOURCE_ID):
            remote_resource_type = _NORMALIZED_BEDROCK_SERVICE_NAME + "::DataSource"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(AWS_BEDROCK_DATA_SOURCE_ID))
            cloudformation_primary_identifier = (
                _escape_delimiters(span.attributes.get(AWS_BEDROCK_KNOWLEDGE_BASE_ID))
                + "|"
                + remote_resource_identifier
            )
        elif is_key_present(span, AWS_BEDROCK_GUARDRAIL_ID):
            remote_resource_type = _NORMALIZED_BEDROCK_SERVICE_NAME + "::Guardrail"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(AWS_BEDROCK_GUARDRAIL_ID))
            cloudformation_primary_identifier = _escape_delimiters(span.attributes.get(AWS_BEDROCK_GUARDRAIL_ARN))
        elif is_key_present(span, AWS_BEDROCK_KNOWLEDGE_BASE_ID):
            remote_resource_type = _NORMALIZED_BEDROCK_SERVICE_NAME + "::KnowledgeBase"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(AWS_BEDROCK_KNOWLEDGE_BASE_ID))
        elif is_key_present(span, GEN_AI_REQUEST_MODEL):
            remote_resource_type = _NORMALIZED_BEDROCK_SERVICE_NAME + "::Model"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(GEN_AI_REQUEST_MODEL))
        elif (
            _AWS_SDK_SERVICE_MAPPING.get(str(span.attributes.get(_RPC_SERVICE)))
            == _NORMALIZED_BEDROCK_AGENTCORE_SERVICE_NAME
        ):
            agentcore_type, agentcore_identifier, agentcore_cfn_id = (
                _get_bedrock_agentcore_resource_type_and_identifier(span)
            )
            remote_resource_type = agentcore_type
            remote_resource_identifier = _escape_delimiters(agentcore_identifier) if agentcore_identifier else None
            cloudformation_primary_identifier = _escape_delimiters(agentcore_cfn_id) if agentcore_cfn_id else None
        elif is_key_present(span, AWS_SECRETSMANAGER_SECRET_ARN):
            remote_resource_type = _NORMALIZED_SECRETSMANAGER_SERVICE_NAME + "::Secret"
            remote_resource_identifier = _escape_delimiters(
                RegionalResourceArnParser.extract_resource_name_from_arn(
                    span.attributes.get(AWS_SECRETSMANAGER_SECRET_ARN)
                )
            )
            cloudformation_primary_identifier = _escape_delimiters(span.attributes.get(AWS_SECRETSMANAGER_SECRET_ARN))
        elif is_key_present(span, AWS_SNS_TOPIC_ARN):
            remote_resource_type = _NORMALIZED_SNS_SERVICE_NAME + "::Topic"
            remote_resource_identifier = _escape_delimiters(
                RegionalResourceArnParser.extract_resource_name_from_arn(span.attributes.get(AWS_SNS_TOPIC_ARN))
            )
            cloudformation_primary_identifier = _escape_delimiters(span.attributes.get(AWS_SNS_TOPIC_ARN))
        elif is_key_present(span, AWS_STEP_FUNCTIONS_STATE_MACHINE_ARN):
            remote_resource_type = _NORMALIZED_STEPFUNCTIONS_SERVICE_NAME + "::StateMachine"
            remote_resource_identifier = _escape_delimiters(
                RegionalResourceArnParser.extract_resource_name_from_arn(
                    span.attributes.get(AWS_STEP_FUNCTIONS_STATE_MACHINE_ARN)
                )
            )
            cloudformation_primary_identifier = _escape_delimiters(
                span.attributes.get(AWS_STEP_FUNCTIONS_STATE_MACHINE_ARN)
            )
        elif is_key_present(span, AWS_STEP_FUNCTIONS_ACTIVITY_ARN):
            remote_resource_type = _NORMALIZED_STEPFUNCTIONS_SERVICE_NAME + "::Activity"
            remote_resource_identifier = _escape_delimiters(
                RegionalResourceArnParser.extract_resource_name_from_arn(
                    span.attributes.get(AWS_STEP_FUNCTIONS_ACTIVITY_ARN)
                )
            )
            cloudformation_primary_identifier = _escape_delimiters(span.attributes.get(AWS_STEP_FUNCTIONS_ACTIVITY_ARN))
        elif is_key_present(span, AWS_LAMBDA_FUNCTION_NAME):
            # For non-Invoke Lambda operations, treat Lambda as a resource,
            # see normalize_remote_service_name for more information.
            if not _is_lambda_invoke_operation(span):
                remote_resource_type = _NORMALIZED_LAMBDA_SERVICE_NAME + "::Function"
                remote_resource_identifier = _escape_delimiters(span.attributes.get(AWS_LAMBDA_FUNCTION_NAME))
                cloudformation_primary_identifier = _escape_delimiters(span.attributes.get(AWS_LAMBDA_FUNCTION_ARN))
        elif is_key_present(span, AWS_LAMBDA_RESOURCE_MAPPING_ID):
            remote_resource_type = _NORMALIZED_LAMBDA_SERVICE_NAME + "::EventSourceMapping"
            remote_resource_identifier = _escape_delimiters(span.attributes.get(AWS_LAMBDA_RESOURCE_MAPPING_ID))
    elif presigned_attribution is not None:
        remote_resource = presigned_attribution.get_remote_resource()
        if remote_resource is not None:
            remote_resource_type = remote_resource.get_type()
            remote_resource_identifier = _escape_delimiters(remote_resource.get_identifier())
    elif is_db_span(span):
        remote_resource_type = _DB_CONNECTION_STRING_TYPE
        remote_resource_identifier = _get_db_connection(span)

    # If the CFN Primary Id is still None here, that means it is not an edge case.
    # Then, we can just assign it the same value as remote_resource_identifier
    if cloudformation_primary_identifier is None:
        cloudformation_primary_identifier = remote_resource_identifier

    if (
        remote_resource_type is not None
        and remote_resource_identifier is not None
        and cloudformation_primary_identifier is not None
    ):
        attributes[AWS_REMOTE_RESOURCE_TYPE] = remote_resource_type
        attributes[AWS_REMOTE_RESOURCE_IDENTIFIER] = remote_resource_identifier
        attributes[AWS_CLOUDFORMATION_PRIMARY_IDENTIFIER] = cloudformation_primary_identifier
        return True
    return False


def _set_remote_account_id_and_region(span: ReadableSpan, attributes: BoundedAttributes) -> bool:
    arn_attributes = [
        AWS_DYNAMODB_TABLE_ARN,
        AWS_KINESIS_STREAM_ARN,
        AWS_SNS_TOPIC_ARN,
        AWS_SECRETSMANAGER_SECRET_ARN,
        AWS_STEP_FUNCTIONS_STATE_MACHINE_ARN,
        AWS_STEP_FUNCTIONS_ACTIVITY_ARN,
        AWS_BEDROCK_GUARDRAIL_ARN,
        AWS_LAMBDA_FUNCTION_ARN,
    ]
    remote_account_id: Optional[str] = None
    remote_region: Optional[str] = None

    if is_key_present(span, AWS_SQS_QUEUE_URL):
        queue_url = _escape_delimiters(span.attributes.get(AWS_SQS_QUEUE_URL))
        remote_account_id = SqsUrlParser.get_account_id(queue_url)
        remote_region = SqsUrlParser.get_region(queue_url)
    else:
        for arn_attribute in arn_attributes:
            if is_key_present(span, arn_attribute):
                arn = span.attributes.get(arn_attribute)
                remote_account_id = RegionalResourceArnParser.get_account_id(arn)
                remote_region = RegionalResourceArnParser.get_region(arn)
                break

    if remote_account_id is not None and remote_region is not None:
        attributes[AWS_REMOTE_RESOURCE_ACCOUNT_ID] = remote_account_id
        attributes[AWS_REMOTE_RESOURCE_REGION] = remote_region
        return True
    return False


def _set_remote_access_key_and_region(span: ReadableSpan, attributes: BoundedAttributes) -> None:
    if is_key_present(span, AWS_AUTH_ACCESS_KEY):
        attributes[AWS_REMOTE_RESOURCE_ACCESS_KEY] = span.attributes.get(AWS_AUTH_ACCESS_KEY)
    if is_key_present(span, AWS_AUTH_REGION):
        attributes[AWS_REMOTE_RESOURCE_REGION] = span.attributes.get(AWS_AUTH_REGION)


def _set_remote_environment(span: ReadableSpan, attributes: BoundedAttributes) -> None:
    """
    Remote environment is used to identify the environment of downstream services. Currently only
    set to "lambda:default" for Lambda Invoke operations when aws-api system is detected.
    """
    # We want to treat downstream Lambdas as a service rather than a resource because
    # Application Signals topology map gets disconnected due to conflicting Lambda Entity
    # definitions
    # Additional context can be found in
    # https://github.com/aws-observability/aws-otel-python-instrumentation/pull/319
    if _is_lambda_invoke_operation(span):
        remote_environment = os.environ.get(_LAMBDA_APPLICATION_SIGNALS_REMOTE_ENVIRONMENT, "").strip()
        if not remote_environment:
            remote_environment = "default"
        attributes[AWS_REMOTE_ENVIRONMENT] = f"lambda:{remote_environment}"


def _is_lambda_invoke_operation(span: ReadableSpan) -> bool:
    """Check if the span represents a Lambda Invoke operation."""
    if not is_aws_sdk_span(span):
        return False

    rpc_service = _get_remote_service(span, _RPC_SERVICE)
    return rpc_service == "Lambda" and span.attributes.get(_RPC_METHOD) == _LAMBDA_INVOKE_OPERATION


def _get_db_connection(span: ReadableSpan) -> None:
    """
    RemoteResourceIdentifier is populated with rule:
        ^[{db.name}|]?{address}[|{port}]?

    {db.name} is {SpanAttributes.DB_NAME}, falling back to the stable {DB_NAMESPACE}.

    {address} attribute is retrieved in priority order:
    - {SpanAttributes.SERVER_ADDRESS},
    - {SpanAttributes.NET_PEER_NAME},
    - {SpanAttributes.SERVER_SOCKET_ADDRESS},
    - {SpanAttributes.DB_CONNECTION_STRING}-Hostname,
    - {NETWORK_PEER_ADDRESS}

    {port} attribute is retrieved in priority order:
    - {SpanAttributes.SERVER_PORT},
    - {SpanAttributes.NET_PEER_PORT},
    - {SpanAttributes.SERVER_SOCKET_PORT},
    - {SpanAttributes.DB_CONNECTION_STRING}-Port,
    - {NETWORK_PEER_PORT}

    If address is not present, neither RemoteResourceType nor RemoteResourceIdentifier will be provided.
    """
    db_name: Optional[str] = get_attribute_with_fallback(span, _DB_NAME, _DB_NAMESPACE)
    db_connection: Optional[str] = None

    if is_key_present(span, _SERVER_ADDRESS):
        server_address: Optional[str] = span.attributes.get(_SERVER_ADDRESS)
        server_port: Optional[int] = span.attributes.get(_SERVER_PORT)
        db_connection = _build_db_connection(server_address, server_port)
    elif is_key_present(span, _NET_PEER_NAME):
        network_peer_address: Optional[str] = span.attributes.get(_NET_PEER_NAME)
        network_peer_port: Optional[int] = span.attributes.get(_NET_PEER_PORT)
        db_connection = _build_db_connection(network_peer_address, network_peer_port)
    elif is_key_present(span, _SERVER_SOCKET_ADDRESS):
        server_socket_address: Optional[str] = span.attributes.get(_SERVER_SOCKET_ADDRESS)
        server_socket_port: Optional[int] = span.attributes.get(_SERVER_SOCKET_PORT)
        db_connection = _build_db_connection(server_socket_address, server_socket_port)
    elif is_key_present(span, _DB_CONNECTION_STRING):
        connection_string: Optional[str] = span.attributes.get(_DB_CONNECTION_STRING)
        db_connection = _build_db_connection_string(connection_string)
    elif is_key_present(span, _NETWORK_PEER_ADDRESS):
        peer_address: Optional[str] = span.attributes.get(_NETWORK_PEER_ADDRESS)
        peer_port: Optional[int] = span.attributes.get(_NETWORK_PEER_PORT)
        db_connection = _build_db_connection(peer_address, peer_port)

    if db_connection and db_name:
        db_connection = _escape_delimiters(db_name) + "|" + db_connection

    return db_connection


def _build_db_connection(address: str, port: int) -> Optional[str]:
    return _escape_delimiters(address) + ("|" + str(port) if port else "")


def _build_db_connection_string(connection_string: str) -> Optional[str]:
    uri = urlparse(connection_string)
    address = uri.hostname
    try:
        port = uri.port
    except ValueError:
        port = None

    if address is None:
        return None

    port_str = "|" + str(port) if port is not None and port != -1 else ""
    return _escape_delimiters(address) + port_str


def _escape_delimiters(input_str: str) -> Optional[str]:
    if input_str is None:
        return None
    return input_str.replace("^", "^^").replace("|", "^|")


def _set_remote_db_user(span: ReadableSpan, attributes: BoundedAttributes) -> None:
    if is_db_span(span) and is_key_present(span, _DB_USER):
        attributes[AWS_REMOTE_DB_USER] = span.attributes.get(_DB_USER)


def _set_span_kind_for_dependency(span: ReadableSpan, attributes: BoundedAttributes) -> None:
    span_kind: str = span.kind.name
    attributes[AWS_SPAN_KIND] = span_kind


def _get_bedrock_agentcore_resource_type_and_identifier(
    span: ReadableSpan,
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Get BedrockAgentCore resource type, identifier, and CFN primary identifier based on span attributes."""
    attrs = span.attributes
    if not attrs:
        return None, None, None

    def format_resource_type(resource_type: Optional[str]) -> Optional[str]:
        return f"{_NORMALIZED_BEDROCK_AGENTCORE_SERVICE_NAME}::{resource_type}" if resource_type else None

    for handler in [
        _handle_browser_attrs,
        _handle_gateway_attrs,
        _handle_runtime_attrs,
        _handle_code_interpreter_attrs,
        _handle_identity_attrs,
        _handle_memory_attrs,
    ]:
        resource_type, resource_identifier, cfn_primary_identifier = handler(attrs)
        if resource_type:
            return format_resource_type(resource_type), resource_identifier, cfn_primary_identifier

    return None, None, None


def _handle_browser_attrs(attrs: BoundedAttributes) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """
    Handler for BedrockAgentCore Browser resources.
    Returns (resource_type, resource_identifier, cfn_primary_identifier).
    """
    browser_id = attrs.get(GEN_AI_BROWSER_ID)
    browser_arn = attrs.get(AWS_BEDROCK_AGENTCORE_BROWSER_ARN)
    if browser_id or browser_arn:
        agentcore_cfn_identifier = None
        if browser_id:
            agentcore_cfn_identifier = str(browser_id)
        elif browser_arn:
            agentcore_cfn_identifier = RegionalResourceArnParser.extract_bedrock_agentcore_resource_id_from_arn(
                str(browser_arn)
            )

        # Uses browser ID as both resource identifier and CFN primary identifier.
        # aws.browser.v1 is a managed AWS resource, custom IDs are user-defined resources.
        resource_type = "Browser" if agentcore_cfn_identifier == "aws.browser.v1" else "BrowserCustom"
        return resource_type, agentcore_cfn_identifier, agentcore_cfn_identifier
    return None, None, None


def _handle_gateway_attrs(attrs: BoundedAttributes) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """
    Handler for BedrockAgentCore Gateway resources.
    Returns (resource_type, resource_identifier, cfn_primary_identifier).
    """
    gateway_id = attrs.get(GEN_AI_GATEWAY_ID)
    gateway_arn = attrs.get(AWS_BEDROCK_AGENTCORE_GATEWAY_ARN)
    gateway_target_id = attrs.get(AWS_GATEWAY_TARGET_ID)

    if gateway_target_id:
        if gateway_id:
            agentcore_cfn_identifier = str(gateway_id)
        elif gateway_arn:
            agentcore_cfn_identifier = RegionalResourceArnParser.extract_bedrock_agentcore_resource_id_from_arn(
                str(gateway_arn)
            )
        else:
            agentcore_cfn_identifier = str(gateway_target_id)

        # GatewayTarget contains two primary identifiers: gateway ID and gateway target ID.
        # Uses gateway ID and/or gateway target ID as both resource identifier and CFN primary identifier.
        # If gateway ID exists or can be extracted from ARN, use it as CFN primary identifier,
        # otherwise use target ID.
        return "GatewayTarget", agentcore_cfn_identifier, agentcore_cfn_identifier

    if gateway_arn or gateway_id:
        agentcore_cfn_identifier = None
        if gateway_id:
            agentcore_cfn_identifier = str(gateway_id)
        elif gateway_arn:
            agentcore_cfn_identifier = RegionalResourceArnParser.extract_bedrock_agentcore_resource_id_from_arn(
                str(gateway_arn)
            )

        # Uses gateway ID as both resource identifier and CFN primary identifier.
        # If gateway ID is not available, extract it from the gateway ARN.
        return "Gateway", agentcore_cfn_identifier, agentcore_cfn_identifier

    return None, None, None


def _handle_runtime_attrs(attrs: BoundedAttributes) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """
    Handler for BedrockAgentCore Runtime resources.
    Returns (resource_type, resource_identifier, cfn_primary_identifier).
    """
    runtime_id = attrs.get(GEN_AI_RUNTIME_ID)
    runtime_arn = attrs.get(AWS_BEDROCK_AGENTCORE_RUNTIME_ARN)
    runtime_endpoint_arn = attrs.get(AWS_BEDROCK_AGENTCORE_RUNTIME_ENDPOINT_ARN)

    if runtime_endpoint_arn:
        agentcore_cfn_identifier = RegionalResourceArnParser.extract_bedrock_agentcore_resource_id_from_arn(
            str(runtime_endpoint_arn)
        )

        # Uses extracted ID as resource identifier and full ARN as CFN primary identifier.
        return "RuntimeEndpoint", agentcore_cfn_identifier, str(runtime_endpoint_arn)

    if runtime_arn or runtime_id:
        agentcore_cfn_identifier = None
        if runtime_id:
            agentcore_cfn_identifier = str(runtime_id)
        elif runtime_arn:
            agentcore_cfn_identifier = RegionalResourceArnParser.extract_bedrock_agentcore_resource_id_from_arn(
                str(runtime_arn)
            )

        # Uses runtime ID as both resource identifier and CFN primary identifier.
        # If runtime ID is not available, extract it from the runtime ARN.
        return "Runtime", agentcore_cfn_identifier, agentcore_cfn_identifier

    return None, None, None


def _handle_code_interpreter_attrs(attrs: BoundedAttributes) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """
    Handler for BedrockAgentCore CodeInterpreter resources.
    Returns (resource_type, resource_identifier, cfn_primary_identifier).
    """
    code_interpreter_id = attrs.get(GEN_AI_CODE_INTERPRETER_ID)
    code_interpreter_arn = attrs.get(AWS_BEDROCK_AGENTCORE_CODE_INTERPRETER_ARN)

    if code_interpreter_id or code_interpreter_arn:
        agentcore_cfn_identifier = None
        if code_interpreter_id:
            agentcore_cfn_identifier = str(code_interpreter_id)
        elif code_interpreter_arn:
            agentcore_cfn_identifier = RegionalResourceArnParser.extract_bedrock_agentcore_resource_id_from_arn(
                str(code_interpreter_arn)
            )

        # Uses code interpreter ID as both resource identifier and CFN primary identifier.
        # aws.codeinterpreter.v1 is a managed AWS resource, custom IDs are user-defined resources.
        resource_type = (
            "CodeInterpreter" if agentcore_cfn_identifier == "aws.codeinterpreter.v1" else "CodeInterpreterCustom"
        )
        return resource_type, agentcore_cfn_identifier, agentcore_cfn_identifier

    return None, None, None


def _handle_identity_attrs(attrs: BoundedAttributes) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """
    Handler for BedrockAgentCore Identity resources.
    """
    credentials_provider = attrs.get(AWS_AUTH_CREDENTIAL_PROVIDER)
    rpc_method = attrs.get(_RPC_METHOD)

    if credentials_provider and rpc_method:
        credentials_provider_str = str(credentials_provider)
        rpc_method_str = str(rpc_method).lower()
        resource_type = None

        # Determine the credential provider type from the RPC method.
        # The credential provider can be either an ARN or a name. While ARNs contain
        # type information, names do not, so we infer the type from the API operation.
        if "apikey" in rpc_method_str:
            resource_type = "APIKeyCredentialProvider"
        elif "oauth2" in rpc_method_str:
            resource_type = "OAuth2CredentialProvider"

        if resource_type:
            # CFN identifier is the credentials provider name.
            # If the credentials provider is an ARN, we extract the name from the ARN.
            agentcore_cfn_identifier = (
                RegionalResourceArnParser.extract_bedrock_agentcore_resource_id_from_arn(credentials_provider_str)
                or credentials_provider_str
            )

            # Uses credential name as both resource identifier and CFN primary identifier.
            return resource_type, agentcore_cfn_identifier, agentcore_cfn_identifier

    return None, None, None


def _handle_memory_attrs(attrs: BoundedAttributes) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """
    Handler for BedrockAgentCore Memory resources.
    Returns (resource_type, resource_identifier, cfn_primary_identifier).
    """
    memory_id = attrs.get(GEN_AI_MEMORY_ID)
    memory_arn = attrs.get(AWS_BEDROCK_AGENTCORE_MEMORY_ARN)

    if memory_id or memory_arn:
        agentcore_cfn_identifier = None
        agentcore_cfn_primary_identifier = None
        if memory_id:
            agentcore_cfn_identifier = str(memory_id)
        if memory_arn:
            agentcore_cfn_identifier = (
                agentcore_cfn_identifier
                or RegionalResourceArnParser.extract_bedrock_agentcore_resource_id_from_arn(str(memory_arn))
            )
            agentcore_cfn_primary_identifier = str(memory_arn)

        # Uses memory ID as resource identifier and ARN as CFN primary identifier when available.
        # If memory ID is not available, extract it from the memory ARN.
        return "Memory", agentcore_cfn_identifier, agentcore_cfn_primary_identifier

    return None, None, None


def _log_unknown_attribute(attribute_key: str, span: ReadableSpan) -> None:
    message: str = "No valid %s value found for %s span %s"
    if _logger.isEnabledFor(DEBUG):
        _logger.log(DEBUG, message, attribute_key, span.kind.name, str(span.context.span_id))
