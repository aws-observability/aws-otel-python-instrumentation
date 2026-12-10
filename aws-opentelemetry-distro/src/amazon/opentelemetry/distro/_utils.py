# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import os
import re
from importlib.metadata import PackageNotFoundError, version
from logging import Logger, getLogger
from typing import Optional

from packaging.requirements import Requirement

_logger: Logger = getLogger(__name__)

AGENT_OBSERVABILITY_ENABLED = "AGENT_OBSERVABILITY_ENABLED"
OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS = "OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS"
# Gates whether this distro installs the OTel ``LoggingHandler`` on the root logger (see
# ``_init_logging``). opentelemetry-sdk exported this name as
# ``_OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED`` until it dropped its own logging handler in
# 1.46.0, so we now own the constant. The spelling must stay as-is: opentelemetry-instrumentation-logging
# reads the same variable to decide whether to skip its handler, which is what keeps logs from being
# emitted twice when both are active.
OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED = "OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED"
AWS_GENAI_CONTENT_EXTRACTION_OPT_OUT = "AWS_GENAI_CONTENT_EXTRACTION_OPT_OUT"
AWS_EXECUTION_ENV = "AWS_EXECUTION_ENV"
AGENTCORE_RUNTIME_EXECUTION_ENV = "AWS_BedrockAgentCore_Runtime"

# Region prefix -> DNS suffix for every AWS partition that does not use "amazonaws.com".
# Mirrors the "dnsSuffix" values in botocore's partitions.json. Regions that match none of
# these prefixes (commercial and GovCloud) use "amazonaws.com".
_AWS_COMMERCIAL_DNS_SUFFIX = "amazonaws.com"
_AWS_PARTITION_DNS_SUFFIXES = (
    ("cn-", "amazonaws.com.cn"),  # aws-cn
    ("eusc-", "amazonaws.eu"),  # aws-eusc (European Sovereign Cloud)
    ("us-iso-", "c2s.ic.gov"),  # aws-iso
    ("us-isob-", "sc2s.sgov.gov"),  # aws-iso-b
    ("eu-isoe-", "cloud.adc-e.uk"),  # aws-iso-e
    ("us-isof-", "csp.hci.ic.gov"),  # aws-iso-f
)

# Regex alternation matching the DNS suffix of any AWS partition. Used to recognize AWS OTLP
# endpoints regardless of partition.
AWS_DNS_SUFFIX_PATTERN = (
    "(?:"
    + "|".join(
        re.escape(suffix) for suffix in [_AWS_COMMERCIAL_DNS_SUFFIX] + [s for _, s in _AWS_PARTITION_DNS_SUFFIXES]
    )
    + ")"
)


def get_aws_dns_suffix(region: str) -> str:
    """Return the AWS DNS suffix for the partition that owns the given region."""
    for prefix, suffix in _AWS_PARTITION_DNS_SUFFIXES:
        if region.startswith(prefix):
            return suffix
    return _AWS_COMMERCIAL_DNS_SUFFIX


def get_env(name: str, fallback_name: str, default: Optional[str] = None) -> Optional[str]:
    """Get an environment variable, falling back to another name when unset."""
    return os.environ.get(name, os.environ.get(fallback_name, default))


def is_installed(req: str) -> bool:
    """Is the given required package installed?"""
    req = Requirement(req)

    try:
        dist_version = version(req.name)
    except PackageNotFoundError as exc:
        _logger.debug("Skipping instrumentation patch: package %s, exception: %s", req, exc)
        return False

    if not list(req.specifier.filter([dist_version])):
        _logger.debug(
            "instrumentation for package %s is available but version %s is installed. Skipping.",
            req,
            dist_version,
        )
        return False
    return True


def is_agent_observability_enabled() -> bool:
    """Is the Agentic AI monitoring flag set to true?"""
    return os.environ.get(AGENT_OBSERVABILITY_ENABLED, "false").lower() == "true"


def is_lambda_environment() -> bool:
    """Is the process running in an AWS Lambda environment?"""
    return "AWS_LAMBDA_FUNCTION_NAME" in os.environ


def is_agentcore_runtime_environment() -> bool:
    """Is the process running in Amazon Bedrock AgentCore Runtime?"""
    return os.environ.get(AWS_EXECUTION_ENV) == AGENTCORE_RUNTIME_EXECUTION_ENV


def is_genai_content_extraction_opted_out() -> bool:
    """Has the user opted out of GenAI content extraction from spans?"""
    return os.environ.get(AWS_GENAI_CONTENT_EXTRACTION_OPT_OUT, "false").lower() == "true"


def should_add_application_signals_dimensions() -> bool:
    """Should Service and Environment Application Signals dimensions be added to EMF logs?"""
    return os.environ.get(OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS, "true").lower() == "true"


IS_BOTOCORE_INSTALLED: bool = is_installed("botocore")
# The 'bytecode' package is an optional dependency (the 'debugger' extra), installed only on
# Python 3.10-3.11. Dynamic Instrumentation's bytecode-injection engine guards on this flag.
IS_BYTECODE_INSTALLED: bool = is_installed("bytecode")


def get_aws_session():
    """
    Returns a botocore session only if botocore is installed, otherwise None.
    If AWS Region is defined in `AWS_REGION` or `AWS_DEFAULT_REGION` environment variables,
    then the region is set in the botocore session before returning.

    We do this to prevent runtime errors for ADOT customers that do not need
    any features that require botocore.
    """
    if IS_BOTOCORE_INSTALLED:
        # pylint: disable=import-outside-toplevel
        from botocore.session import Session

        session = Session()
        # Botocore only looks up AWS_DEFAULT_REGION when creating a session/client
        # See: https://docs.aws.amazon.com/sdkref/latest/guide/feature-region.html#feature-region-sdk-compat
        region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
        if region:
            session.set_config_variable("region", region)
        return session
    return None


def get_aws_region() -> Optional[str]:
    """Get AWS region from environment or botocore session.

    Returns the AWS region in the following priority order:
    1. AWS_REGION environment variable
    2. AWS_DEFAULT_REGION environment variable
    3. botocore session's region (if botocore is available)
    4. None if no region can be determined
    """
    botocore_session = get_aws_session()
    return botocore_session.get_config_variable("region") if botocore_session else None


def is_account_id(input_str: str) -> bool:
    return input_str is not None and input_str.isdigit()
