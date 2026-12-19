# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

# flake8: noqa: E402
# pylint: disable=wrong-import-position
# ========================================================================
# Apply the Gevent's patching as the very first step in the distro.
# IMPORTANT: Do not put any imports before the following 2 lines.
# Read the comments in the _gevent_patches.py for details.
from amazon.opentelemetry.distro.patches._gevent_patches import apply_gevent_monkey_patch

apply_gevent_monkey_patch()
# ========================================================================

# Version compatibility check: opentelemetry-api and opentelemetry-sdk are expected to share the same
# minor version. A mismatch does not always cause problems, but may lead to unexpected errors if one
# package references symbols introduced in a newer version of the other.
import logging as _logging
from importlib.metadata import requires as _get_requires
from importlib.metadata import version as _get_version

_compat_logger = _logging.getLogger(__name__)

_PACKAGES_TO_CHECK = ("opentelemetry-api", "opentelemetry-sdk")


def _check_otel_version_compatibility():
    """Check that installed opentelemetry-api/sdk versions match what the distro expects.

    This is a best-effort check: it logs a warning on mismatch but never raises.
    """
    try:
        expected_versions = {}
        distro_requires = _get_requires("aws-opentelemetry-distro") or []
        for req_str in distro_requires:
            for pkg_name in _PACKAGES_TO_CHECK:
                if req_str.startswith(pkg_name) and len(req_str) > len(pkg_name):
                    next_char = req_str[len(pkg_name)]
                    if next_char not in ("-", "_") and "==" in req_str:
                        expected_versions[pkg_name] = req_str.split("==")[1].strip().split(";")[0].strip()
                        break
            if len(expected_versions) == len(_PACKAGES_TO_CHECK):
                break

        mismatched = []
        for pkg, expected in expected_versions.items():
            installed = _get_version(pkg)
            if installed != expected:
                mismatched.append((pkg, installed, expected))

        if mismatched:
            _compat_logger.warning(
                "OpenTelemetry package version mismatch: %s. "
                "AWS OpenTelemetry Distro expects %s, which may cause unexpected errors.",
                ", ".join(f"{p}=={inst}" for p, inst, _ in mismatched),
                ", ".join(f"{p}=={exp}" for p, _, exp in mismatched),
            )
    except Exception:  # noqa: BLE001  # pylint: disable=broad-exception-caught
        pass  # Best-effort check; don't block startup if metadata is unavailable


_check_otel_version_compatibility()

import importlib
import os
import sys
from logging import ERROR, Logger, getLogger

from amazon.opentelemetry.distro._utils import (
    OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS,
    get_aws_dns_suffix,
    get_aws_region,
    get_env,
    is_agent_observability_enabled,
    is_agentcore_runtime_environment,
    is_installed,
    is_lambda_environment,
)
from amazon.opentelemetry.distro.aws_opentelemetry_configurator import (
    APPLICATION_SIGNALS_ENABLED_CONFIG,
    _is_application_signals_enabled,
    is_cloudwatch_span_metrics_registered,
)
from amazon.opentelemetry.distro.cloudwatch_apm_mode import CloudWatchApmMode, resolve_apm_mode
from amazon.opentelemetry.distro.debugger.debugger import initialize_debugger
from amazon.opentelemetry.distro.patches._instrumentation_patch import apply_instrumentation_patches
from opentelemetry import propagate
from opentelemetry.distro import OpenTelemetryDistro
from opentelemetry.environment_variables import (
    OTEL_LOGS_EXPORTER,
    OTEL_METRICS_EXPORTER,
    OTEL_PROPAGATORS,
    OTEL_PYTHON_ID_GENERATOR,
    OTEL_TRACES_EXPORTER,
)
from opentelemetry.instrumentation.auto_instrumentation import _load
from opentelemetry.instrumentation.environment_variables import OTEL_PYTHON_DISABLED_INSTRUMENTATIONS
from opentelemetry.instrumentation.logging import LEVELS
from opentelemetry.instrumentation.logging.environment_variables import (
    OTEL_PYTHON_LOG_CORRELATION,
    OTEL_PYTHON_LOG_LEVEL,
)
from opentelemetry.sdk.environment_variables import (
    _OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED as OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED,
)
from opentelemetry.sdk.environment_variables import (
    OTEL_EXPORTER_OTLP_ENDPOINT,
    OTEL_EXPORTER_OTLP_LOGS_ENDPOINT,
    OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION,
    OTEL_EXPORTER_OTLP_METRICS_ENDPOINT,
    OTEL_EXPORTER_OTLP_METRICS_PROTOCOL,
    OTEL_EXPORTER_OTLP_PROTOCOL,
    OTEL_EXPORTER_OTLP_TRACES_ENDPOINT,
    OTEL_EXPORTER_OTLP_TRACES_PROTOCOL,
)
from opentelemetry.trace import get_tracer_provider
from opentelemetry.util._importlib_metadata import EntryPoint, entry_points

_logger: Logger = getLogger(__name__)
# Suppress configurator warnings from auto-instrumentation
_load._logger.setLevel(LEVELS.get(os.environ.get(OTEL_PYTHON_LOG_LEVEL, "error").lower(), ERROR))


# Controls AWS native agentic instrumentors when AGENT_OBSERVABILITY_ENABLED=true.
# This switch only governs the aws_* side; third-party instrumentors are never disabled
# by ADOT — uninstall them or use OTEL_PYTHON_DISABLED_INSTRUMENTATIONS to opt out.
# Values:
#   "auto" (default, also when unset): load aws_* unless a same-library third-party is registered.
#   "enabled" : load all aws_* unconditionally.
#   "disabled": skip all aws_*.
AWS_GENAI_INSTRUMENTATION = "AWS_GENAI_INSTRUMENTATION"
# Legacy: use AWS_GENAI_INSTRUMENTATION.
AWS_AGENTIC_INSTRUMENTATION = "AWS_AGENTIC_INSTRUMENTATION"

# CLOUDWATCH_APM_MODE=dual|v2 defaults: the CloudWatch agent's OTLP/HTTP receiver.
DEFAULT_SPAN_METRICS_ENDPOINT = "http://localhost:4318/v1/metrics"
DEFAULT_V2_TRACES_ENDPOINT = "http://localhost:4318/v1/traces"
_HTTP_PROTOBUF = "http/protobuf"
# Module of the standalone CloudWatch plugin's span metrics instrumentor (cloudwatch-plugin-otel).
_CLOUDWATCH_PLUGIN_SPAN_METRICS_MODULE = "plugins.opentelemetry.cloudwatch.span_metrics"

# Maps third-party instrumentor entry point names to their AWS native equivalents.
# Used for mutual exclusion: only one side instruments each library at a time.
_THIRDPARTY_TO_AWS_NATIVE = {
    "crewai": "aws_crewai",
    "langchain": "aws_langchain",
    "llama-index": "aws_llama-index",
    "llama_index": "aws_llama-index",
    "mcp": "aws_mcp",
    "openai_agents": "aws_openai_agents",
}


class AwsOpenTelemetryDistro(OpenTelemetryDistro):
    def _configure(self, **kwargs):
        """Sets up default environment variables and apply patches

        Set default OTEL_EXPORTER_OTLP_PROTOCOL to be HTTP. This must be run before super(), which attempts to set the
        default to gRPC. If we run afterwards, we don't know if the default was set by base OpenTelemetryDistro or if it
        was set by the user. We are setting to HTTP as gRPC does not work out of the box for the vended docker image,
        due to gRPC having a strict dependency on the Python version the artifact was built for (OTEL observed this:
        https://github.com/open-telemetry/opentelemetry-operator/blob/461ba68e80e8ac6bf2603eb353547cd026119ed2/autoinstrumentation/python/requirements.txt#L2-L3)

        Also sets default OTEL_PROPAGATORS, OTEL_PYTHON_ID_GENERATOR, and
        OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION to ensure good compatibility with X-Ray and Application
        Signals.

        Also applies patches to upstream instrumentation - usually these are stopgap measures until we can contribute
        long-term changes to upstream.

        kwargs:
            apply_patches: bool - apply patches to upstream instrumentation. Default is True.

        TODO:
         1. OTLPMetricExporterMixin is using hard coded histogram_aggregation_type, which reads
            OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION environment variable. Need to work with upstream to
            make it to be configurable.
        """

        # Issue: https://github.com/open-telemetry/opentelemetry-python-contrib/issues/2495
        # mimicking what is done here: https://tinyurl.com/54mvzmte
        # For handling applications like django running in containers, we are setting the current working directory
        # to the sys.path for the django application to find its executables.
        #
        # Note that we are updating the sys.path and not the PYTHONPATH env var, because once sys.path is
        # loaded upon process start, it doesn't refresh from the PYTHONPATH value.
        #
        # To be removed once the issue has been fixed in https://github.com/open-telemetry/opentelemetry-python-contrib
        cwd_path = os.getcwd()
        _logger.debug("Current working directory path: %s", cwd_path)
        if cwd_path not in sys.path:
            sys.path.insert(0, cwd_path)

        # Check if Django is installed and determine if Django instrumentation should be enabled
        if is_installed("django"):
            # Django instrumentation is allowed when DJANGO_SETTINGS_MODULE is set
            if not os.getenv("DJANGO_SETTINGS_MODULE"):
                # DJANGO_SETTINGS_MODULE is not set, disable Django instrumentation
                disabled_instrumentations = os.getenv(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "")
                os.environ[OTEL_PYTHON_DISABLED_INSTRUMENTATIONS] = disabled_instrumentations + ",django"
                _logger.warning(
                    "Django is installed but DJANGO_SETTINGS_MODULE is not set. Disabling django instrumentation."
                )
            else:
                _logger.debug(
                    "Django instrumentation enabled: DJANGO_SETTINGS_MODULE=%s", os.getenv("DJANGO_SETTINGS_MODULE")
                )

        os.environ.setdefault(OTEL_EXPORTER_OTLP_PROTOCOL, "http/protobuf")

        if os.environ.get(OTEL_PROPAGATORS, None) is None:
            # xray is set after baggage in case xray propagator depends on the result of the baggage header extraction.
            os.environ.setdefault(OTEL_PROPAGATORS, "baggage,xray,tracecontext")
            # Issue: https://github.com/open-telemetry/opentelemetry-python/issues/4679
            # We need to explicitly reload the opentelemetry.propagate module here
            # because this module initializes the default propagators when it loads very early in the chain.
            # Without reloading the OTEL_PROPAGATOR config from this distro won't take any effect.
            # It's a hack from our end until OpenTelemetry fixes this behavior for distros to
            # override the default propagators.
            importlib.reload(propagate)

        if is_agentcore_runtime_environment():
            # AgentCore Runtime can start sessions from a memory snapshot, which repeats the state of Python's
            # `random` module in every session. Read IDs from the OS instead, so sessions don't repeat IDs.
            os.environ.setdefault(OTEL_PYTHON_ID_GENERATOR, "snapshot_safe")
        else:
            os.environ.setdefault(OTEL_PYTHON_ID_GENERATOR, "xray")
        os.environ.setdefault(
            OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION, "base2_exponential_bucket_histogram"
        )

        if is_agent_observability_enabled():
            os.environ.setdefault(OTEL_TRACES_EXPORTER, "otlp")
            os.environ.setdefault(OTEL_LOGS_EXPORTER, "otlp")
            os.environ.setdefault(OTEL_METRICS_EXPORTER, "awsemf")
            os.environ.setdefault("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "true")

            region = get_aws_region()
            if not os.environ.get(OTEL_EXPORTER_OTLP_ENDPOINT):
                if region:
                    endpoint_suffix = get_aws_dns_suffix(region)
                    os.environ.setdefault(
                        OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, f"https://xray.{region}.{endpoint_suffix}/v1/traces"
                    )
                    os.environ.setdefault(
                        OTEL_EXPORTER_OTLP_LOGS_ENDPOINT, f"https://logs.{region}.{endpoint_suffix}/v1/logs"
                    )
                else:
                    _logger.warning(
                        "AWS region could not be determined. OTLP endpoints will not be automatically configured. "
                        "Please set AWS_REGION environment variable or configure OTLP endpoints manually."
                    )

            os.environ.setdefault(
                OTEL_PYTHON_DISABLED_INSTRUMENTATIONS,
                "http,sqlalchemy,psycopg2,pymysql,sqlite3,aiopg,asyncpg,mysql_connector,"
                "urllib3,requests,system_metrics,google-genai,jinja2",
            )
            os.environ.setdefault(OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED, "true")
            os.environ.setdefault(OTEL_PYTHON_LOG_CORRELATION, "true")
            os.environ.setdefault(APPLICATION_SIGNALS_ENABLED_CONFIG, "false")
            os.environ.setdefault(OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS, "false")
            os.environ.setdefault("CREWAI_DISABLE_TELEMETRY", "true")

        # After the other distro defaults (agent observability included), which take precedence over the mode defaults.
        _set_apm_mode_defaults()

        super(AwsOpenTelemetryDistro, self)._configure()

        if kwargs.get("apply_patches", True):
            apply_instrumentation_patches()

        # Attempt debugger initialization; no-op unless the user opts in via
        # OTEL_AWS_DYNAMIC_INSTRUMENTATION_ENABLED=true.
        AwsOpenTelemetryDistro._initialize_debugger()

    @staticmethod
    def _initialize_debugger():
        """Initialize debugger with the configured tracer provider."""
        try:
            tracer_provider = get_tracer_provider()
            initialize_debugger(tracer_provider)
        except Exception as exception:  # pylint: disable=broad-exception-caught
            _logger.debug("Debugger initialization skipped: %s", exception)

    def load_instrumentor(self, entry_point: EntryPoint, **kwargs):
        """Skip AWS native agentic instrumentors that should not load.

        When agent observability is enabled:
        - AWS_GENAI_INSTRUMENTATION or AWS_AGENTIC_INSTRUMENTATION
          (auto/enabled/disabled) governs the aws_* side only. Third-party
          instrumentors are never touched here.
        """
        if _is_cloudwatch_plugin_span_metrics(entry_point) and is_cloudwatch_span_metrics_registered():
            _logger.info(
                "Skipping the %s instrumentor of cloudwatch-plugin-otel: ADOT registers the CloudWatch plugin span "
                "metrics itself (CLOUDWATCH_APM_MODE), so span metrics are produced once.",
                entry_point.name,
            )
            return
        if is_agent_observability_enabled() and self._should_skip_instrumentor(entry_point):
            return
        super().load_instrumentor(entry_point, **kwargs)

    @staticmethod
    def _should_skip_instrumentor(entry_point):
        is_native = entry_point.name in _THIRDPARTY_TO_AWS_NATIVE.values()
        if not is_native:
            return False

        mode_variable = (
            AWS_GENAI_INSTRUMENTATION if AWS_GENAI_INSTRUMENTATION in os.environ else AWS_AGENTIC_INSTRUMENTATION
        )
        raw_mode = get_env(AWS_GENAI_INSTRUMENTATION, AWS_AGENTIC_INSTRUMENTATION, "auto")
        mode = raw_mode.lower()
        if mode not in ("auto", "enabled", "disabled"):
            _logger.warning(
                "Unknown %s=%r — falling back to 'auto'. Valid values: auto, enabled, disabled.",
                mode_variable,
                raw_mode,
            )
            mode = "auto"

        if mode == "enabled":
            return False
        if mode == "disabled":
            _logger.debug("Skipping %s: %s=disabled", entry_point.name, mode_variable)
            return True

        # mode == "auto": skip the native side if a same-library third-party is registered.
        third_party_names = {ep.name for ep in entry_points(group="opentelemetry_instrumentor")}
        for tp_name, aws_name in _THIRDPARTY_TO_AWS_NATIVE.items():
            if entry_point.name == aws_name and tp_name in third_party_names:
                _logger.debug("Skipping %s: third-party %s is registered", aws_name, tp_name)
                return True
        return False


def _is_cloudwatch_plugin_span_metrics(entry_point: EntryPoint) -> bool:
    module = (getattr(entry_point, "value", None) or "").split(":", 1)[0].strip()
    return module == _CLOUDWATCH_PLUGIN_SPAN_METRICS_MODULE or module.startswith(
        _CLOUDWATCH_PLUGIN_SPAN_METRICS_MODULE + "."
    )


def _env_value(name: str):
    """The stripped value of an environment variable, or None when it is unset or empty (empty counts as unset)."""
    value = os.environ.get(name, "").strip()
    return value or None


def _set_apm_mode_defaults() -> None:
    """Defaults for CLOUDWATCH_APM_MODE=dual and v2, with Application Signals enabled outside AWS Lambda.

    Span metrics are exported by the standard OTLP metrics exporter to the CloudWatch agent (:4318), and in v2 traces
    go to the agent's OTLP endpoint (:4318) as well. Each default is only set when the customer left it, and its
    generic OTEL_EXPORTER_OTLP_* fallback, unset or empty; a value the customer set always wins. v1 sets nothing."""
    if not _is_application_signals_enabled() or is_lambda_environment():
        return
    mode = resolve_apm_mode()
    if not mode.emits_span_metrics:
        return

    if _env_value(OTEL_METRICS_EXPORTER) is None:
        os.environ[OTEL_METRICS_EXPORTER] = "otlp"

    metrics_protocol = _env_value(OTEL_EXPORTER_OTLP_METRICS_PROTOCOL) or _env_value(OTEL_EXPORTER_OTLP_PROTOCOL)
    if metrics_protocol is None:
        metrics_protocol = _HTTP_PROTOBUF
        os.environ[OTEL_EXPORTER_OTLP_METRICS_PROTOCOL] = metrics_protocol
    # The :4318 default is an OTLP/HTTP endpoint; with a customer-chosen gRPC protocol the exporter's own default
    # endpoint applies instead.
    if (
        metrics_protocol == _HTTP_PROTOBUF
        and _env_value(OTEL_EXPORTER_OTLP_METRICS_ENDPOINT) is None
        and _env_value(OTEL_EXPORTER_OTLP_ENDPOINT) is None
    ):
        os.environ[OTEL_EXPORTER_OTLP_METRICS_ENDPOINT] = DEFAULT_SPAN_METRICS_ENDPOINT

    if mode is CloudWatchApmMode.V2:
        traces_protocol = (
            _env_value(OTEL_EXPORTER_OTLP_TRACES_PROTOCOL) or _env_value(OTEL_EXPORTER_OTLP_PROTOCOL) or _HTTP_PROTOBUF
        )
        if (
            traces_protocol == _HTTP_PROTOBUF
            and _env_value(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT) is None
            and _env_value(OTEL_EXPORTER_OTLP_ENDPOINT) is None
        ):
            os.environ[OTEL_EXPORTER_OTLP_TRACES_ENDPOINT] = DEFAULT_V2_TRACES_ENDPOINT
