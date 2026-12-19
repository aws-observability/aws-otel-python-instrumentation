# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import importlib
import logging
import os
import sys
from importlib.metadata import PackageNotFoundError, version
from unittest import TestCase
from unittest.mock import MagicMock, patch

from amazon.opentelemetry.distro.aws_opentelemetry_configurator import APPLICATION_SIGNALS_ENABLED_CONFIG
from amazon.opentelemetry.distro.aws_opentelemetry_distro import (
    AWS_AGENTIC_INSTRUMENTATION,
    AWS_GENAI_INSTRUMENTATION,
    AwsOpenTelemetryDistro,
)
from amazon.opentelemetry.distro.instrumentation.crewai import CrewAIInstrumentor
from amazon.opentelemetry.distro.instrumentation.langchain import LangChainInstrumentor
from amazon.opentelemetry.distro.instrumentation.llama_index import LlamaIndexInstrumentor
from amazon.opentelemetry.distro.instrumentation.mcp import McpInstrumentor
from amazon.opentelemetry.distro.instrumentation.openai_agents import OpenAIAgentsInstrumentor
from opentelemetry import propagate
from opentelemetry.distro import OpenTelemetryDistro
from opentelemetry.environment_variables import (
    OTEL_LOGS_EXPORTER,
    OTEL_METRICS_EXPORTER,
    OTEL_PROPAGATORS,
    OTEL_PYTHON_ID_GENERATOR,
    OTEL_TRACES_EXPORTER,
)
from opentelemetry.instrumentation.dependencies import DependencyConflictError
from opentelemetry.instrumentation.environment_variables import OTEL_PYTHON_DISABLED_INSTRUMENTATIONS
from opentelemetry.propagators.composite import CompositePropagator
from opentelemetry.sdk.environment_variables import (
    _OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED as OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED,
)
from opentelemetry.sdk.environment_variables import (
    OTEL_EXPORTER_OTLP_ENDPOINT,
    OTEL_EXPORTER_OTLP_LOGS_ENDPOINT,
    OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION,
    OTEL_EXPORTER_OTLP_METRICS_ENDPOINT,
    OTEL_EXPORTER_OTLP_PROTOCOL,
    OTEL_EXPORTER_OTLP_TRACES_ENDPOINT,
)


class TestAwsOpenTelemetryDistro(TestCase):
    def setUp(self):
        # Store original env vars if they exist
        self.env_vars_to_restore = {}
        self.env_vars_to_check = [
            OTEL_EXPORTER_OTLP_PROTOCOL,
            OTEL_PROPAGATORS,
            OTEL_PYTHON_ID_GENERATOR,
            OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION,
            "AGENT_OBSERVABILITY_ENABLED",
            OTEL_TRACES_EXPORTER,
            OTEL_LOGS_EXPORTER,
            OTEL_METRICS_EXPORTER,
            "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT",
            OTEL_EXPORTER_OTLP_TRACES_ENDPOINT,
            OTEL_EXPORTER_OTLP_LOGS_ENDPOINT,
            OTEL_PYTHON_DISABLED_INSTRUMENTATIONS,
            OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED,
            APPLICATION_SIGNALS_ENABLED_CONFIG,
            "OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS",
            "DJANGO_SETTINGS_MODULE",
            OTEL_EXPORTER_OTLP_ENDPOINT,
            OTEL_EXPORTER_OTLP_METRICS_ENDPOINT,
            AWS_GENAI_INSTRUMENTATION,
            AWS_AGENTIC_INSTRUMENTATION,
            "CREWAI_DISABLE_TELEMETRY",
            "AWS_EXECUTION_ENV",
        ]

        # First, save all current values
        for var in self.env_vars_to_check:
            if var in os.environ:
                self.env_vars_to_restore[var] = os.environ[var]

        # Then clear ALL of them to ensure clean state
        for var in self.env_vars_to_check:
            if var in os.environ:
                del os.environ[var]

        # Preserve the original sys.path
        self.original_sys_path = sys.path.copy()

    def tearDown(self):
        # Clear all env vars first
        for var in self.env_vars_to_check:
            if var in os.environ:
                del os.environ[var]

        # Then restore original values
        for var, value in self.env_vars_to_restore.items():
            os.environ[var] = value

        # Restore the original sys.path
        sys.path[:] = self.original_sys_path

    def test_package_available(self):
        try:
            version("aws-opentelemetry-distro")
        except PackageNotFoundError:
            self.fail("aws-opentelemetry-distro not installed")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_sets_default_values(self, mock_super_configure, mock_apply_patches):
        """Test that _configure sets default environment variables"""
        distro = AwsOpenTelemetryDistro()
        distro._configure(apply_patches=True)

        # Check that default values are set
        self.assertEqual(os.environ.get(OTEL_EXPORTER_OTLP_PROTOCOL), "http/protobuf")
        self.assertEqual(os.environ.get(OTEL_PROPAGATORS), "baggage,xray,tracecontext")
        self.assertEqual(os.environ.get(OTEL_PYTHON_ID_GENERATOR), "xray")
        self.assertEqual(
            os.environ.get(OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION),
            "base2_exponential_bucket_histogram",
        )

        # Verify super()._configure() was called
        mock_super_configure.assert_called_once()

        # Verify patches were applied
        mock_apply_patches.assert_called_once()

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_sets_snapshot_safe_id_generator_on_agentcore(self, mock_super_configure, mock_apply_patches):
        os.environ["AWS_EXECUTION_ENV"] = "AWS_BedrockAgentCore_Runtime"
        AwsOpenTelemetryDistro()._configure()
        self.assertEqual(os.environ.get(OTEL_PYTHON_ID_GENERATOR), "snapshot_safe")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_keeps_user_id_generator_on_agentcore(self, mock_super_configure, mock_apply_patches):
        os.environ["AWS_EXECUTION_ENV"] = "AWS_BedrockAgentCore_Runtime"
        os.environ[OTEL_PYTHON_ID_GENERATOR] = "random"
        AwsOpenTelemetryDistro()._configure()
        self.assertEqual(os.environ.get(OTEL_PYTHON_ID_GENERATOR), "random")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_keeps_xray_id_generator_outside_agentcore(self, mock_super_configure, mock_apply_patches):
        os.environ["AWS_EXECUTION_ENV"] = "AWS_Lambda_python3.12"
        AwsOpenTelemetryDistro()._configure()
        self.assertEqual(os.environ.get(OTEL_PYTHON_ID_GENERATOR), "xray")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_without_patches(self, mock_super_configure, mock_apply_patches):  # pylint: disable=no-self-use
        """Test that _configure can skip applying patches"""
        distro = AwsOpenTelemetryDistro()
        distro._configure(apply_patches=False)

        # Verify patches were NOT applied
        mock_apply_patches.assert_not_called()

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.get_aws_region")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_agent_observability_enabled")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_with_agent_observability_enabled(
        self,
        mock_super_configure,
        mock_apply_patches,
        mock_is_installed,
        mock_is_agent_observability,
        mock_get_aws_region,
    ):
        """Test that _configure sets agent observability defaults when enabled"""
        mock_is_agent_observability.return_value = True
        mock_get_aws_region.return_value = "us-west-2"
        mock_is_installed.return_value = False  # Mock Django as not installed to avoid interference

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Check agent observability defaults
        self.assertEqual(os.environ.get(OTEL_TRACES_EXPORTER), "otlp")
        self.assertEqual(os.environ.get(OTEL_LOGS_EXPORTER), "otlp")
        self.assertEqual(os.environ.get(OTEL_METRICS_EXPORTER), "awsemf")
        self.assertEqual(os.environ.get("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT"), "true")
        self.assertEqual(
            os.environ.get(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT), "https://xray.us-west-2.amazonaws.com/v1/traces"
        )
        self.assertEqual(
            os.environ.get(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT), "https://logs.us-west-2.amazonaws.com/v1/logs"
        )

        disabled = os.environ.get(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "")
        self.assertIn("system_metrics", disabled)
        self.assertIn("google-genai", disabled)
        self.assertIn("jinja2", disabled)
        self.assertEqual(os.environ.get(OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED), "true")
        self.assertEqual(os.environ.get(APPLICATION_SIGNALS_ENABLED_CONFIG), "false")
        self.assertEqual(os.environ.get("OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS"), "false")

    def test_configure_with_agent_observability_enabled_in_china_regions(self):
        """Test that agent observability uses the AWS China DNS suffix in China regions."""
        for region in ("cn-north-1", "cn-northwest-1"):
            with self.subTest(region=region):
                try:
                    self._configure_with_agent_observability(region)

                    self.assertEqual(
                        os.environ.get(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT),
                        f"https://xray.{region}.amazonaws.com.cn/v1/traces",
                    )
                    self.assertEqual(
                        os.environ.get(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT),
                        f"https://logs.{region}.amazonaws.com.cn/v1/logs",
                    )
                finally:
                    os.environ.pop(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, None)
                    os.environ.pop(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT, None)

    def test_configure_with_agent_observability_enabled_in_other_partitions(self):
        """Test that agent observability uses each partition's DNS suffix for its default endpoints."""
        for region, dns_suffix in (
            ("us-gov-west-1", "amazonaws.com"),
            ("eusc-de-east-1", "amazonaws.eu"),
            ("us-iso-east-1", "c2s.ic.gov"),
            ("us-isob-east-1", "sc2s.sgov.gov"),
            ("eu-isoe-west-1", "cloud.adc-e.uk"),
            ("us-isof-south-1", "csp.hci.ic.gov"),
        ):
            with self.subTest(region=region):
                try:
                    self._configure_with_agent_observability(region)

                    self.assertEqual(
                        os.environ.get(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT),
                        f"https://xray.{region}.{dns_suffix}/v1/traces",
                    )
                    self.assertEqual(
                        os.environ.get(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT),
                        f"https://logs.{region}.{dns_suffix}/v1/logs",
                    )
                finally:
                    os.environ.pop(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, None)
                    os.environ.pop(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT, None)

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.get_aws_region")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_agent_observability_enabled")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_with_agent_observability_no_region(
        self, mock_super_configure, mock_apply_patches, mock_is_agent_observability, mock_get_aws_region
    ):
        """Test that _configure handles missing AWS region gracefully"""
        mock_is_agent_observability.return_value = True
        mock_get_aws_region.return_value = None  # No region found

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Check that OTLP endpoints are not set when region is not available
        self.assertNotIn(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, os.environ)
        self.assertNotIn(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT, os.environ)

        # But verify that the exporters are still set to otlp (will use default endpoints)
        self.assertEqual(os.environ.get(OTEL_TRACES_EXPORTER), "otlp")
        self.assertEqual(os.environ.get(OTEL_LOGS_EXPORTER), "otlp")
        self.assertEqual(os.environ.get(OTEL_METRICS_EXPORTER), "awsemf")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_agent_observability_enabled")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_with_agent_observability_disabled(
        self, mock_super_configure, mock_apply_patches, mock_is_agent_observability
    ):
        """Test that _configure doesn't set agent observability defaults when disabled"""
        mock_is_agent_observability.return_value = False

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Check that agent observability defaults are not set
        self.assertNotIn(OTEL_TRACES_EXPORTER, os.environ)
        self.assertNotIn(OTEL_LOGS_EXPORTER, os.environ)
        self.assertNotIn(OTEL_METRICS_EXPORTER, os.environ)
        self.assertNotIn("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", os.environ)

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.get_aws_region")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_agent_observability_enabled")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_preserves_existing_env_vars(
        self, mock_super_configure, mock_apply_patches, mock_is_agent_observability, mock_get_aws_region
    ):
        """Test that _configure doesn't override existing environment variables"""
        mock_is_agent_observability.return_value = True
        mock_get_aws_region.return_value = "us-east-1"

        # Set existing values
        os.environ[OTEL_TRACES_EXPORTER] = "custom_exporter"
        os.environ[OTEL_EXPORTER_OTLP_TRACES_ENDPOINT] = "https://custom.endpoint.com"

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Check that existing values are preserved
        self.assertEqual(os.environ.get(OTEL_TRACES_EXPORTER), "custom_exporter")
        self.assertEqual(os.environ.get(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT), "https://custom.endpoint.com")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    @patch("os.getcwd")
    def test_configure_adds_cwd_to_sys_path(self, mock_getcwd, mock_super_configure, mock_apply_patches):
        """Test that _configure adds current working directory to sys.path"""
        mock_getcwd.return_value = "/test/working/directory"

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Check that cwd was added to sys.path
        self.assertIn("/test/working/directory", sys.path)

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.get_aws_region")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_agent_observability_enabled")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_with_agent_observability_endpoints_already_set(
        self, mock_super_configure, mock_apply_patches, mock_is_agent_observability, mock_get_aws_region
    ):
        """Test that user-provided OTLP endpoints are preserved even when region detection fails"""
        mock_is_agent_observability.return_value = True
        mock_get_aws_region.return_value = None  # No region found

        # User has already set custom endpoints
        os.environ[OTEL_EXPORTER_OTLP_TRACES_ENDPOINT] = "https://my-custom-traces.example.com"
        os.environ[OTEL_EXPORTER_OTLP_LOGS_ENDPOINT] = "https://my-custom-logs.example.com"

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Verify that user-provided endpoints are preserved
        self.assertEqual(os.environ.get(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT), "https://my-custom-traces.example.com")
        self.assertEqual(os.environ.get(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT), "https://my-custom-logs.example.com")

        # And exporters are still set to otlp
        self.assertEqual(os.environ.get(OTEL_TRACES_EXPORTER), "otlp")
        self.assertEqual(os.environ.get(OTEL_LOGS_EXPORTER), "otlp")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.get_aws_region")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_agent_observability_enabled")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_configure_agent_observability_v1(
        self,
        mock_super_configure,
        mock_apply_patches,
        mock_is_installed,
        mock_is_agent_observability,
        mock_get_aws_region,
    ):
        """Test that AGENT_OBSERVABILITY_ENABLED uses v0.15 configuration"""
        mock_is_agent_observability.return_value = True
        mock_get_aws_region.return_value = "us-east-1"
        mock_is_installed.return_value = False

        AwsOpenTelemetryDistro()._configure()

        self.assertEqual(os.environ.get(OTEL_METRICS_EXPORTER), "awsemf")
        self.assertEqual(
            os.environ.get(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT), "https://xray.us-east-1.amazonaws.com/v1/traces"
        )
        self.assertEqual(
            os.environ.get(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT), "https://logs.us-east-1.amazonaws.com/v1/logs"
        )
        self.assertEqual(os.environ.get("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT"), "true")

        self.assertEqual(os.environ.get(OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED), "true")
        self.assertEqual(os.environ.get(APPLICATION_SIGNALS_ENABLED_CONFIG), "false")
        self.assertEqual(os.environ.get("OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS"), "false")
        self.assertEqual(os.environ.get("CREWAI_DISABLE_TELEMETRY"), "true")
        disabled = os.environ.get(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "").split(",")
        self.assertIn("system_metrics", disabled)
        self.assertIn("google-genai", disabled)
        self.assertIn("jinja2", disabled)

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_user_defined_propagators(self, mock_super_configure, mock_apply_patches):
        """Test that user-defined propagators are respected"""
        # Set user-defined propagators
        os.environ[OTEL_PROPAGATORS] = "xray"

        # Force the reload of the propagate module otherwise the above environment
        # variable doesn't taker effect.
        importlib.reload(propagate)

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Verify that user-defined propagators are preserved
        propagators = propagate.get_global_textmap()
        self.assertTrue(isinstance(propagators, CompositePropagator))
        expected_propagators = ["AwsXRayPropagator"]
        individual_propagators = propagators._propagators
        self.assertEqual(1, len(individual_propagators))
        actual_propagators = []
        for prop in individual_propagators:
            actual_propagators.append(type(prop).__name__)
        self.assertEqual(expected_propagators, actual_propagators)

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_otel_propagators_added_when_not_user_defined(self, mock_super_configure, mock_apply_patches):
        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Verify that the propagators are set correctly by ADOT
        propagators = propagate.get_global_textmap()

        self.assertTrue(isinstance(propagators, CompositePropagator))

        expected_propagators = ["W3CBaggagePropagator", "AwsXRayPropagator", "TraceContextTextMapPropagator"]
        individual_propagators = propagators._propagators
        self.assertEqual(3, len(individual_propagators))
        actual_propagators = []
        for prop in individual_propagators:
            actual_propagators.append(type(prop).__name__)
        self.assertEqual(expected_propagators, actual_propagators)

    # Django Instrumentation Tests
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_django_instrumentation_enabled_with_settings_module(
        self, mock_super_configure, mock_apply_patches, mock_is_installed
    ):
        """Test that Django instrumentation is enabled when DJANGO_SETTINGS_MODULE is set"""
        mock_is_installed.return_value = True
        os.environ["DJANGO_SETTINGS_MODULE"] = "myproject.settings"

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Verify that django is NOT in disabled instrumentations
        disabled_instrumentations = os.environ.get(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "")
        self.assertNotIn("django", disabled_instrumentations)

        mock_is_installed.assert_called_once_with("django")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_django_instrumentation_disabled_without_settings_module(
        self, mock_super_configure, mock_apply_patches, mock_is_installed
    ):
        """Test that Django instrumentation is disabled when DJANGO_SETTINGS_MODULE is not set"""
        mock_is_installed.return_value = True

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Verify that django is in disabled instrumentations
        disabled_instrumentations = os.environ.get(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "")
        self.assertIn("django", disabled_instrumentations)

        mock_is_installed.assert_called_once_with("django")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_django_instrumentation_disabled_with_existing_disabled_instrumentations(
        self, mock_super_configure, mock_apply_patches, mock_is_installed
    ):
        """Test that Django is appended to existing disabled instrumentations"""
        mock_is_installed.return_value = True
        os.environ[OTEL_PYTHON_DISABLED_INSTRUMENTATIONS] = "flask,fastapi"

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Verify that django is appended to existing disabled instrumentations
        disabled_instrumentations = os.environ.get(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "")
        self.assertEqual("flask,fastapi,django", disabled_instrumentations)

        mock_is_installed.assert_called_once_with("django")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_django_not_installed_no_effect(self, mock_super_configure, mock_apply_patches, mock_is_installed):
        """Test that when Django is not installed, no changes are made to disabled instrumentations"""
        mock_is_installed.return_value = False

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Verify that OTEL_PYTHON_DISABLED_INSTRUMENTATIONS is not affected
        disabled_instrumentations = os.environ.get(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "")
        self.assertEqual("", disabled_instrumentations)

        mock_is_installed.assert_called_once_with("django")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_django_instrumentation_enabled_with_settings_module_and_existing_disabled(
        self, mock_super_configure, mock_apply_patches, mock_is_installed
    ):
        """Test that Django instrumentation is enabled even with existing disabled instrumentations"""
        mock_is_installed.return_value = True
        os.environ["DJANGO_SETTINGS_MODULE"] = "myproject.settings"
        os.environ[OTEL_PYTHON_DISABLED_INSTRUMENTATIONS] = "flask,fastapi"

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Verify that django is NOT added to disabled instrumentations
        disabled_instrumentations = os.environ.get(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "")
        self.assertEqual("flask,fastapi", disabled_instrumentations)
        self.assertNotIn("django", disabled_instrumentations)

        mock_is_installed.assert_called_once_with("django")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_django_instrumentation_disabled_empty_settings_module(
        self, mock_super_configure, mock_apply_patches, mock_is_installed
    ):
        """Test that Django instrumentation is disabled when DJANGO_SETTINGS_MODULE is empty"""
        mock_is_installed.return_value = True
        os.environ["DJANGO_SETTINGS_MODULE"] = ""

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        # Verify that django is in disabled instrumentations
        disabled_instrumentations = os.environ.get(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "")
        self.assertIn("django", disabled_instrumentations)

        mock_is_installed.assert_called_once_with("django")

    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.get_aws_region")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_agent_observability_enabled")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches")
    @patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure")
    def test_application_signals_dimensions_disabled_with_agent_observability(
        self,
        mock_super_configure,
        mock_apply_patches,
        mock_is_installed,
        mock_is_agent_observability,
        mock_get_aws_region,
    ):
        """Test that OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS is disabled in agent observability mode"""
        mock_is_agent_observability.return_value = True
        mock_get_aws_region.return_value = "us-west-2"
        mock_is_installed.return_value = False

        distro = AwsOpenTelemetryDistro()
        distro._configure()

        self.assertEqual(os.environ.get("OTEL_METRICS_ADD_APPLICATION_SIGNALS_DIMENSIONS"), "false")

    def test_agent_observability_respects_custom_disabled_instrumentations(self):
        os.environ[OTEL_PYTHON_DISABLED_INSTRUMENTATIONS] = "custom_lib"
        self._configure_with_agent_observability()
        disabled = os.environ.get(OTEL_PYTHON_DISABLED_INSTRUMENTATIONS, "")
        self.assertTrue(disabled.startswith("custom_lib"))

    def test_base_otlp_endpoint_prevents_specific_endpoints(self):
        os.environ[OTEL_EXPORTER_OTLP_ENDPOINT] = "http://my-collector:4318"
        self._configure_with_agent_observability()
        self.assertNotIn(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, os.environ)
        self.assertNotIn(OTEL_EXPORTER_OTLP_LOGS_ENDPOINT, os.environ)

    # what load_instrumentor adds for AWS GenAI entry points so their dependency ranges are checked
    _DEPENDENCY_CHECK_KWARGS = {"skip_dep_check": False, "raise_exception_on_conflict": True}

    @staticmethod
    def _make_ep(name, dist_name=None):
        ep = MagicMock()
        ep.name = name
        if dist_name:
            ep.dist = MagicMock()
            ep.dist.name = dist_name
        else:
            ep.dist = None
        return ep

    def _load_instrumentor_with_agent(
        self,
        ep,
        third_party_eps=None,
        environment=None,
    ):
        """Helper to test load_instrumentor with agent observability enabled.

        environment: Environment variable values to set for the test.
        """
        distro = AwsOpenTelemetryDistro()
        os.environ.pop(AWS_GENAI_INSTRUMENTATION, None)
        os.environ.pop(AWS_AGENTIC_INSTRUMENTATION, None)
        os.environ.update(environment or {})
        with patch(
            "amazon.opentelemetry.distro.aws_opentelemetry_distro.is_agent_observability_enabled", return_value=True
        ), patch(
            "amazon.opentelemetry.distro.aws_opentelemetry_distro.entry_points", return_value=third_party_eps or []
        ), patch.object(
            OpenTelemetryDistro, "load_instrumentor"
        ) as mock_super:
            distro.load_instrumentor(ep)
            return mock_super

    def test_skip_native_when_third_party_registered(self):
        """aws_langchain should be skipped when OpenInference langchain is registered."""
        ep = self._make_ep("aws_langchain", "aws-opentelemetry-distro")
        third_party = [self._make_ep("langchain", "openinference-instrumentation-langchain")]
        mock_super = self._load_instrumentor_with_agent(ep, third_party_eps=third_party)
        mock_super.assert_not_called()

    def test_load_native_when_no_third_party(self):
        """aws_langchain should load when no third-party langchain is registered."""
        ep = self._make_ep("aws_langchain", "aws-opentelemetry-distro")
        mock_super = self._load_instrumentor_with_agent(ep, third_party_eps=[])
        mock_super.assert_called_once_with(ep, **self._DEPENDENCY_CHECK_KWARGS)

    def test_load_third_party_when_auto_detect(self):
        """Third-party langchain always loads — ADOT never disables third-party instrumentors."""
        ep = self._make_ep("langchain", "openinference-instrumentation-langchain")
        third_party = [self._make_ep("langchain", "openinference-instrumentation-langchain")]
        mock_super = self._load_instrumentor_with_agent(ep, third_party_eps=third_party)
        mock_super.assert_called_once_with(ep)

    def test_load_native_when_mode_enabled(self):
        """aws_langchain should load when AWS_GENAI_INSTRUMENTATION or
        AWS_AGENTIC_INSTRUMENTATION is enabled, even if a third party is registered.
        """
        ep = self._make_ep("aws_langchain", "aws-opentelemetry-distro")
        third_party = [self._make_ep("langchain", "openinference-instrumentation-langchain")]
        environments = [
            {AWS_GENAI_INSTRUMENTATION: "enabled"},
            {AWS_AGENTIC_INSTRUMENTATION: "enabled"},
            {
                AWS_GENAI_INSTRUMENTATION: "enabled",
                AWS_AGENTIC_INSTRUMENTATION: "disabled",
            },
        ]
        for environment in environments:
            with self.subTest(environment=environment):
                mock_super = self._load_instrumentor_with_agent(
                    ep,
                    third_party_eps=third_party,
                    environment=environment,
                )
                mock_super.assert_called_once_with(ep, **self._DEPENDENCY_CHECK_KWARGS)

    def test_load_third_party_when_mode_enabled(self):
        """Third-party langchain still loads under mode=enabled — only the aws_* side is governed."""
        ep = self._make_ep("langchain", "openinference-instrumentation-langchain")
        third_party = [self._make_ep("langchain", "openinference-instrumentation-langchain")]
        mock_super = self._load_instrumentor_with_agent(
            ep,
            third_party_eps=third_party,
            environment={AWS_GENAI_INSTRUMENTATION: "enabled"},
        )
        mock_super.assert_called_once_with(ep)

    def test_skip_native_when_mode_disabled(self):
        """aws_langchain should be skipped when AWS_GENAI_INSTRUMENTATION or
        AWS_AGENTIC_INSTRUMENTATION is disabled.
        """
        ep = self._make_ep("aws_langchain", "aws-opentelemetry-distro")
        environments = [
            {AWS_GENAI_INSTRUMENTATION: "disabled"},
            {AWS_AGENTIC_INSTRUMENTATION: "disabled"},
        ]
        for environment in environments:
            mode_variable = next(iter(environment))
            with self.subTest(environment=environment):
                with self.assertLogs(
                    "amazon.opentelemetry.distro.aws_opentelemetry_distro",
                    level="DEBUG",
                ) as logs:
                    mock_super = self._load_instrumentor_with_agent(
                        ep,
                        third_party_eps=[],
                        environment=environment,
                    )
                mock_super.assert_not_called()
                self.assertTrue(any(f"{mode_variable}=disabled" in line for line in logs.output))

    def test_load_third_party_when_mode_disabled(self):
        """Third-party langchain should load when AWS_GENAI_INSTRUMENTATION or
        AWS_AGENTIC_INSTRUMENTATION is disabled.
        """
        ep = self._make_ep("langchain", "openinference-instrumentation-langchain")
        third_party = [self._make_ep("langchain", "openinference-instrumentation-langchain")]
        environments = [
            {AWS_GENAI_INSTRUMENTATION: "disabled"},
            {AWS_AGENTIC_INSTRUMENTATION: "disabled"},
        ]
        for environment in environments:
            with self.subTest(environment=environment):
                mock_super = self._load_instrumentor_with_agent(
                    ep,
                    third_party_eps=third_party,
                    environment=environment,
                )
                mock_super.assert_called_once_with(ep)

    def test_unknown_mode_falls_back_to_auto(self):
        """An unrecognized value should warn (with the raw casing) and behave like auto."""
        ep = self._make_ep("aws_langchain", "aws-opentelemetry-distro")
        third_party = [self._make_ep("langchain", "openinference-instrumentation-langchain")]
        environments = [
            {AWS_GENAI_INSTRUMENTATION: "BoGuS"},
            {AWS_AGENTIC_INSTRUMENTATION: "BoGuS"},
        ]
        for environment in environments:
            mode_variable = next(iter(environment))
            with self.subTest(environment=environment), self.assertLogs(
                "amazon.opentelemetry.distro.aws_opentelemetry_distro",
                level="WARNING",
            ) as logs:
                mock_super = self._load_instrumentor_with_agent(
                    ep,
                    third_party_eps=third_party,
                    environment=environment,
                )
            mock_super.assert_not_called()
            self.assertTrue(
                any(mode_variable in line and "'BoGuS'" in line for line in logs.output),
                logs.output,
            )

    def test_mode_value_is_case_insensitive(self):
        """Values like ENABLED / Disabled / Auto should be accepted."""
        ep = self._make_ep("aws_langchain", "aws-opentelemetry-distro")
        third_party = [self._make_ep("langchain", "openinference-instrumentation-langchain")]

        # ENABLED — load aws_* even with same-library third-party present
        mock_super = self._load_instrumentor_with_agent(
            ep,
            third_party_eps=third_party,
            environment={AWS_GENAI_INSTRUMENTATION: "ENABLED"},
        )
        mock_super.assert_called_once_with(ep, **self._DEPENDENCY_CHECK_KWARGS)

        # Disabled — skip aws_*
        mock_super = self._load_instrumentor_with_agent(
            ep,
            third_party_eps=[],
            environment={AWS_GENAI_INSTRUMENTATION: "Disabled"},
        )
        mock_super.assert_not_called()

        # Auto — same as unset, skip native because third-party covers it
        mock_super = self._load_instrumentor_with_agent(
            ep,
            third_party_eps=third_party,
            environment={AWS_GENAI_INSTRUMENTATION: "Auto"},
        )
        mock_super.assert_not_called()

    def test_load_regular_instrumentor(self):
        """Regular instrumentors should always be loaded."""
        ep = self._make_ep("flask", "opentelemetry-instrumentation-flask")
        mock_super = self._load_instrumentor_with_agent(ep)
        mock_super.assert_called_once_with(ep)

    def test_openinference_openai_agents_skips_native(self):
        """When OpenInference openai_agents is registered, aws_openai_agents should be skipped."""
        ep = self._make_ep("aws_openai_agents", "aws-opentelemetry-distro")
        third_party = [self._make_ep("openai_agents", "openinference-instrumentation-openai-agents")]
        mock_super = self._load_instrumentor_with_agent(ep, third_party_eps=third_party)
        mock_super.assert_not_called()

    # a supported install of every framework; each case below changes one package's version
    _SUPPORTED_FRAMEWORK_VERSIONS = {
        "mcp": "1.10.0",
        "crewai": "1.10.0",
        "langchain": "0.3.21",
        "llama-index-core": "0.13.0",
        "llama-index-workflows": "1.0.1",
        "openai-agents": "0.3.3",
    }
    # entry point, instrumentor, package, unsupported versions (None = not installed), supported versions
    _GENAI_DEPENDENCY_RANGES = [
        ("aws_mcp", McpInstrumentor, "mcp", ["1.9.4", "2.0.0", "2.3.0", None], ["1.10.0", "1.25.0"]),
        ("aws_crewai", CrewAIInstrumentor, "crewai", ["1.9.3", "2.0.0", "2.1.0", None], ["1.10.0", "1.15.30"]),
        ("aws_langchain", LangChainInstrumentor, "langchain", ["0.3.20", "2.0.0", "2.1.0", None], ["0.3.21", "1.2.0"]),
        ("aws_llama-index", LlamaIndexInstrumentor, "llama-index-core", ["0.12.52", "1.0.0", None], ["0.13.0"]),
        ("aws_llama-index", LlamaIndexInstrumentor, "llama-index-workflows", ["1.0.0", "2.24.0", "3.0.0"], ["2.25.0"]),
        ("aws_openai_agents", OpenAIAgentsInstrumentor, "openai-agents", ["0.3.2", "1.0.0", "1.1.0", None], ["0.6.5"]),
    ]

    def test_load_instrumentor_enforces_genai_dependency_ranges(self):
        """Auto-instrumentation passes skip_dep_check=True; AWS GenAI instrumentor ranges must still apply."""
        for entry_point, instrumentor, package, unsupported, supported in self._GENAI_DEPENDENCY_RANGES:
            for installed in unsupported:
                with self.subTest(package=package, version=installed):
                    self.assertFalse(self._auto_instrument(entry_point, instrumentor, {package: installed}))
            for installed in supported:
                with self.subTest(package=package, version=installed):
                    self.assertTrue(self._auto_instrument(entry_point, instrumentor, {package: installed}))

    def _auto_instrument(self, entry_point_name, instrumentor_class, installed):
        """Load an instrumentor the way auto-instrumentation does and return whether it instrumented."""
        entry_point = self._make_ep(entry_point_name, "aws-opentelemetry-distro")
        entry_point.load.return_value = instrumentor_class
        versions = {**self._SUPPORTED_FRAMEWORK_VERSIONS, **installed}
        # the frameworks aren't installed in this environment, so only the wrapping is stubbed;
        # the parent loader and the dependency check run for real
        with self._installed_framework_versions(versions), patch.object(
            instrumentor_class, "_instrument"
        ) as mock_instrument, patch.object(instrumentor_class, "_uninstrument"):
            try:
                AwsOpenTelemetryDistro().load_instrumentor(entry_point, skip_dep_check=True)
            except DependencyConflictError:
                # the upstream auto-loader catches this and skips the instrumentor
                return False
            instrumentor_class().uninstrument()
            return mock_instrument.called

    @staticmethod
    def _installed_framework_versions(versions):
        """Simulate the customer's installed package metadata for the given frameworks."""
        original_distribution = importlib.metadata.distribution

        def distribution(name):
            if name not in versions:
                return original_distribution(name)
            if versions[name] is None:
                raise PackageNotFoundError(name)
            dist = MagicMock()
            dist.version = versions[name]
            return dist

        return patch("importlib.metadata.distribution", side_effect=distribution)

    def test_load_instrumentor_keeps_skip_dep_check_for_other_entry_points(self):
        entry_point = self._make_ep("requests", "opentelemetry-instrumentation-requests")
        with patch.object(OpenTelemetryDistro, "load_instrumentor") as mock_super:
            AwsOpenTelemetryDistro().load_instrumentor(entry_point, skip_dep_check=True)
        mock_super.assert_called_once_with(entry_point, skip_dep_check=True)

    def _configure_with_agent_observability(self, region="us-west-2"):
        with patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.OpenTelemetryDistro._configure"), patch(
            "amazon.opentelemetry.distro.aws_opentelemetry_distro.apply_instrumentation_patches"
        ), patch("amazon.opentelemetry.distro.aws_opentelemetry_distro.is_installed", return_value=False), patch(
            "amazon.opentelemetry.distro.aws_opentelemetry_distro.is_agent_observability_enabled", return_value=True
        ), patch(
            "amazon.opentelemetry.distro.aws_opentelemetry_distro.get_aws_region", return_value=region
        ):
            AwsOpenTelemetryDistro()._configure()


class TestVersionCompatibilityCheck(TestCase):
    """Tests for the OpenTelemetry version compatibility check."""

    MODULE_PATH = "amazon.opentelemetry.distro.aws_opentelemetry_distro"

    def test_no_warning_when_versions_match(self):
        """No warning should be logged when installed versions match expected versions."""
        from amazon.opentelemetry.distro.aws_opentelemetry_distro import _check_otel_version_compatibility

        with patch(f"{self.MODULE_PATH}._get_requires") as mock_requires, patch(
            f"{self.MODULE_PATH}._get_version"
        ) as mock_version:
            mock_requires.return_value = [
                "opentelemetry-api == 1.40.0",
                "opentelemetry-sdk == 1.40.0",
            ]
            mock_version.side_effect = lambda pkg: "1.40.0"

            with self.assertLogs(self.MODULE_PATH, level="WARNING") as cm:
                logging.getLogger(self.MODULE_PATH).warning("dummy")
                _check_otel_version_compatibility()

            # Only the dummy log should be present
            self.assertEqual(len(cm.output), 1)
            self.assertIn("dummy", cm.output[0])

    def test_warning_when_api_version_mismatched(self):
        """Warning should be logged when opentelemetry-api version doesn't match expected."""
        from amazon.opentelemetry.distro.aws_opentelemetry_distro import _check_otel_version_compatibility

        with patch(f"{self.MODULE_PATH}._get_requires") as mock_requires, patch(
            f"{self.MODULE_PATH}._get_version"
        ) as mock_version:
            mock_requires.return_value = [
                "opentelemetry-api == 1.40.0",
                "opentelemetry-sdk == 1.40.0",
            ]
            mock_version.side_effect = lambda pkg: {"opentelemetry-api": "1.33.1", "opentelemetry-sdk": "1.40.0"}[pkg]

            with self.assertLogs(self.MODULE_PATH, level="WARNING") as cm:
                _check_otel_version_compatibility()

            self.assertEqual(len(cm.output), 1)
            self.assertIn("opentelemetry-api==1.33.1", cm.output[0])
            self.assertIn("opentelemetry-api==1.40.0", cm.output[0])

    def test_warning_when_both_versions_mismatched(self):
        """Warning should include both packages when api and sdk are both mismatched."""
        from amazon.opentelemetry.distro.aws_opentelemetry_distro import _check_otel_version_compatibility

        with patch(f"{self.MODULE_PATH}._get_requires") as mock_requires, patch(
            f"{self.MODULE_PATH}._get_version"
        ) as mock_version:
            mock_requires.return_value = [
                "opentelemetry-api == 1.40.0",
                "opentelemetry-sdk == 1.40.0",
            ]
            mock_version.side_effect = lambda pkg: "1.33.1"

            with self.assertLogs(self.MODULE_PATH, level="WARNING") as cm:
                _check_otel_version_compatibility()

            self.assertEqual(len(cm.output), 1)
            self.assertIn("opentelemetry-api==1.33.1", cm.output[0])
            self.assertIn("opentelemetry-sdk==1.33.1", cm.output[0])
            self.assertIn("opentelemetry-api==1.40.0", cm.output[0])
            self.assertIn("opentelemetry-sdk==1.40.0", cm.output[0])

    def test_exception_does_not_propagate(self):
        """Check should silently handle exceptions without blocking startup."""
        from amazon.opentelemetry.distro.aws_opentelemetry_distro import _check_otel_version_compatibility

        with patch(f"{self.MODULE_PATH}._get_requires", side_effect=Exception("metadata unavailable")):
            # Should not raise
            _check_otel_version_compatibility()

    def test_parsing_skips_similar_package_names(self):
        """Parser should not confuse opentelemetry-sdk with opentelemetry-sdk-extension-aws."""
        from amazon.opentelemetry.distro.aws_opentelemetry_distro import _check_otel_version_compatibility

        with patch(f"{self.MODULE_PATH}._get_requires") as mock_requires, patch(
            f"{self.MODULE_PATH}._get_version"
        ) as mock_version:
            mock_requires.return_value = [
                "opentelemetry-api == 1.40.0",
                "opentelemetry-sdk-extension-aws == 2.1.0",
                "opentelemetry-sdk == 1.40.0",
            ]
            # Return 2.1.0 for sdk to verify it doesn't pick up sdk-extension-aws version
            mock_version.side_effect = lambda pkg: "1.40.0"

            with self.assertLogs(self.MODULE_PATH, level="WARNING") as cm:
                logging.getLogger(self.MODULE_PATH).warning("dummy")
                _check_otel_version_compatibility()

            # Only the dummy log — no mismatch
            self.assertEqual(len(cm.output), 1)
            self.assertIn("dummy", cm.output[0])

    def test_parsing_handles_no_spaces(self):
        """Parser should handle requirement strings without spaces around ==."""
        from amazon.opentelemetry.distro.aws_opentelemetry_distro import _check_otel_version_compatibility

        with patch(f"{self.MODULE_PATH}._get_requires") as mock_requires, patch(
            f"{self.MODULE_PATH}._get_version"
        ) as mock_version:
            mock_requires.return_value = [
                "opentelemetry-api==1.40.0",
                "opentelemetry-sdk==1.40.0",
            ]
            mock_version.side_effect = lambda pkg: "1.33.1"

            with self.assertLogs(self.MODULE_PATH, level="WARNING") as cm:
                _check_otel_version_compatibility()

            self.assertIn("opentelemetry-api==1.33.1", cm.output[0])
            self.assertIn("opentelemetry-api==1.40.0", cm.output[0])

    def test_parsing_handles_environment_markers(self):
        """Parser should strip environment markers from version strings."""
        from amazon.opentelemetry.distro.aws_opentelemetry_distro import _check_otel_version_compatibility

        with patch(f"{self.MODULE_PATH}._get_requires") as mock_requires, patch(
            f"{self.MODULE_PATH}._get_version"
        ) as mock_version:
            mock_requires.return_value = [
                'opentelemetry-api == 1.40.0 ; python_version >= "3.10"',
                "opentelemetry-sdk == 1.40.0",
            ]
            mock_version.side_effect = lambda pkg: "1.33.1"

            with self.assertLogs(self.MODULE_PATH, level="WARNING") as cm:
                _check_otel_version_compatibility()

            self.assertIn("opentelemetry-api==1.33.1", cm.output[0])
            self.assertIn("opentelemetry-api==1.40.0", cm.output[0])
