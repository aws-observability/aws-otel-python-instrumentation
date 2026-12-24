# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Private or relocating opentelemetry-api names. Imports nothing from the SDK."""

# pylint: disable=wrong-import-position

import contextlib

# ---------------------------------------------------------------------------------------------------------------------
# Environment variables
# ---------------------------------------------------------------------------------------------------------------------

# The distro's switch for exporting standard-library logs: when "true", the distro creates a LoggerProvider with the
# configured log exporters and installs one logging handler on the root logger. opentelemetry-sdk exported this name as
# the private ``_OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED`` until 1.46.0 removed it. The spelling must stay as
# is: users set it, and opentelemetry-instrumentation-logging reads it to skip installing a second handler.
OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED = "OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED"

# opentelemetry-instrumentation-logging: whether LoggingInstrumentor installs its own handler (default "true").
OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION = "OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION"

# LoggingInstrumentor().instrument() keyword that overrides OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION.
LOGGING_INSTRUMENTOR_HANDLER_KWARG = "enable_log_auto_instrumentation"

# Entry point name of LoggingInstrumentor in the ``opentelemetry_instrumentor`` group.
LOGGING_INSTRUMENTOR_ENTRY_POINT = "logging"

# ---------------------------------------------------------------------------------------------------------------------
# Logs API. opentelemetry 1.46 made these public as ``opentelemetry.logs`` / ``opentelemetry.sdk.logs`` and
# deprecated the underscore modules, which "will be removed in a future release".
# ---------------------------------------------------------------------------------------------------------------------

try:
    from opentelemetry.logs import LogRecord, SeverityNumber, get_logger_provider, set_logger_provider
except ImportError:  # opentelemetry-api without the public logs module
    from opentelemetry._logs import LogRecord, SeverityNumber, get_logger_provider, set_logger_provider

# ---------------------------------------------------------------------------------------------------------------------
# API utilities
# ---------------------------------------------------------------------------------------------------------------------

try:
    from opentelemetry.util._importlib_metadata import EntryPoint, entry_points
except ImportError:  # pragma: no cover - the distro requires Python >= 3.10, whose importlib.metadata is equivalent
    from importlib.metadata import EntryPoint, entry_points

try:
    from opentelemetry.util._decorator import _agnosticcontextmanager
except ImportError:  # pragma: no cover - plain contextmanager loses only the async-friendliness of the decorator
    _agnosticcontextmanager = contextlib.contextmanager

# Logger of opentelemetry.instrumentation.auto_instrumentation._load, looked up by name instead of importing the
# private module. Used to quiet its configurator warnings.
AUTO_INSTRUMENTATION_LOAD_LOGGER_NAME = "opentelemetry.instrumentation.auto_instrumentation._load"

__all__ = [
    "AUTO_INSTRUMENTATION_LOAD_LOGGER_NAME",
    "LOGGING_INSTRUMENTOR_ENTRY_POINT",
    "LOGGING_INSTRUMENTOR_HANDLER_KWARG",
    "OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED",
    "OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION",
    "EntryPoint",
    "LogRecord",
    "SeverityNumber",
    "_agnosticcontextmanager",
    "entry_points",
    "get_logger_provider",
    "set_logger_provider",
]
