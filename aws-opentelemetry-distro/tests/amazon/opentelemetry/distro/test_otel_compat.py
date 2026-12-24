# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Tests for amazon.opentelemetry.distro._otel_compat.

They run unchanged on the pinned OpenTelemetry and on the latest release (the ``*-otel-latest`` tox environments), and
exercise the fallback branches by hiding the newer upstream modules.
"""

import importlib
import importlib.util
import logging
import logging.config
import os
import subprocess
import sys
import unittest
import warnings
from unittest import TestCase
from unittest.mock import MagicMock, patch

from amazon.opentelemetry.distro._otel_compat import api as compat_api
from amazon.opentelemetry.distro._otel_compat import otlp as compat_otlp
from amazon.opentelemetry.distro._otel_compat import sdk as compat_sdk
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.sdk.trace import TracerProvider

_COMPAT = "amazon.opentelemetry.distro._otel_compat"


def _load_fresh(module_name, blocked):
    """Execute ``module_name`` into a new module object while the ``blocked`` modules cannot be imported."""
    spec = importlib.util.find_spec(module_name)
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {name: None for name in blocked}), warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        spec.loader.exec_module(module)
    return module


def _has_module(name):
    try:
        return importlib.util.find_spec(name) is not None
    except ImportError:
        return False


class TestCompatImports(TestCase):
    def test_import_emits_no_deprecation_warning(self):
        # Run in a fresh interpreter: the warnings fire once, at first import.
        code = f"import {_COMPAT}.api, {_COMPAT}.sdk, {_COMPAT}.otlp"
        result = subprocess.run(
            [sys.executable, "-W", "error::DeprecationWarning", "-c", code],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_api_module_does_not_import_the_sdk(self):
        # The Lambda lite SDK imports compat.api and must stay free of the SDK.
        code = f"import sys, {_COMPAT}.api; print(any(m.startswith('opentelemetry.sdk') for m in sys.modules))"
        result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
        self.assertEqual(result.stdout.strip(), "False", result.stderr)

    def test_names_are_the_upstream_objects(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            from opentelemetry._logs import LogRecord, get_logger_provider
            from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
            from opentelemetry.sdk._logs import LoggerProvider, ReadableLogRecord
            from opentelemetry.sdk._logs.export import BatchLogRecordProcessor, LogRecordExporter

        self.assertIs(compat_api.LogRecord, LogRecord)
        self.assertIs(compat_api.get_logger_provider, get_logger_provider)
        self.assertIs(compat_sdk.LoggerProvider, LoggerProvider)
        self.assertIs(compat_sdk.ReadableLogRecord, ReadableLogRecord)
        self.assertIs(compat_sdk.BatchLogRecordProcessor, BatchLogRecordProcessor)
        self.assertIs(compat_sdk.LogRecordExporter, LogRecordExporter)
        self.assertIs(compat_otlp.OTLPLogExporter, OTLPLogExporter)

    def test_prefers_public_logs_modules_when_present(self):
        if not _has_module("opentelemetry.logs"):
            self.skipTest("opentelemetry-api has no public logs module")
        import opentelemetry.logs
        import opentelemetry.sdk.logs

        self.assertIs(compat_api.LogRecord, opentelemetry.logs.LogRecord)
        self.assertIs(compat_sdk.LoggerProvider, opentelemetry.sdk.logs.LoggerProvider)

    def test_api_falls_back_to_underscore_logs_module(self):
        if _has_module("opentelemetry.logs"):
            self.skipTest("opentelemetry._logs is an alias of the public module here; the fallback is for older APIs")
        fresh = _load_fresh(f"{_COMPAT}.api", blocked=["opentelemetry.logs"])
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            from opentelemetry._logs import LogRecord
        self.assertIs(fresh.LogRecord, LogRecord)

    def test_otlp_falls_back_to_underscore_log_exporter(self):
        if _has_module("opentelemetry.exporter.otlp.proto.http.log_exporter"):
            self.skipTest("_log_exporter is an alias of the public module here; the fallback is for older exporters")
        fresh = _load_fresh(f"{_COMPAT}.otlp", blocked=["opentelemetry.exporter.otlp.proto.http.log_exporter"])
        self.assertIs(fresh.OTLPLogExporter, compat_otlp.OTLPLogExporter)
        self.assertEqual(fresh.DEFAULT_LOGS_EXPORT_PATH, "v1/logs")

    def test_vendored_otlp_helpers_match_upstream(self):
        fresh = _load_fresh(f"{_COMPAT}.otlp", blocked=["opentelemetry.exporter.otlp.proto.http._common"])
        self.assertIsNot(fresh._resolve_endpoint, compat_otlp._resolve_endpoint)
        cases = [
            {},
            {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318"},
            {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318/"},
            {"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": "http://logs:1234/custom", "OTEL_EXPORTER_OTLP_ENDPOINT": "http://x"},
        ]
        for env in cases:
            with self.subTest(env=env), patch.dict(os.environ, env, clear=True):
                self.assertEqual(
                    fresh._resolve_endpoint("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "v1/logs"),
                    compat_otlp._resolve_endpoint("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "v1/logs"),
                )
        for env in [{}, {"OTEL_EXPORTER_OTLP_COMPRESSION": "gzip"}, {"OTEL_EXPORTER_OTLP_LOGS_COMPRESSION": "deflate"}]:
            with self.subTest(env=env), patch.dict(os.environ, env, clear=True):
                # Upstream returns its transport enum, the copy the public Compression enum; the exporters accept
                # both, so the values must match.
                self.assertEqual(
                    fresh._resolve_compression("OTEL_EXPORTER_OTLP_LOGS_COMPRESSION").value,
                    compat_otlp._resolve_compression("OTEL_EXPORTER_OTLP_LOGS_COMPRESSION").value,
                )

    def test_env_var_names(self):
        self.assertEqual(
            compat_api.OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED,
            "OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED",
        )
        from opentelemetry.instrumentation.logging.environment_variables import OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION

        self.assertEqual(compat_api.OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION, OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION)

    def test_auto_instrumentation_load_logger_name(self):
        from opentelemetry.instrumentation.auto_instrumentation import _load

        self.assertEqual(_load._logger.name, compat_api.AUTO_INSTRUMENTATION_LOAD_LOGGER_NAME)


class _InMemoryLogs:
    """A LoggerProvider whose records can be read back synchronously."""

    def __init__(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            from opentelemetry.sdk._logs.export import InMemoryLogRecordExporter, SimpleLogRecordProcessor
        self.exporter = InMemoryLogRecordExporter()
        self.provider = compat_sdk.LoggerProvider()
        self.provider.add_log_record_processor(SimpleLogRecordProcessor(self.exporter))

    def records(self):
        return [getattr(item, "log_record", item) for item in self.exporter.get_finished_logs()]


class TestLoggingBridge(TestCase):
    def setUp(self):
        self._root = logging.getLogger()
        self._saved_handlers = list(self._root.handlers)
        self._saved_config_fns = (logging.basicConfig, logging.config.dictConfig, logging.config.fileConfig)
        self._saved_factory = logging.getLogRecordFactory()
        compat_sdk._installed_logging_handler = None
        self._env = patch.dict(os.environ)
        self._env.start()
        for name in (
            compat_api.OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED,
            compat_api.OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION,
            "OTEL_PYTHON_LOG_CORRELATION",
        ):
            os.environ.pop(name, None)

    def tearDown(self):
        LoggingInstrumentor().uninstrument()
        self._env.stop()
        logging.basicConfig, logging.config.dictConfig, logging.config.fileConfig = self._saved_config_fns
        logging.setLogRecordFactory(self._saved_factory)
        self._root.handlers[:] = self._saved_handlers
        compat_sdk._installed_logging_handler = None

    def _otel_handlers(self):
        return [h for h in self._root.handlers if isinstance(h, compat_sdk.logging_handler_classes())]

    def test_handler_classes_available(self):
        # opentelemetry-instrumentation-logging is a distro dependency on every supported OpenTelemetry version.
        self.assertIsNotNone(compat_sdk._instrumentation_logging_handler_class())
        self.assertTrue(compat_sdk.logging_handler_classes())

    def test_create_handler_uses_sdk_handler_while_the_sdk_ships_one(self):
        sdk_class = compat_sdk._sdk_logging_handler_class()
        if sdk_class is None:
            self.skipTest("opentelemetry-sdk no longer ships a LoggingHandler")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            handler = compat_sdk.create_logging_handler(MagicMock())
        self.assertIsInstance(handler, sdk_class)

    def test_create_handler_without_sdk_handler_keeps_code_attributes(self):
        with patch.object(compat_sdk, "_sdk_logging_handler_class", return_value=None):
            handler = compat_sdk.create_logging_handler(MagicMock())
        self.assertIsInstance(handler, compat_sdk._instrumentation_logging_handler_class())
        self.assertTrue(handler._log_code_attributes)

    def test_create_handler_without_any_handler_raises(self):
        with patch.object(compat_sdk, "_sdk_logging_handler_class", return_value=None), patch.object(
            compat_sdk, "_instrumentation_logging_handler_class", return_value=None
        ):
            with self.assertRaises(ImportError):
                compat_sdk.create_logging_handler(MagicMock())

    def test_install_twice_keeps_one_handler(self):
        logs = _InMemoryLogs()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            compat_sdk.install_logging_handler(logs.provider)
            second = compat_sdk.install_logging_handler(logs.provider)
        self.assertEqual(self._otel_handlers(), [second])
        self.assertIs(compat_sdk.installed_logging_handler(), second)

    def test_install_replaces_handler_from_logging_instrumentor(self):
        logs = _InMemoryLogs()
        os.environ[compat_api.OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION] = "true"
        LoggingInstrumentor().instrument()
        self.assertEqual(len(self._otel_handlers()), 1)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            ours = compat_sdk.install_logging_handler(logs.provider)
        self.assertEqual(self._otel_handlers(), [ours])

    def test_handler_survives_logging_config_functions(self):
        logs = _InMemoryLogs()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            handler = compat_sdk.install_logging_handler(logs.provider)
        logging.basicConfig(force=True)
        logging.config.dictConfig({"version": 1, "disable_existing_loggers": False, "root": {"handlers": []}})
        self.assertIn(handler, self._root.handlers)

    def test_installed_handler_is_none_once_removed(self):
        logs = _InMemoryLogs()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            handler = compat_sdk.install_logging_handler(logs.provider)
        self._root.removeHandler(handler)
        self.assertIsNone(compat_sdk.installed_logging_handler())

    def test_logging_instrumentor_kwargs(self):
        kwargs = {"skip_dep_check": True}
        self.assertEqual(compat_sdk.logging_instrumentor_kwargs("logging", kwargs), kwargs)
        logs = _InMemoryLogs()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            compat_sdk.install_logging_handler(logs.provider)
        self.assertEqual(
            compat_sdk.logging_instrumentor_kwargs("logging", kwargs),
            {"skip_dep_check": True, "enable_log_auto_instrumentation": False},
        )
        self.assertEqual(kwargs, {"skip_dep_check": True})
        self.assertEqual(compat_sdk.logging_instrumentor_kwargs("flask", kwargs), kwargs)
        # An explicit caller choice wins.
        self.assertEqual(
            compat_sdk.logging_instrumentor_kwargs("logging", {"enable_log_auto_instrumentation": True}),
            {"enable_log_auto_instrumentation": True},
        )

    def test_logs_bridged_exactly_once_with_trace_context(self):
        """Distro handler + LoggingInstrumentor, for every combination of the two switches users set."""
        tracer = TracerProvider().get_tracer(__name__)
        app_logger = logging.getLogger("adot.compat.test")
        for legacy in (None, "true"):
            for log_auto in (None, "true", "false"):
                with self.subTest(legacy=legacy, log_auto=log_auto):
                    for name, value in (
                        (compat_api.OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED, legacy),
                        (compat_api.OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION, log_auto),
                    ):
                        if value is None:
                            os.environ.pop(name, None)
                        else:
                            os.environ[name] = value
                    logs = _InMemoryLogs()
                    with warnings.catch_warnings():
                        warnings.simplefilter("ignore", DeprecationWarning)
                        compat_sdk.install_logging_handler(logs.provider)
                    LoggingInstrumentor().instrument(
                        **compat_sdk.logging_instrumentor_kwargs("logging", {"skip_dep_check": True})
                    )
                    try:
                        self.assertEqual(len(self._otel_handlers()), 1)
                        with tracer.start_as_current_span("span") as span:
                            app_logger.warning("hello %s", "world")
                        records = [r for r in logs.records() if r.body == "hello world"]
                        self.assertEqual(len(records), 1)
                        self.assertEqual(records[0].trace_id, span.get_span_context().trace_id)
                        self.assertEqual(records[0].span_id, span.get_span_context().span_id)
                    finally:
                        LoggingInstrumentor().uninstrument()
                        for handler in self._otel_handlers():
                            self._root.removeHandler(handler)
                        compat_sdk._installed_logging_handler = None

    def test_distro_tells_logging_instrumentor_not_to_add_a_handler(self):
        from amazon.opentelemetry.distro.aws_opentelemetry_distro import AwsOpenTelemetryDistro

        logs = _InMemoryLogs()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            compat_sdk.install_logging_handler(logs.provider)
        instrumentor = MagicMock()
        entry_point = MagicMock()
        entry_point.name = "logging"
        entry_point.load.return_value = instrumentor
        AwsOpenTelemetryDistro().load_instrumentor(entry_point, skip_dep_check=True)
        instrumentor.return_value.instrument.assert_called_once_with(
            skip_dep_check=True, enable_log_auto_instrumentation=False
        )

        other = MagicMock()
        other.name = "flask"
        AwsOpenTelemetryDistro().load_instrumentor(other, skip_dep_check=True)
        other.load.return_value.return_value.instrument.assert_called_once_with(skip_dep_check=True)


if __name__ == "__main__":
    unittest.main()
