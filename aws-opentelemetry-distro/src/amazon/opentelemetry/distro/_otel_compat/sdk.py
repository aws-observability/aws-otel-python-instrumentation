# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Private or relocating opentelemetry-sdk names, and the standard-library logging bridge."""

# pylint: disable=import-outside-toplevel,wrong-import-position

import inspect
import logging
import logging.config
import warnings
from typing import Callable, Optional

from amazon.opentelemetry.distro._otel_compat.api import (
    LOGGING_INSTRUMENTOR_ENTRY_POINT,
    LOGGING_INSTRUMENTOR_HANDLER_KWARG,
)

# SDK internals with no public equivalent. These have no fallback: if one moves, this import fails first and the
# latest-OpenTelemetry CI job points here.
from opentelemetry.sdk._configuration import (
    _get_exporter_names,
    _get_id_generator,
    _get_sampler,
    _import_exporters,
    _import_id_generator,
    _import_sampler,
    _OTelSDKConfigurator,
)
from opentelemetry.sdk._shared_internal import BatchExportStrategy

try:
    from opentelemetry.sdk.logs import LoggerProvider, ReadableLogRecord
    from opentelemetry.sdk.logs.export import BatchLogRecordProcessor, ConsoleLogRecordExporter
except ImportError:  # opentelemetry-sdk without the public logs module
    from opentelemetry.sdk._logs import LoggerProvider, ReadableLogRecord
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor, ConsoleLogRecordExporter

try:
    from opentelemetry.sdk.logs.export import LogRecordExporter, LogRecordExportResult
except ImportError:
    try:
        from opentelemetry.sdk._logs.export import LogRecordExporter, LogRecordExportResult
    except ImportError:  # SDKs that still used the LogExporter / LogExportResult names
        from opentelemetry.sdk._logs.export import LogExporter as LogRecordExporter
        from opentelemetry.sdk._logs.export import LogExportResult as LogRecordExportResult

# ---------------------------------------------------------------------------------------------------------------------
# Standard-library logging bridge
#
# opentelemetry-sdk <= 1.45 ships a deprecated LoggingHandler. opentelemetry-sdk 1.46 removed it, and the bridge now
# lives only in opentelemetry-instrumentation-logging (which already ships it in 0.66b*). The distro keeps exactly one
# handler on the root logger in both cases:
#
# - When OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED=true the distro installs the handler itself, right after it
#   creates the LoggerProvider, and records that it did.
# - The distro then loads LoggingInstrumentor with enable_log_auto_instrumentation=False so that it never adds a second
#   one, even if upstream stops honouring OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED or the user sets
#   OTEL_PYTHON_LOG_AUTO_INSTRUMENTATION=true. LoggingInstrumentor still injects trace context into log records.
# - Otherwise the distro installs nothing and LoggingInstrumentor behaves as upstream intends.
# ---------------------------------------------------------------------------------------------------------------------

_installed_logging_handler: Optional[logging.Handler] = None


def _sdk_logging_handler_class():
    """The SDK's own LoggingHandler on SDKs that still ship one, else None."""
    with warnings.catch_warnings():
        # opentelemetry-sdk 1.46 deprecates the opentelemetry.sdk._logs module (and no longer has the handler).
        warnings.simplefilter("ignore", DeprecationWarning)
        try:
            from opentelemetry.sdk._logs import LoggingHandler
        except ImportError:
            return None
    return LoggingHandler


def _instrumentation_logging_handler_class():
    """opentelemetry-instrumentation-logging's LoggingHandler, else None."""
    try:
        from opentelemetry.instrumentation.logging.handler import LoggingHandler
    except ImportError:
        return None
    return LoggingHandler


def logging_handler_classes() -> tuple:
    """Every OpenTelemetry LoggingHandler class available in this environment."""
    return tuple(cls for cls in (_sdk_logging_handler_class(), _instrumentation_logging_handler_class()) if cls)


def create_logging_handler(logger_provider, level: int = logging.NOTSET) -> logging.Handler:
    """Create the OpenTelemetry logging handler for ``logger_provider``.

    Prefers the SDK's handler while the SDK still ships it, because that is the handler this distro has always used
    and it keeps the emitted records unchanged. Without it, uses opentelemetry-instrumentation-logging's handler and
    asks it for the code.* attributes the SDK handler always added.
    """
    handler_class = _sdk_logging_handler_class()
    kwargs = {}
    if handler_class is None:
        handler_class = _instrumentation_logging_handler_class()
        if handler_class is None:
            raise ImportError(
                "No OpenTelemetry logging handler is available: install opentelemetry-instrumentation-logging."
            )
        if "log_code_attributes" in inspect.signature(handler_class.__init__).parameters:
            kwargs["log_code_attributes"] = True
    return handler_class(level=level, logger_provider=logger_provider, **kwargs)


def install_logging_handler(logger_provider) -> logging.Handler:
    """Attach exactly one OpenTelemetry logging handler for ``logger_provider`` to the root logger.

    An OpenTelemetry LoggingHandler that is already on the root logger is replaced, so calling this again (or after
    something else installed one) never leaves two handlers bridging the same records.
    """
    global _installed_logging_handler  # pylint: disable=global-statement
    root = logging.getLogger()
    handler_classes = logging_handler_classes()
    for existing in list(root.handlers):
        if handler_classes and isinstance(existing, handler_classes):
            root.removeHandler(existing)
    handler = create_logging_handler(logger_provider)
    root.addHandler(handler)
    _overwrite_logging_config_fns(handler)
    _installed_logging_handler = handler
    return handler


def installed_logging_handler() -> Optional[logging.Handler]:
    """The handler installed by :func:`install_logging_handler`, if it is still on the root logger."""
    handler = _installed_logging_handler
    if handler is not None and handler in logging.getLogger().handlers:
        return handler
    return None


def _overwrite_logging_config_fns(handler: logging.Handler) -> None:
    """Keep ``handler`` on the root logger across logging.basicConfig / dictConfig / fileConfig.

    Copy of the helper both opentelemetry-sdk (<= 1.45) and opentelemetry-instrumentation-logging ship privately.
    """
    root = logging.getLogger()

    def wrapper(config_fn: Callable) -> Callable:
        def overwritten_config_fn(*args, **kwargs):
            removed_handler = False
            # The logging config functions may remove or replace root handlers. Take ours off and put it back.
            if handler in root.handlers:
                removed_handler = True
                root.handlers.remove(handler)
            try:
                config_fn(*args, **kwargs)
            finally:
                if removed_handler:
                    root.addHandler(handler)

        return overwritten_config_fn

    logging.config.fileConfig = wrapper(logging.config.fileConfig)
    logging.config.dictConfig = wrapper(logging.config.dictConfig)
    logging.basicConfig = wrapper(logging.basicConfig)


def logging_instrumentor_kwargs(entry_point_name: str, kwargs: dict) -> dict:
    """Keyword arguments for loading ``entry_point_name`` so the logging bridge stays single.

    When the distro already installed a handler, LoggingInstrumentor is told not to install its own.
    """
    if entry_point_name == LOGGING_INSTRUMENTOR_ENTRY_POINT and installed_logging_handler() is not None:
        kwargs = dict(kwargs)
        kwargs.setdefault(LOGGING_INSTRUMENTOR_HANDLER_KWARG, False)
    return kwargs


__all__ = [
    "BatchExportStrategy",
    "BatchLogRecordProcessor",
    "ConsoleLogRecordExporter",
    "LogRecordExportResult",
    "LogRecordExporter",
    "LoggerProvider",
    "ReadableLogRecord",
    "_OTelSDKConfigurator",
    "_get_exporter_names",
    "_get_id_generator",
    "_get_sampler",
    "_import_exporters",
    "_import_id_generator",
    "_import_sampler",
    "create_logging_handler",
    "install_logging_handler",
    "installed_logging_handler",
    "logging_handler_classes",
    "logging_instrumentor_kwargs",
]
