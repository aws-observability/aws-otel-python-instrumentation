# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Private or relocating OTLP/HTTP exporter names."""

import logging
import os

# ---------------------------------------------------------------------------------------------------------------------
# OTLP/HTTP exporter internals
# ---------------------------------------------------------------------------------------------------------------------

try:
    from opentelemetry.exporter.otlp.proto.http.log_exporter import DEFAULT_LOGS_EXPORT_PATH, OTLPLogExporter
except ImportError:  # exporter without the public log_exporter module
    from opentelemetry.exporter.otlp.proto.http._log_exporter import DEFAULT_LOGS_EXPORT_PATH, OTLPLogExporter

try:
    from opentelemetry.exporter.otlp.proto.http._common import _resolve_endpoint
except ImportError:  # pragma: no cover - exercised by test_otel_compat with the import blocked
    from opentelemetry.sdk.environment_variables import OTEL_EXPORTER_OTLP_ENDPOINT as _OTLP_ENDPOINT_ENV

    def _resolve_endpoint(endpoint_env_var: str, default_path: str) -> str:
        """Copy of the OTLP/HTTP exporters' endpoint resolution (signal env var, then base endpoint + path)."""
        endpoint = os.environ.get(endpoint_env_var)
        if endpoint:
            return endpoint
        base_endpoint = os.environ.get(_OTLP_ENDPOINT_ENV) or "http://localhost:4318/"
        return f"{base_endpoint.removesuffix('/')}/{default_path}"


try:
    from opentelemetry.exporter.otlp.proto.http._common import _resolve_compression
except ImportError:  # pragma: no cover - exercised by test_otel_compat with the import blocked
    from opentelemetry.exporter.otlp.proto.http import Compression as _Compression
    from opentelemetry.sdk.environment_variables import OTEL_EXPORTER_OTLP_COMPRESSION as _OTLP_COMPRESSION_ENV

    def _resolve_compression(compression_env_var: str):
        """Copy of the OTLP/HTTP exporters' compression resolution (signal env var, then the generic one)."""
        value = (os.environ.get(compression_env_var) or os.environ.get(_OTLP_COMPRESSION_ENV) or "none").lower().strip()
        try:
            return _Compression(value)
        except ValueError:
            logging.getLogger(__name__).warning("Unsupported compression type: %s", value)
            return _Compression.NoCompression


__all__ = ["DEFAULT_LOGS_EXPORT_PATH", "OTLPLogExporter", "_resolve_compression", "_resolve_endpoint"]
