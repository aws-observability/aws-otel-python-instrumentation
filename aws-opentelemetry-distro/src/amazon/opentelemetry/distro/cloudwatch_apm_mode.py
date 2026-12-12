# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""``CLOUDWATCH_APM_MODE``: which CloudWatch application performance monitoring (APM) metrics are emitted with
Application Signals enabled.

- ``v1`` (default): Application Signals metrics to the Application Signals endpoint (:4316). Unchanged behavior.
- ``dual``: ``v1`` plus the span metrics of the bundled CloudWatch plugin for OpenTelemetry
  (``traces.span.metrics.*``) through the OTLP metrics exporter (:4318).
- ``v2``: only the span metrics through the OTLP metrics exporter (:4318), and traces to the OTLP endpoint (:4318).
  No Application Signals metrics.

The mode is only read when Application Signals is enabled, and is ignored on AWS Lambda.
"""

import os
from enum import Enum
from logging import Logger, getLogger
from typing import Optional

CLOUDWATCH_APM_MODE_CONFIG = "CLOUDWATCH_APM_MODE"

_logger: Logger = getLogger(__name__)


class CloudWatchApmMode(Enum):
    V1 = "v1"
    DUAL = "dual"
    V2 = "v2"

    @property
    def emits_application_signals_metrics(self) -> bool:
        """Whether this mode emits the Application Signals metrics (AwsSpanMetricsProcessor)."""
        return self is not CloudWatchApmMode.V2

    @property
    def emits_span_metrics(self) -> bool:
        """Whether this mode registers the CloudWatch plugin's span metrics."""
        return self is not CloudWatchApmMode.V1

    @property
    def config_value(self) -> str:
        """The value as set in ``CLOUDWATCH_APM_MODE``."""
        return self.value


def is_apm_mode_set() -> bool:
    """Whether ``CLOUDWATCH_APM_MODE`` is set to a non-empty value."""
    return bool(os.environ.get(CLOUDWATCH_APM_MODE_CONFIG, "").strip())


def resolve_apm_mode() -> CloudWatchApmMode:
    """The configured mode, without logging. Unset, empty and unknown values resolve to ``v1``; case-insensitive."""
    mode = _parse(os.environ.get(CLOUDWATCH_APM_MODE_CONFIG))
    return mode if mode is not None else CloudWatchApmMode.V1


def resolve_apm_mode_and_warn() -> CloudWatchApmMode:
    """Like ``resolve_apm_mode``, but logs a warning for an unknown value."""
    value = os.environ.get(CLOUDWATCH_APM_MODE_CONFIG)
    mode = _parse(value)
    if mode is None:
        _logger.warning(
            'Invalid %s value "%s"; expected v1, dual or v2. Using v1.',
            CLOUDWATCH_APM_MODE_CONFIG,
            value,
        )
        return CloudWatchApmMode.V1
    return mode


def _parse(value: Optional[str]) -> Optional[CloudWatchApmMode]:
    """None for an unknown value; ``v1`` for unset or empty."""
    if value is None or not value.strip():
        return CloudWatchApmMode.V1
    normalized = value.strip().lower()
    for mode in CloudWatchApmMode:
        if mode.value == normalized:
            return mode
    return None
