# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""A copy of the span metrics processor of the CloudWatch plugin for OpenTelemetry (``cloudwatch-plugin-otel``).

The distro registers it itself with ``CLOUDWATCH_APM_MODE=dual`` or ``v2``. Only the modules below are copied, with
no entry points, so installing the distro never activates the plugin. ``version.py`` and ``span_metrics/*.py`` are
byte-for-byte copies of ``cloudwatch-plugin-otel/src/plugins/opentelemetry/cloudwatch/`` (``test_vendored_span_metrics``
fails when they drift); change them in the plugin first, then copy them here with
``scripts/sync_cloudwatch_span_metrics.sh``. This is not a public API.
"""
