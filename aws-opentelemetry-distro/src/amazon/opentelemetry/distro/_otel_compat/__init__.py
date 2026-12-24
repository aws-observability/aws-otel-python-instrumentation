# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The one package where the distro touches private or relocating OpenTelemetry APIs.

Every other module imports these names from here. ``test_otel_private_imports.py`` fails the build if a module outside
this package imports a private (underscore) OpenTelemetry module or name that is not on its allowlist.

The point is that the same distro code imports, starts and behaves the same on the OpenTelemetry version it pins and on
the next one, so an upstream refactor breaks this package (and its tests) instead of breaking the app at import time.

Rules for this package:

- Detect features, never compare version strings: try the new location first and fall back to the old one.
- If a helper is small and only uses the standard library, keep a copy here instead of importing it.
- Own the names of environment variables instead of importing upstream's private constants.

Modules: ``api`` (opentelemetry-api only, safe for the Lambda lite SDK), ``sdk`` (SDK internals and the stdlib
logging bridge) and ``otlp`` (OTLP/HTTP exporter internals).
"""
