# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The distro bundles the CloudWatch plugin's span metrics processor for CLOUDWATCH_APM_MODE. The bundled files must
stay byte-for-byte copies of the plugin's; run scripts/sync_cloudwatch_span_metrics.sh after changing the plugin."""

import os
from importlib.metadata import distribution
from pathlib import Path
from unittest import TestCase

import amazon.opentelemetry.distro._vendor.cloudwatch_plugin as vendored
from amazon.opentelemetry.distro._vendor.cloudwatch_plugin.span_metrics import SpanMetricsConnector
from amazon.opentelemetry.distro.always_record_sampler import AlwaysRecordSampler

_REPO_ROOT = Path(__file__).resolve().parents[5]
_PLUGIN_SOURCE = _REPO_ROOT / "cloudwatch-plugin-otel" / "src" / "plugins" / "opentelemetry" / "cloudwatch"
_VENDORED_FILES = (
    "version.py",
    os.path.join("span_metrics", "__init__.py"),
    os.path.join("span_metrics", "_constants.py"),
    os.path.join("span_metrics", "connector.py"),
)


class TestVendoredSpanMetrics(TestCase):
    def test_vendored_files_match_the_plugin(self):
        if not _PLUGIN_SOURCE.is_dir():
            self.skipTest(f"cloudwatch-plugin-otel sources not found at {_PLUGIN_SOURCE}")
        vendored_root = Path(vendored.__file__).resolve().parent
        for relative in _VENDORED_FILES:
            with self.subTest(file=relative):
                self.assertEqual(
                    (vendored_root / relative).read_bytes(),
                    (_PLUGIN_SOURCE / relative).read_bytes(),
                    f"{relative} differs from cloudwatch-plugin-otel; run scripts/sync_cloudwatch_span_metrics.sh",
                )

    def test_only_the_span_metrics_modules_are_bundled(self):
        vendored_root = Path(vendored.__file__).resolve().parent
        self.assertEqual(
            sorted(str(path.relative_to(vendored_root)) for path in vendored_root.rglob("*.py")),
            sorted(["__init__.py", *_VENDORED_FILES]),
        )

    def test_names_the_plugin_matches_stay_stable(self):
        # cloudwatch-plugin-otel recognizes ADOT's sampler by its qualified name (so it does not wrap it again) and the
        # bundled processor by its class name (so it does not add a second one). Renaming either breaks that.
        sampler_name = f"{AlwaysRecordSampler.__module__}.{AlwaysRecordSampler.__qualname__}"
        self.assertEqual(sampler_name, "amazon.opentelemetry.distro.always_record_sampler.AlwaysRecordSampler")
        # The plugin matches its own connector class name, the same as the bundled byte-for-byte copy's.
        self.assertEqual(SpanMetricsConnector.__name__, "SpanMetricsConnector")
        instrumentor = _PLUGIN_SOURCE / "span_metrics" / "instrumentor.py"
        if instrumentor.is_file():
            self.assertIn(f'"{sampler_name}"', instrumentor.read_text(encoding="utf-8"))

    def test_no_entry_point_activates_the_bundled_copy(self):
        # Only ADOT registers the bundled processor, for dual and v2; installing the distro must not activate it.
        entry_points = distribution("aws-opentelemetry-distro").entry_points
        self.assertTrue(entry_points)
        for entry_point in entry_points:
            self.assertNotIn("_vendor", entry_point.value)
            self.assertFalse(entry_point.value.startswith("plugins."))
