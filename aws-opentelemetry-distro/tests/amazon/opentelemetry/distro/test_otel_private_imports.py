# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Keeps private OpenTelemetry imports inside amazon.opentelemetry.distro._otel_compat.

A private import is ``from opentelemetry.<...> import name`` (or ``import opentelemetry.<...>``) where a module segment
or the imported name starts with an underscore. Upstream can move or delete these in any release, and when that
happens the distro must fail in one place that has a fallback, not at import time of some unrelated module.

If this test fails: import the name from ``_otel_compat`` (add it there, with a fallback if one is possible), or, if it
is genuinely low risk, add it to the allowlist below with the reason.
"""

import ast
import unittest
from pathlib import Path
from typing import Iterator, NamedTuple, Optional

import amazon.opentelemetry.distro.version as _distro_version

DISTRO_ROOT = Path(_distro_version.__file__).resolve().parent
COMPAT_PACKAGE = "_otel_compat"

# Private module prefixes allowed in every module.
ALLOWED_MODULE_PREFIXES = {
    # Generated semantic-convention constants. Upstream renames them through deprecation, and a removed one breaks at
    # import in the module that uses it, which the latest-OpenTelemetry test job catches.
    "opentelemetry.semconv._incubating": "generated semconv constants",
}

# Private names allowed in every module, as (module, name).
ALLOWED_NAMES = {
    # Context keys every contrib instrumentation imports; changing them would break all of contrib.
    ("opentelemetry.context", "_SUPPRESS_INSTRUMENTATION_KEY"): "context key shared by all instrumentations",
    ("opentelemetry.trace.propagation", "_SPAN_KEY"): "context key of the current span",
}

# Private module prefixes allowed only below a directory of the distro, as {directory: {prefix: reason}}.
ALLOWED_MODULE_PREFIXES_IN = {
    # The patches monkeypatch contrib's botocore instrumentation internals by design. They pin to the contrib
    # release and are covered by the patch tests.
    "patches": {"opentelemetry.instrumentation.botocore": "patches extend contrib botocore internals"},
}


class _PrivateImport(NamedTuple):
    path: str
    line: int
    module: str
    name: Optional[str]

    def __str__(self):
        target = f"{self.module}.{self.name}" if self.name else self.module
        return f"{self.path}:{self.line}: {target}"


def _is_private(segment: str) -> bool:
    return segment.startswith("_") and not segment.startswith("__")


def _private_imports(path: Path) -> Iterator[_PrivateImport]:
    relative = path.relative_to(DISTRO_ROOT).as_posix()
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.level or not node.module or node.module.split(".")[0] != "opentelemetry":
                continue
            private_module = any(_is_private(segment) for segment in node.module.split("."))
            for alias in node.names:
                if private_module or _is_private(alias.name):
                    yield _PrivateImport(relative, node.lineno, node.module, alias.name)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                segments = alias.name.split(".")
                if segments[0] == "opentelemetry" and any(_is_private(segment) for segment in segments):
                    yield _PrivateImport(relative, node.lineno, alias.name, None)


def _is_allowed(found: _PrivateImport) -> bool:
    if found.path.split("/")[0] == COMPAT_PACKAGE:
        return True
    if any(found.module.startswith(prefix) for prefix in ALLOWED_MODULE_PREFIXES):
        return True
    if (found.module, found.name) in ALLOWED_NAMES:
        return True
    for directory, prefixes in ALLOWED_MODULE_PREFIXES_IN.items():
        if found.path.startswith(directory + "/") and any(found.module.startswith(p) for p in prefixes):
            return True
    return False


def _all_private_imports():
    return [found for path in sorted(DISTRO_ROOT.rglob("*.py")) for found in _private_imports(path)]


class TestOtelPrivateImports(unittest.TestCase):
    def test_private_opentelemetry_imports_only_in_compat_package(self):
        offenders = [str(found) for found in _all_private_imports() if not _is_allowed(found)]
        self.assertEqual(
            offenders,
            [],
            "Private OpenTelemetry imports outside amazon/opentelemetry/distro/_otel_compat. Import them from "
            "_otel_compat instead, or allowlist them in test_otel_private_imports.py:\n  " + "\n  ".join(offenders),
        )

    def test_allowlisted_names_are_still_used(self):
        used = {(found.module, found.name) for found in _all_private_imports()}
        stale = [f"{module}.{name}" for module, name in ALLOWED_NAMES if (module, name) not in used]
        self.assertEqual(stale, [], "Remove allowlist entries that no module imports any more.")

    def test_scanner_finds_private_imports(self):
        """The scanner itself must see the imports the compat package exists for."""
        compat = [found for found in _all_private_imports() if found.path.startswith(COMPAT_PACKAGE + "/")]
        modules = {found.module for found in compat}
        self.assertIn("opentelemetry.sdk._configuration", modules)
        self.assertTrue(all(_is_allowed(found) for found in compat))

    def test_scanner_rejects_private_import_elsewhere(self):
        self.assertFalse(_is_allowed(_PrivateImport("x.py", 1, "opentelemetry.sdk._configuration", "_get_sampler")))
        self.assertFalse(_is_allowed(_PrivateImport("x.py", 1, "opentelemetry.sdk._logs", "LoggerProvider")))
        self.assertFalse(_is_allowed(_PrivateImport("x.py", 1, "opentelemetry.sdk.environment_variables", "_X")))
        self.assertFalse(
            _is_allowed(_PrivateImport("exporter/x.py", 1, "opentelemetry.instrumentation.botocore", "_x"))
        )
        self.assertTrue(_is_allowed(_PrivateImport("patches/x.py", 1, "opentelemetry.instrumentation.botocore", "_x")))
        self.assertTrue(_is_allowed(_PrivateImport("x.py", 1, "opentelemetry.semconv._incubating.attributes", "A")))
