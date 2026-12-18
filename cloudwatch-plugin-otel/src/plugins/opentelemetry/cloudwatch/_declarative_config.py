# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The plugin's settings from OpenTelemetry declarative configuration (the YAML file in ``OTEL_CONFIG_FILE``).

The plugin owns the ``cloudwatch`` mapping of the language-specific instrumentation section::

    instrumentation/development:
      python:
        cloudwatch:
          response_peer:
            send: true
            read: true

Each feature reads its keys with ``cloudwatch_setting(("feature", "key"))``; a feature that also has an
environment variable uses it when the key is absent (YAML wins, the environment variable is the fallback).

The file is read once per process, on first use:

* with the ``opentelemetry-configuration`` package (the parser, schema validation and ``${VAR}`` substitution the
  SDK uses for the same file) when it is importable;
* otherwise with PyYAML, applying the spec's substitution (``${VAR}``, ``${env:VAR}``, ``${VAR:-default}``, ``$$``
  escape) to string values, and re-typing an unquoted value that is exactly one reference, as the SDK loader does;
* otherwise not at all (one warning).

Neither package is a dependency. A file that cannot be read or parsed logs one warning and counts as absent; this
module never raises.

``CloudWatchConfigInstrumentor`` is the no-op ``opentelemetry_instrumentor`` entry point named ``cloudwatch``.
``opentelemetry-configuration`` loads one instrumentor per key under ``instrumentation/development.python`` and
warns "Plugin 'cloudwatch' not found" without it.
"""

import logging
import os
import re
import threading
from typing import Any, Collection, Dict, Optional, Sequence

from opentelemetry.instrumentation.instrumentor import BaseInstrumentor

OTEL_CONFIG_FILE = "OTEL_CONFIG_FILE"
SECTION = ("instrumentation/development", "python", "cloudwatch")
SECTION_NAME = ".".join(SECTION)

_LOGGER = logging.getLogger("plugins.opentelemetry.cloudwatch")
_lock = threading.Lock()
_cached: Optional[Dict[str, Any]] = None

# Spec env substitution (PyYAML fallback only).
_REFERENCE = re.compile(r"\$\{([^}]+)\}")
_ENV_SUBSTITUTION = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)(?::-(.*))?", re.DOTALL)
_STANDALONE_REFERENCE = re.compile(r"\A\$\{(?:env:)?[A-Za-z_][A-Za-z0-9_]*(?::-[^}]*)?\}\Z")
_YAML_STR_TAG = "tag:yaml.org,2002:str"


def substitute(text: str) -> str:
    """``${VAR}`` / ``${env:VAR}`` (empty if unset), ``${VAR:-default}`` (if unset or empty), ``$$`` -> ``$``.
    Raises ``ValueError`` for any other reference, such as ``${VAR:?err}``."""

    def replace(match: "re.Match[str]") -> str:
        content = match.group(1)
        found = _ENV_SUBSTITUTION.fullmatch(content)
        if found is None and content.startswith("env:"):
            found = _ENV_SUBSTITUTION.fullmatch(content[len("env:") :])
        if found is None:
            raise ValueError(f"invalid substitution reference {match.group(0)!r}")
        name, default = found.groups()
        value = os.environ.get(name)
        if not value and default is not None:
            return default
        return value or ""

    return "$".join(_REFERENCE.sub(replace, segment) for segment in text.split("$$"))


def _substitute_nodes(node, loader, visited) -> None:
    import yaml  # pylint: disable=import-outside-toplevel

    if id(node) in visited:  # anchors and aliases share a node: substitute it once
        return
    visited.add(id(node))
    if isinstance(node, yaml.ScalarNode):
        if node.tag == _YAML_STR_TAG:
            raw = node.value
            node.value = substitute(raw)
            if node.style is None and _STANDALONE_REFERENCE.match(raw):
                node.tag = loader.resolve(yaml.ScalarNode, node.value, (True, False))
    elif isinstance(node, yaml.SequenceNode):
        for item in node.value:
            _substitute_nodes(item, loader, visited)
    elif isinstance(node, yaml.MappingNode):
        for _key, value in node.value:  # values only: keys are never substituted
            _substitute_nodes(value, loader, visited)


def _read_with_pyyaml(path: str) -> Dict[str, Any]:
    import yaml  # pylint: disable=import-outside-toplevel

    with open(path, encoding="utf-8") as config_file:
        loader = yaml.SafeLoader(config_file.read())
    try:
        root = loader.get_single_node()
        if root is None:
            return {}
        _substitute_nodes(root, loader, set())
        document = loader.construct_document(root)
    finally:
        loader.dispose()
    section = document
    for key in SECTION:
        if section is None:
            return {}
        if not isinstance(section, dict):
            raise ValueError(f"{key!r} is not under a mapping")
        section = section.get(key)
    if section is None:
        return {}
    if not isinstance(section, dict):
        raise ValueError(f"{SECTION_NAME} is not a mapping")
    return section


def _read_with_configuration_package(load_config_file, path: str) -> Dict[str, Any]:
    instrumentation = getattr(load_config_file(path), "instrumentation_development", None)
    python = getattr(instrumentation, "python", None) or {}
    return dict(python.get(SECTION[-1]) or {})


def _read(path: str) -> Dict[str, Any]:
    try:
        # pylint: disable-next=import-outside-toplevel
        from opentelemetry.configuration import load_config_file
    except Exception:  # pylint: disable=broad-exception-caught
        load_config_file = None  # not installed (ImportError), or broken: then the SDK cannot use the file either
    if load_config_file is not None:
        return _read_with_configuration_package(load_config_file, path)
    try:
        import yaml  # pylint: disable=import-outside-toplevel,unused-import # noqa: F401
    except ImportError:
        _LOGGER.warning(
            "CW-PLUGIN: %s=%s is set, but neither opentelemetry-configuration nor PyYAML is installed; %s settings "
            "in it are ignored",
            OTEL_CONFIG_FILE,
            path,
            SECTION_NAME,
        )
        return {}
    return _read_with_pyyaml(path)


def cloudwatch_section() -> Dict[str, Any]:
    """The ``cloudwatch`` mapping of the file in ``OTEL_CONFIG_FILE`` ({} without one). Read once per process."""
    global _cached  # pylint: disable=global-statement
    with _lock:
        if _cached is None:
            path = os.environ.get(OTEL_CONFIG_FILE, "").strip()
            section: Dict[str, Any] = {}
            if path:
                try:
                    section = _read(path)
                except Exception:  # pylint: disable=broad-exception-caught
                    _LOGGER.warning(
                        "CW-PLUGIN: cannot read %s from %s=%s; using environment variables and defaults",
                        SECTION_NAME,
                        OTEL_CONFIG_FILE,
                        path,
                        exc_info=True,
                    )
            _cached = section
        return _cached


def cloudwatch_setting(path: Sequence[str], default: Any = None) -> Any:
    """The value at ``path`` under the ``cloudwatch`` mapping, e.g. ``("response_peer", "send")``; ``default``
    when the file, a mapping on the way or the key is missing, or the value is null."""
    value: Any = cloudwatch_section()
    for key in path:
        if not isinstance(value, dict):
            return default
        value = value.get(key)
    return default if value is None else value


def reset_cache() -> None:
    """Forget the file read so the next call reads it again (tests)."""
    global _cached  # pylint: disable=global-statement
    with _lock:
        _cached = None


class CloudWatchConfigInstrumentor(BaseInstrumentor):
    """Does nothing: features read their settings with ``cloudwatch_setting``. It exists so that
    ``opentelemetry-configuration`` finds an instrumentor for the ``cloudwatch`` key. ``instrument()`` is silent
    when called again, because in YAML mode both that package and ``opentelemetry-instrument`` call it."""

    def instrumentation_dependencies(self) -> Collection[str]:  # pylint: disable=no-self-use
        return []

    def instrument(self, **kwargs: Any) -> None:  # the YAML options arrive here; ignored on purpose
        # pylint: disable-next=attribute-defined-outside-init
        self._is_instrumented_by_opentelemetry = True

    def _instrument(self, **kwargs: Any) -> None:  # pylint: disable=no-self-use
        return None

    def _uninstrument(self, **kwargs: Any) -> None:  # pylint: disable=no-self-use
        return None
