# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Shared response peer helpers: the header, value validation, the own service name and a patch registry."""

import importlib.util
import logging
import os
import re
from typing import Any, Callable, List, Optional, Tuple

from plugins.opentelemetry.cloudwatch.span_metrics._constants import PEER_SERVICE_NAME

from opentelemetry import trace

LOGGER = logging.getLogger("plugins.opentelemetry.cloudwatch.response_peer")

RESPONSE_HEADER = "x-otel-service-name"
PEER_ATTRIBUTE = PEER_SERVICE_NAME
_VALID_NAME = re.compile(r"[A-Za-z0-9._-]{1,128}")

# Marks a wrapper the plugin installed, so a second install is a no-op.
MARKER = "_cw_response_peer"


def sanitize(raw: Any) -> Optional[str]:
    """The first comma-separated value, stripped, if it is 1-128 of ``[A-Za-z0-9._-]``; otherwise None."""
    if raw is None:
        return None
    if isinstance(raw, bytes):
        raw = raw.decode("latin-1")
    value = str(raw).split(",", 1)[0].strip()
    return value if _VALID_NAME.fullmatch(value) else None


def header_value(headers: Any) -> Optional[str]:
    """The sanitized ``x-otel-service-name`` from a header mapping (case-insensitive or not) or a list of pairs."""
    if headers is None:
        return None
    try:
        getter = getattr(headers, "get", None)
        if getter is not None:
            raw = getter(RESPONSE_HEADER)
            if raw is None:  # a case-sensitive mapping
                raw = getter(RESPONSE_HEADER.title())
            return sanitize(raw)
        for key, value in headers:
            key = key.decode("latin-1") if isinstance(key, bytes) else str(key)
            if key.lower() == RESPONSE_HEADER:
                return sanitize(value)
    except Exception:  # pylint: disable=broad-exception-caught
        LOGGER.debug("response peer: header lookup failed", exc_info=True)
    return None


_own_name: List[str] = []  # cached once found


def own_service_name() -> Optional[str]:
    """``service.name`` of the global SDK TracerProvider's resource, sanitized, or None. An unset name (the SDK
    default ``unknown_service:python``) fails validation, so the plugin never advertises it."""
    if _own_name:
        return _own_name[0]
    resource = getattr(trace.get_tracer_provider(), "resource", None)
    if resource is None:
        return None
    name = sanitize(resource.attributes.get("service.name"))
    if name is not None and not name.startswith("unknown_service"):
        _own_name.append(name)
        return name
    return None


def reset_own_service_name() -> None:
    _own_name.clear()


def instrumentation_disabled(entry_point_name: str) -> bool:
    """Whether OTEL_PYTHON_DISABLED_INSTRUMENTATIONS lists ``entry_point_name`` (or "*")."""
    disabled = [name.strip() for name in os.environ.get("OTEL_PYTHON_DISABLED_INSTRUMENTATIONS", "").split(",")]
    return entry_point_name in disabled or "*" in disabled


def module_available(name: str) -> bool:
    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ValueError):
        return False


def is_ours(obj: Any) -> bool:
    return getattr(obj, MARKER, False) is True


# (owner, attribute, original, owner had the attribute in its own __dict__)
_PATCHES: List[Tuple[Any, str, Any, bool]] = []


def patch(owner: Any, attribute: str, make_wrapper: Callable[[Any], Any]) -> bool:
    """Replaces ``owner.attribute`` with ``make_wrapper(original)``, unless it is already one of ours. Recorded for
    ``restore_patches``."""
    original = getattr(owner, attribute)
    if is_ours(original):
        return False
    wrapper = make_wrapper(original)
    setattr(wrapper, MARKER, True)
    own = attribute in getattr(owner, "__dict__", {})
    setattr(owner, attribute, wrapper)
    _PATCHES.append((owner, attribute, original, own))
    return True


def restore_patches() -> None:
    """Undoes every ``patch``, newest first. Something that wrapped one of our wrappers later loses its wrap."""
    while _PATCHES:
        owner, attribute, original, own = _PATCHES.pop()
        if own or not isinstance(owner, type):
            setattr(owner, attribute, original)
        else:
            delattr(owner, attribute)
