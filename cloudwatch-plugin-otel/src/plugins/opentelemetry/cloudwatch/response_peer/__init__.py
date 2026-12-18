# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Response peer: the callee names itself in the response, the caller records the name (a pre step).

* Server side (``server``): every HTTP response carries ``x-otel-service-name: <own service.name>`` (gRPC: the
  same key in the initial metadata). The name comes from the SDK resource; without a real ``service.name`` (unset,
  or ``unknown_service*``) no header is sent.
* Client side (``clients``): the caller reads it (first comma-separated value, ``[A-Za-z0-9._-]{1,128}``) and sets
  ``service.peer.name`` on its CLIENT span and on the upstream ``http.client.*`` metrics. Span metrics copy the
  attribute, so each client series is a service graph edge without traces.

The span metrics instrumentor makes unsampled spans RECORD_ONLY, so they get the attribute too.

Switches, read once at start-up (a side that is off installs nothing at all). Each is the key under
``instrumentation/development.python.cloudwatch.response_peer`` in the declarative configuration file
(``OTEL_CONFIG_FILE``, see ``_declarative_config``); when the key is absent, the environment variable; when that is
unset, the default:

* ``send`` / ``CW_PLUGIN_RESPONSE_PEER_SEND`` (default ``false``): the server side. Off by default because the
  header tells every caller, including external ones, the service's name; turn it on for internal services.
* ``read`` / ``CW_PLUGIN_RESPONSE_PEER_READ`` (default ``true``): the client side.

A value is a boolean or the string ``true``/``false`` (case-insensitive); anything else logs a warning and the next
source applies.
"""

import os
from typing import Any, Optional

from plugins.opentelemetry.cloudwatch import _declarative_config
from plugins.opentelemetry.cloudwatch.response_peer import _common

CW_PLUGIN_RESPONSE_PEER_SEND = "CW_PLUGIN_RESPONSE_PEER_SEND"
CW_PLUGIN_RESPONSE_PEER_READ = "CW_PLUGIN_RESPONSE_PEER_READ"
CONFIG_SECTION = "response_peer"  # under instrumentation/development.python.cloudwatch
# environment variable -> (YAML key, default)
_SWITCHES = {CW_PLUGIN_RESPONSE_PEER_SEND: ("send", False), CW_PLUGIN_RESPONSE_PEER_READ: ("read", True)}


def _as_bool(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().lower() in ("true", "false"):
        return value.strip().lower() == "true"
    return None


def _switch(name: str) -> bool:
    """The YAML key, else the environment variable, else the default; an invalid value warns and is skipped."""
    key, default = _SWITCHES[name]
    configured = _declarative_config.cloudwatch_setting((CONFIG_SECTION, key))
    if configured is not None:
        parsed = _as_bool(configured)
        if parsed is not None:
            return parsed
        _common.LOGGER.warning(
            "CW-PLUGIN: invalid %s.%s.%s=%r in %s; using %s or the default",
            _declarative_config.SECTION_NAME,
            CONFIG_SECTION,
            key,
            configured,
            _declarative_config.OTEL_CONFIG_FILE,
            name,
        )
    raw = os.environ.get(name, "")
    parsed = _as_bool(raw)
    if parsed is not None:
        return parsed
    if raw.strip():
        _common.LOGGER.warning("CW-PLUGIN: invalid %s=%r; using %s", name, raw, str(default).lower())
    return default


def send_enabled() -> bool:
    """The server side: ``send``, else ``CW_PLUGIN_RESPONSE_PEER_SEND`` (default false)."""
    return _switch(CW_PLUGIN_RESPONSE_PEER_SEND)


def read_enabled() -> bool:
    """The client side: ``read``, else ``CW_PLUGIN_RESPONSE_PEER_READ`` (default true)."""
    return _switch(CW_PLUGIN_RESPONSE_PEER_READ)


def enabled() -> bool:
    """False with ``OTEL_SDK_DISABLED=true`` (no SDK, so no service name) or when both sides are switched off."""
    if os.environ.get("OTEL_SDK_DISABLED", "").strip().lower() == "true":
        return False
    return send_enabled() or read_enabled()


def install() -> str:
    """Installs the server and client side; returns a summary such as ``server=propagator,flask; clients=requests``."""
    # pylint: disable-next=import-outside-toplevel
    from plugins.opentelemetry.cloudwatch.response_peer import clients, server

    parts = []
    for side, module, on in (("server", server, send_enabled()), ("clients", clients, read_enabled())):
        if not on:
            parts.append(f"{side}=off")
            continue
        try:
            parts.append(f"{side}={','.join(module.install()) or 'none'}")
        except Exception:  # pylint: disable=broad-exception-caught
            _common.LOGGER.warning("CW-PLUGIN: response peer %s setup failed", side, exc_info=True)
            parts.append(f"{side}=failed")
    return "; ".join(parts)


def uninstall() -> None:
    """Best effort undo of ``install`` (used by tests): uninstruments what the client side instrumented and restores
    every wrapped function. Wrappers that others installed on top of ours are lost."""
    # pylint: disable-next=import-outside-toplevel
    from plugins.opentelemetry.cloudwatch.response_peer import clients, server

    clients.uninstall()
    server.uninstall()
    _common.restore_patches()
    _common.reset_own_service_name()


def response_peer_step() -> Optional[str]:
    """The pre step. Runs regardless of the GenAI kill switch."""
    if not enabled():
        return None
    result = install()
    _common.LOGGER.debug("CW-PLUGIN: response peer: %s", result)
    return result
