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

Switches (environment variables, read once at start-up; a side that is off installs nothing at all):

* ``CW_PLUGIN_RESPONSE_PEER_SEND`` (default ``false``): the server side. Off by default because the header tells
  every caller, including external ones, the service's name; turn it on for internal services.
* ``CW_PLUGIN_RESPONSE_PEER_READ`` (default ``true``): the client side.

These are the one place to change when the switches move to OpenTelemetry declarative configuration.
"""

import os
from typing import Optional

from plugins.opentelemetry.cloudwatch.response_peer import _common

CW_PLUGIN_RESPONSE_PEER_SEND = "CW_PLUGIN_RESPONSE_PEER_SEND"
CW_PLUGIN_RESPONSE_PEER_READ = "CW_PLUGIN_RESPONSE_PEER_READ"
_SWITCH_DEFAULTS = {CW_PLUGIN_RESPONSE_PEER_SEND: False, CW_PLUGIN_RESPONSE_PEER_READ: True}


def _switch(name: str) -> bool:
    """``true``/``false`` (case-insensitive); unset or anything else means the default, with a warning if invalid."""
    default = _SWITCH_DEFAULTS[name]
    raw = os.environ.get(name, "").strip().lower()
    if raw in ("true", "false"):
        return raw == "true"
    if raw:
        _common.LOGGER.warning("CW-PLUGIN: invalid %s=%r; using %s", name, os.environ.get(name), str(default).lower())
    return default


def send_enabled() -> bool:
    """The server side: ``CW_PLUGIN_RESPONSE_PEER_SEND`` (default false)."""
    return _switch(CW_PLUGIN_RESPONSE_PEER_SEND)


def read_enabled() -> bool:
    """The client side: ``CW_PLUGIN_RESPONSE_PEER_READ`` (default true)."""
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
