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

Always on while the plugin is installed: ``enabled()`` is the one place to add a switch later.
"""

import os
from typing import Optional

from plugins.opentelemetry.cloudwatch.response_peer import _common


def enabled() -> bool:
    """False with ``OTEL_SDK_DISABLED=true`` (no SDK, so no service name); the feature has no switch of its own."""
    return os.environ.get("OTEL_SDK_DISABLED", "").strip().lower() != "true"


def install() -> str:
    """Installs the server and client side; returns a summary such as ``server=propagator,flask; clients=requests``."""
    # pylint: disable-next=import-outside-toplevel
    from plugins.opentelemetry.cloudwatch.response_peer import clients, server

    parts = []
    for side, module in (("server", server), ("clients", clients)):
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
