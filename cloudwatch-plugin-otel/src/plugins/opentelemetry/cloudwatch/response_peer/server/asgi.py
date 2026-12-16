# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""ASGI entry points, for responses the response propagator does not reach.

* ``starlette.middleware.errors.ServerErrorMiddleware.__call__``: Starlette and FastAPI instrumentation adds the
  OTel ASGI middleware inside Starlette's outermost ``ServerErrorMiddleware``, so unhandled-exception 500s go
  straight to the server's ``send``. Every Starlette/FastAPI response passes it, so URLs excluded from tracing
  are covered too.
* ``opentelemetry.instrumentation.asgi.OpenTelemetryMiddleware.__call__``: raw ASGI apps wrapped by hand, whose
  excluded URLs bypass the instrumented ``send``.

Both pass on a ``send`` that adds the header to ``http.response.start`` unless it is already there.
"""

import functools
import importlib
from typing import List

from plugins.opentelemetry.cloudwatch.response_peer._common import (
    LOGGER,
    instrumentation_disabled,
    module_available,
    own_service_name,
    patch,
)
from plugins.opentelemetry.cloudwatch.response_peer.server.response_propagator import inject_asgi_start

# (module, class, entry point names that all have to be disabled to skip it)
TARGETS = (
    ("starlette.middleware.errors", "ServerErrorMiddleware", ("starlette", "fastapi")),
    ("opentelemetry.instrumentation.asgi", "OpenTelemetryMiddleware", ("asgi",)),
)


def _make_wrapper(original):
    @functools.wraps(original)
    async def __call__(self, scope, receive, send):
        try:
            name = own_service_name() if scope.get("type") == "http" else None
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: ASGI name lookup failed", exc_info=True)
            name = None
        if name is None:
            return await original(self, scope, receive, send)

        async def _send(message):
            try:
                if message.get("type") == "http.response.start":
                    inject_asgi_start(message, name)
            except Exception:  # pylint: disable=broad-exception-caught
                LOGGER.debug("response peer: ASGI send failed", exc_info=True)
            await send(message)

        return await original(self, scope, receive, _send)

    return __call__


def install() -> List[str]:
    installed = []
    for module, class_name, entry_points in TARGETS:
        if all(instrumentation_disabled(name) for name in entry_points):
            continue
        if not module_available(module.partition(".")[0]):
            continue
        try:
            owner = getattr(importlib.import_module(module), class_name)
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: cannot import %s.%s", module, class_name, exc_info=True)
            continue
        if patch(owner, "__call__", _make_wrapper):
            installed.append(entry_points[-1])
    return installed
