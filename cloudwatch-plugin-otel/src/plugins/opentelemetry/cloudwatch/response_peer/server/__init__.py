# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Server side: every response carries ``x-otel-service-name: <own service.name>``.

There is no gating on the request (traceparent or otherwise), and URLs excluded from tracing get the header too:
peer identity does not depend on tracing. Each module is installed on its own; a failure only logs.

==========================  =======================================================================================
module                      mechanism
==========================  =======================================================================================
``response_propagator``     official ``set_global_response_propagator``: Flask, Django, Falcon, Pyramid, Tornado,
                            ASGI (FastAPI, Starlette)
``wsgi``                    wraps WSGI entry points (plain WSGI middleware; Flask/Falcon/Pyramid excluded URLs)
``django_handler``          wraps ``BaseHandler.get_response[_async]`` (Django excluded URLs)
``asgi``                    wraps the ASGI ``send`` of Starlette's ``ServerErrorMiddleware`` (500s, excluded URLs)
                            and of the OTel ASGI middleware (raw ASGI excluded URLs)
``aiohttp_server``          ``on_response_prepare`` on every ``aiohttp.web.Application``
``tornado_server``          wraps ``RequestHandler.flush`` (error responses reset headers)
``grpc_server``             a ``ServerInterceptor`` on ``grpc.server`` / ``grpc.aio.server`` (initial metadata)
==========================  =======================================================================================
"""

from typing import List

from plugins.opentelemetry.cloudwatch.response_peer._common import LOGGER
from plugins.opentelemetry.cloudwatch.response_peer.server import (
    aiohttp_server,
    asgi,
    django_handler,
    grpc_server,
    response_propagator,
    tornado_server,
    wsgi,
)


def install() -> List[str]:
    """Installs every server mechanism that applies; returns what was installed."""
    installed: List[str] = []
    for module in (response_propagator, wsgi, django_handler, asgi, aiohttp_server, tornado_server, grpc_server):
        try:
            installed.extend(module.install())
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.warning("CW-PLUGIN: response peer server %s failed", module.__name__, exc_info=True)
    return installed


def uninstall() -> None:
    response_propagator.uninstall()
