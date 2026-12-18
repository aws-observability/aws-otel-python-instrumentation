# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""aiohttp.web servers: the upstream aiohttp-server instrumentation has no response propagator.

Wraps ``aiohttp.web_app.Application.__init__`` to append one coroutine to the app's public
``on_response_prepare`` signal, which fires right before the headers of every response are sent: normal
responses, ``StreamResponse.prepare()``, ``HTTPException``, unhandled-exception 500s, middleware responses and 404s.
(The upstream instrumentor swaps ``aiohttp.web.Application`` for a subclass whose ``__init__`` calls ``super()``,
so both are covered.) Sub-apps fire the signal again, so the header is only set when absent.
"""

import functools
from typing import List

from plugins.opentelemetry.cloudwatch.response_peer._common import (
    LOGGER,
    RESPONSE_HEADER,
    instrumentation_disabled,
    module_available,
    own_service_name,
    patch,
)


async def on_response_prepare(request, response):
    try:
        name = own_service_name()
        if name is not None and RESPONSE_HEADER not in response.headers:
            response.headers[RESPONSE_HEADER] = name
    except Exception:  # pylint: disable=broad-exception-caught
        LOGGER.debug("response peer: aiohttp response failed", exc_info=True)


def _make_wrapper(original):
    @functools.wraps(original)
    def __init__(self, *args, **kwargs):
        original(self, *args, **kwargs)
        try:
            self.on_response_prepare.append(on_response_prepare)
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: aiohttp on_response_prepare failed", exc_info=True)

    return __init__


def install() -> List[str]:
    if instrumentation_disabled("aiohttp-server") or not module_available("aiohttp"):
        return []
    from aiohttp import web_app  # pylint: disable=import-outside-toplevel

    return ["aiohttp-server"] if patch(web_app.Application, "__init__", _make_wrapper) else []
