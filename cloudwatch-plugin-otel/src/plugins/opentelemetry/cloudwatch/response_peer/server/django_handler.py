# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Django, for URLs excluded from tracing: the OTel middleware returns early there, without the propagator.

Wraps ``django.core.handlers.base.BaseHandler.get_response`` (WSGI) and ``get_response_async`` (ASGI), which return
the final ``HttpResponse`` after the whole middleware chain (404 and 500 are already responses by then); the header
is set unless the propagator already set it.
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


def _add(response):
    try:
        name = own_service_name()
        if name is not None and not response.has_header(RESPONSE_HEADER):
            response[RESPONSE_HEADER] = name
    except Exception:  # pylint: disable=broad-exception-caught
        LOGGER.debug("response peer: Django response failed", exc_info=True)
    return response


def _sync(original):
    @functools.wraps(original)
    def get_response(self, request):
        return _add(original(self, request))

    return get_response


def _async(original):
    @functools.wraps(original)
    async def get_response_async(self, request):
        return _add(await original(self, request))

    return get_response_async


def install() -> List[str]:
    if instrumentation_disabled("django") or not module_available("django"):
        return []
    from django.core.handlers.base import BaseHandler  # pylint: disable=import-outside-toplevel

    installed = []
    if patch(BaseHandler, "get_response", _sync):
        installed.append("django")
    if hasattr(BaseHandler, "get_response_async"):
        patch(BaseHandler, "get_response_async", _async)
    return installed
