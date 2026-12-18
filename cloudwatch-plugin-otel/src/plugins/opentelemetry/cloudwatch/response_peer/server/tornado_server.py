# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Tornado error responses: the propagator adds the header before the handler runs, and ``send_error()`` /
``clear()`` (404, 500, an explicit clear) reset all headers.

Wraps ``tornado.web.RequestHandler.flush`` (``finish()`` always goes through it): on the first flush, while the
headers are not written yet, ``set_header`` (replace semantics, so exactly one copy). Reads the private
``_headers_written``; if it is ever missing, the wrapper does nothing and the official hook remains.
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


def _make_wrapper(original):
    @functools.wraps(original)
    def flush(self, *args, **kwargs):
        try:
            if not getattr(self, "_headers_written", True):
                name = own_service_name()
                if name is not None:
                    self.set_header(RESPONSE_HEADER, name)
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: Tornado flush failed", exc_info=True)
        return original(self, *args, **kwargs)

    return flush


def install() -> List[str]:
    if instrumentation_disabled("tornado") or not module_available("tornado"):
        return []
    import tornado.web  # pylint: disable=import-outside-toplevel

    return ["tornado"] if patch(tornado.web.RequestHandler, "flush", _make_wrapper) else []
