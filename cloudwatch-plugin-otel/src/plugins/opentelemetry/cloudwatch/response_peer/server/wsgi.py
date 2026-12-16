# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""WSGI entry points, for responses the response propagator does not reach.

* ``opentelemetry.instrumentation.wsgi.OpenTelemetryMiddleware.__call__``: plain WSGI apps wrapped by hand
  (upstream never calls the response propagator there).
* ``flask.Flask.wsgi_app``, ``falcon.app.App.__call__``, ``pyramid.router.Router.__call__``: these framework
  instrumentations skip the propagator for URLs excluded from tracing (``OTEL_PYTHON_EXCLUDED_URLS`` /
  ``OTEL_PYTHON_<FW>_EXCLUDED_URLS``); the header does not depend on tracing, so it is still sent.

Each wrapper passes on a ``start_response`` that appends the header unless it is already there. Falcon and
Pyramid inject through the propagator before calling ``start_response`` (so ours sees it and skips); Flask's
upstream ``start_response`` wrapper is outside ours, and the propagator skips a header list that has it.
"""

import functools
import importlib
from typing import List

from plugins.opentelemetry.cloudwatch.response_peer._common import (
    LOGGER,
    RESPONSE_HEADER,
    instrumentation_disabled,
    module_available,
    own_service_name,
    patch,
)

# (module, class, method, entry point name that disables it)
TARGETS = (
    ("opentelemetry.instrumentation.wsgi", "OpenTelemetryMiddleware", "__call__", "wsgi"),
    ("flask", "Flask", "wsgi_app", "flask"),
    ("falcon.app", "App", "__call__", "falcon"),
    ("pyramid.router", "Router", "__call__", "pyramid"),
)


def wrap_start_response(start_response):
    @functools.wraps(start_response)
    def _start_response(status, response_headers, *args, **kwargs):
        try:
            name = own_service_name()
            if name is not None and not any(key.lower() == RESPONSE_HEADER for key, _ in response_headers):
                response_headers.append((RESPONSE_HEADER, name))
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: WSGI start_response failed", exc_info=True)
        return start_response(status, response_headers, *args, **kwargs)

    return _start_response


def _make_wrapper(original):
    @functools.wraps(original)
    def wrapper(self, environ, start_response):
        return original(self, environ, wrap_start_response(start_response))

    return wrapper


def install() -> List[str]:
    installed = []
    for module, class_name, method, entry_point in TARGETS:
        if instrumentation_disabled(entry_point) or not module_available(module.partition(".")[0]):
            continue
        try:
            owner = getattr(importlib.import_module(module), class_name)
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: cannot import %s.%s", module, class_name, exc_info=True)
            continue
        if patch(owner, method, _make_wrapper):
            installed.append(entry_point)
    return installed
