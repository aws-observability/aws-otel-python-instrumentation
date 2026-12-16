# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Server side: every response carries exactly one ``x-otel-service-name: <own service.name>``, also for URLs
excluded from tracing, error responses and apps no instrumentation reaches."""
import asyncio

import aiohttp
import django
import pytest
import tornado.web
from aiohttp import web as aiohttp_web
from aiohttp.test_utils import TestServer
from django.conf import settings
from django.urls import path as django_path
from flask import Flask, Response
from rp_helpers import HEADER, OWN_NAME, Otel, asgi_get, values, wsgi_get
from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from tornado.httpclient import AsyncHTTPClient
from tornado.httpserver import HTTPServer

from opentelemetry.instrumentation.asgi import OpenTelemetryMiddleware as AsgiMiddleware
from opentelemetry.instrumentation.django import DjangoInstrumentor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from opentelemetry.instrumentation.wsgi import OpenTelemetryMiddleware as WsgiMiddleware
from opentelemetry.trace import SpanKind
from opentelemetry.util.http import parse_excluded_urls

EXCLUDED = "health"


@pytest.fixture
def otel():
    instance = Otel()
    yield instance
    instance.close()


def server_span_names(otel):
    return [span.name for span in otel.spans.spans if span.kind == SpanKind.SERVER]


def assert_one(headers, status=None, actual_status=None):
    assert values(headers) == [OWN_NAME], headers
    if status is not None:
        assert actual_status == status


# WSGI -------------------------------------------------------------------------------------------------------------


def _flask_app():
    app = Flask("rp")

    @app.route("/hello")
    def hello():
        return "ok"

    @app.route("/health")
    def health():
        return "ok"

    @app.route("/boom")
    def boom():
        raise RuntimeError("boom")

    @app.route("/stream")
    def stream():
        return Response(iter([b"a", b"b"]))

    return app


@pytest.mark.parametrize(
    "path,status", [("/hello", 200), ("/health", 200), ("/boom", 500), ("/stream", 200), ("/no", 404)]
)
def test_flask(otel, path, status):
    app = _flask_app()
    FlaskInstrumentor.instrument_app(app, excluded_urls=EXCLUDED)
    try:
        actual, headers, _ = wsgi_get(app, path)
    finally:
        FlaskInstrumentor.uninstrument_app(app)
    assert_one(headers, status, actual)
    if path == "/health":
        assert server_span_names(otel) == []  # the exclusion applies; the header does not depend on it


def test_flask_without_instrumentation(otel):
    _, headers, _ = wsgi_get(_flask_app(), "/hello")
    assert_one(headers)


def _plain_wsgi(environ, start_response):
    start_response("200 OK", [("Content-Type", "text/plain")])
    return [b"ok"]


def _lazy_wsgi(environ, start_response):
    def body():
        start_response("200 OK", [("Content-Type", "text/plain")])
        yield b"ok"

    return body()


def _wsgi_sets_header(environ, start_response):
    start_response("200 OK", [(HEADER.title(), "app-own")])
    return [b"ok"]


@pytest.mark.parametrize("app", [_plain_wsgi, _lazy_wsgi])
def test_plain_wsgi_middleware(otel, app):
    _, headers, body = wsgi_get(WsgiMiddleware(app), "/hello")
    assert body == b"ok"
    assert_one(headers)


def test_an_app_that_sets_the_header_itself_keeps_it(otel):
    _, headers, _ = wsgi_get(WsgiMiddleware(_wsgi_sets_header), "/hello")
    assert values(headers) == ["app-own"]


@pytest.mark.parametrize("path,status", [("/hello", 200), ("/health", 200), ("/no", 404)])
def test_falcon(otel, monkeypatch, path, status):
    import falcon  # pylint: disable=import-outside-toplevel

    from opentelemetry.instrumentation.falcon import FalconInstrumentor  # pylint: disable=import-outside-toplevel

    monkeypatch.setenv("OTEL_PYTHON_FALCON_EXCLUDED_URLS", EXCLUDED)
    FalconInstrumentor().instrument()
    try:

        class Hello:
            def on_get(self, req, resp):
                resp.text = "ok"

        app = falcon.App()
        app.add_route("/hello", Hello())
        app.add_route("/health", Hello())
        actual, headers, _ = wsgi_get(app, path)
    finally:
        FalconInstrumentor().uninstrument()
    assert_one(headers, status, actual)


@pytest.mark.parametrize("path,status", [("/hello", 200), ("/health", 200), ("/no", 404)])
def test_pyramid(otel, monkeypatch, path, status):
    # pylint: disable=import-outside-toplevel
    from pyramid.config import Configurator
    from pyramid.response import Response as PyramidResponse

    from opentelemetry.instrumentation.pyramid import PyramidInstrumentor, callbacks

    monkeypatch.setattr(callbacks, "_excluded_urls", parse_excluded_urls(EXCLUDED))
    PyramidInstrumentor().instrument()
    try:
        with Configurator() as config:
            for name in ("hello", "health"):
                config.add_route(name, f"/{name}")
                config.add_view(lambda request: PyramidResponse("ok"), route_name=name)
            app = config.make_wsgi_app()
        actual, headers, _ = wsgi_get(app, path)
    finally:
        PyramidInstrumentor().uninstrument()
    assert_one(headers, status, actual)


# Django -----------------------------------------------------------------------------------------------------------


def _django_hello(request):
    from django.http import HttpResponse  # pylint: disable=import-outside-toplevel

    return HttpResponse("ok")


def _django_boom(request):
    raise RuntimeError("boom")


urlpatterns = [
    django_path("hello", _django_hello),
    django_path("health", _django_hello),
    django_path("boom", _django_boom),
]


@pytest.fixture
def django_instrumented(otel):
    if not settings.configured:
        settings.configure(
            DEBUG=False,
            ROOT_URLCONF=__name__,
            ALLOWED_HOSTS=["*"],
            SECRET_KEY="response-peer-tests",
            MIDDLEWARE=[],
            LOGGING_CONFIG=None,
        )
        django.setup()
    DjangoInstrumentor().instrument(excluded_urls=EXCLUDED)
    yield
    DjangoInstrumentor().uninstrument()


@pytest.mark.parametrize("path,status", [("/hello", 200), ("/health", 200), ("/boom", 500), ("/no", 404)])
def test_django_wsgi(django_instrumented, otel, path, status):
    from django.core.handlers.wsgi import WSGIHandler  # pylint: disable=import-outside-toplevel

    actual, headers, _ = wsgi_get(WSGIHandler(), path)
    assert_one(headers, status, actual)
    if path == "/health":
        assert server_span_names(otel) == []


@pytest.mark.parametrize("path,status", [("/hello", 200), ("/health", 200), ("/no", 404)])
def test_django_asgi(django_instrumented, path, status):
    from django.core.handlers.asgi import ASGIHandler  # pylint: disable=import-outside-toplevel

    actual, headers = asyncio.run(asgi_get(ASGIHandler(), path))
    assert_one(headers, status, actual)


# ASGI -------------------------------------------------------------------------------------------------------------


async def _starlette_hello(request):
    return PlainTextResponse("ok")


async def _starlette_boom(request):
    raise RuntimeError("boom")


def _starlette_routes():
    return [
        Route("/hello", _starlette_hello),
        Route("/health", _starlette_hello),
        Route("/boom", _starlette_boom),
    ]


@pytest.mark.parametrize("path,status", [("/hello", 200), ("/health", 200), ("/boom", 500), ("/no", 404)])
def test_starlette(otel, monkeypatch, path, status):
    # pylint: disable=import-outside-toplevel
    from opentelemetry.instrumentation import starlette as starlette_instrumentation
    from opentelemetry.instrumentation.starlette import StarletteInstrumentor

    monkeypatch.setattr(starlette_instrumentation, "_excluded_urls", parse_excluded_urls(EXCLUDED))
    app = Starlette(routes=_starlette_routes())
    StarletteInstrumentor.instrument_app(app)
    try:
        actual, headers = asyncio.run(asgi_get(app, path))
    finally:
        StarletteInstrumentor.uninstrument_app(app)
    assert_one(headers, status, actual)


@pytest.mark.parametrize("path,status", [("/hello", 200), ("/health", 200), ("/boom", 500), ("/no", 404)])
def test_fastapi(otel, path, status):
    from fastapi import FastAPI  # pylint: disable=import-outside-toplevel

    app = FastAPI()
    app.get("/hello")(lambda: "ok")
    app.get("/health")(lambda: "ok")

    @app.get("/boom")
    def boom():
        raise RuntimeError("boom")

    FastAPIInstrumentor.instrument_app(app, excluded_urls=EXCLUDED)
    try:
        actual, headers = asyncio.run(asgi_get(app, path))
    finally:
        FastAPIInstrumentor.uninstrument_app(app)
    assert_one(headers, status, actual)
    if path == "/health":
        assert server_span_names(otel) == []


def _raw_asgi(make_headers):
    async def app(scope, receive, send):
        await send({"type": "http.response.start", "status": 200, **make_headers()})
        await send({"type": "http.response.body", "body": b"ok"})

    return app


@pytest.mark.parametrize(
    "make_headers",
    [
        lambda: {"headers": [(b"content-type", b"text/plain")]},
        lambda: {"headers": ((b"content-type", b"text/plain"),)},
        lambda: {"headers": ((k, v) for k, v in [(b"content-type", b"text/plain")])},
        lambda: {},
    ],
    ids=["list", "tuple", "generator", "missing"],
)
@pytest.mark.parametrize("path", ["/hello", "/health"])
def test_raw_asgi(otel, make_headers, path):
    app = AsgiMiddleware(_raw_asgi(make_headers), excluded_urls=EXCLUDED)
    actual, headers = asyncio.run(asgi_get(app, path))
    assert actual == 200
    assert_one(headers)
    if make_headers().get("headers") is not None:
        assert ("content-type", "text/plain") in headers


# Tornado ----------------------------------------------------------------------------------------------------------


class _TornadoHello(tornado.web.RequestHandler):
    def get(self):
        self.write("ok")


class _TornadoBoom(tornado.web.RequestHandler):
    def get(self):
        raise RuntimeError("boom")


class _TornadoSendError(tornado.web.RequestHandler):
    def get(self):
        self.send_error(503)


class _TornadoClear(tornado.web.RequestHandler):
    def get(self):
        self.set_header("x-app", "1")
        self.clear()
        self.write("ok")


@pytest.mark.parametrize(
    "path,status", [("/hello", 200), ("/health", 200), ("/boom", 500), ("/err", 503), ("/clear", 200), ("/no", 404)]
)
def test_tornado(otel, monkeypatch, path, status):
    from opentelemetry.instrumentation import tornado as tornado_instrumentation  # pylint: disable=C0415

    monkeypatch.setattr(tornado_instrumentation, "_excluded_urls", parse_excluded_urls(EXCLUDED))

    async def run():
        app = tornado.web.Application(
            [
                ("/hello", _TornadoHello),
                ("/health", _TornadoHello),
                ("/boom", _TornadoBoom),
                ("/err", _TornadoSendError),
                ("/clear", _TornadoClear),
            ]
        )
        server = HTTPServer(app)
        server.listen(0, "127.0.0.1")
        port = next(iter(server._sockets.values())).getsockname()[1]
        try:
            response = await AsyncHTTPClient().fetch(f"http://127.0.0.1:{port}{path}", raise_error=False)
        finally:
            server.stop()
        return response.code, response.headers.get_list(HEADER)

    actual, found = asyncio.run(run())
    assert actual == status
    assert found == [OWN_NAME]


# aiohttp ----------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "path,status",
    [("/hello", 200), ("/health", 200), ("/boom", 500), ("/missing", 404), ("/stream", 200), ("/no", 404)],
)
def test_aiohttp_server(otel, monkeypatch, path, status):
    from opentelemetry.instrumentation.aiohttp_server import AioHttpServerInstrumentor  # pylint: disable=C0415

    monkeypatch.setenv("OTEL_PYTHON_AIOHTTP_SERVER_EXCLUDED_URLS", EXCLUDED)

    async def hello(request):
        return aiohttp_web.Response(text="ok")

    async def boom(request):
        raise RuntimeError("boom")

    async def missing(request):
        raise aiohttp_web.HTTPNotFound()

    async def stream(request):
        response = aiohttp_web.StreamResponse()
        await response.prepare(request)
        await response.write(b"ok")
        return response

    async def run():
        app = aiohttp_web.Application()
        for route, handler in (("/hello", hello), ("/health", hello), ("/boom", boom), ("/missing", missing)):
            app.router.add_get(route, handler)
        app.router.add_get("/stream", stream)
        server = TestServer(app, host="127.0.0.1")
        await server.start_server()
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(server.make_url(path)) as response:
                    await response.read()
                    return response.status, response.headers.getall(HEADER, [])
        finally:
            await server.close()

    AioHttpServerInstrumentor().instrument()
    try:
        actual, found = asyncio.run(run())
    finally:
        AioHttpServerInstrumentor().uninstrument()
    assert actual == status
    assert found == [OWN_NAME]


# No name, internal errors -----------------------------------------------------------------------------------------


@pytest.mark.parametrize("service_name", [None, "unknown_service", "unknown_service:python", "bad name"])
def test_no_header_without_a_real_service_name(service_name):
    otel = Otel(service_name=service_name)
    try:
        _, headers, _ = wsgi_get(WsgiMiddleware(_plain_wsgi), "/hello")
        _, asgi_headers = asyncio.run(asgi_get(AsgiMiddleware(_raw_asgi(lambda: {"headers": []})), "/hello"))
    finally:
        otel.close()
    assert values(headers) == [] and values(asgi_headers) == []


@pytest.fixture
def broken_name(otel, monkeypatch):
    """Every server module's own_service_name raises, as an internal bug would."""
    # pylint: disable=import-outside-toplevel
    from plugins.opentelemetry.cloudwatch.response_peer.server import (
        aiohttp_server,
        asgi,
        django_handler,
        response_propagator,
        tornado_server,
        wsgi,
    )

    def boom():
        raise RuntimeError("internal bug")

    for module in (aiohttp_server, asgi, django_handler, response_propagator, tornado_server, wsgi):
        monkeypatch.setattr(module, "own_service_name", boom)


def test_internal_errors_never_break_a_response(broken_name, otel):
    app = _flask_app()
    FlaskInstrumentor.instrument_app(app)
    try:
        status, headers, body = wsgi_get(app, "/hello")
    finally:
        FlaskInstrumentor.uninstrument_app(app)
    assert (status, values(headers), body) == (200, [], b"ok")

    status, headers, body = wsgi_get(WsgiMiddleware(_plain_wsgi), "/hello")
    assert (status, values(headers), body) == (200, [], b"ok")

    starlette_app = Starlette(routes=_starlette_routes())
    status, headers = asyncio.run(asgi_get(starlette_app, "/hello"))
    assert (status, values(headers)) == (200, [])


def test_internal_error_in_tornado_and_aiohttp_never_breaks_a_response(broken_name, otel):
    async def run():
        app = tornado.web.Application([("/hello", _TornadoHello)])
        server = HTTPServer(app)
        server.listen(0, "127.0.0.1")
        port = next(iter(server._sockets.values())).getsockname()[1]
        try:
            response = await AsyncHTTPClient().fetch(f"http://127.0.0.1:{port}/hello", raise_error=False)
        finally:
            server.stop()

        async def hello(request):
            return aiohttp_web.Response(text="ok")

        aio_app = aiohttp_web.Application()
        aio_app.router.add_get("/hello", hello)
        aio_server = TestServer(aio_app, host="127.0.0.1")
        await aio_server.start_server()
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(aio_server.make_url("/hello")) as aio_response:
                    aio = (aio_response.status, aio_response.headers.getall(HEADER, []))
        finally:
            await aio_server.close()
        return (response.code, response.headers.get_list(HEADER)), aio

    assert asyncio.run(run()) == ((200, []), (200, []))


def test_the_previous_response_propagator_is_still_called(otel):
    # pylint: disable=import-outside-toplevel
    from plugins.opentelemetry.cloudwatch.response_peer.server import response_propagator

    from opentelemetry.instrumentation.propagators import (
        TraceResponsePropagator,
        get_global_response_propagator,
        set_global_response_propagator,
    )

    response_propagator.uninstall()
    set_global_response_propagator(TraceResponsePropagator())
    try:
        assert response_propagator.install() == ["propagator"]
        assert response_propagator.install() == []  # idempotent
        app = _flask_app()
        FlaskInstrumentor.instrument_app(app)
        try:
            _, headers, _ = wsgi_get(app, "/hello")
        finally:
            FlaskInstrumentor.uninstrument_app(app)
        assert_one(headers)
        assert values(headers, "traceresponse")
    finally:
        response_propagator.uninstall()
        set_global_response_propagator(None)
    assert get_global_response_propagator() is None
