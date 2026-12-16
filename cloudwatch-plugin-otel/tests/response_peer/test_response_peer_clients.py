# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Client side against local HTTP servers: ``peer.service.name`` on the client span, on every upstream
``http.client.*`` metric and on the span metrics, for each client library, sampled or not, in every semconv mode."""
import asyncio
import concurrent.futures
import random
import sys
import urllib.request

import aiohttp
import httpx
import pytest
import requests
import urllib3
from plugins.opentelemetry.cloudwatch.span_metrics._constants import _SpanMetrics
from rp_helpers import PEER, Otel, PeerServer, port_of
from tornado.httpclient import AsyncHTTPClient


def _requests(url):
    requests.get(url, timeout=5).close()


def _urllib3(url):
    urllib3.PoolManager().request("GET", url, timeout=5)


def _httpx(url):
    with httpx.Client() as client:
        client.get(url)


async def _httpx_async(url):
    async with httpx.AsyncClient() as client:
        await client.get(url)


async def _aiohttp(url):
    async with aiohttp.ClientSession() as session:
        async with session.get(url) as response:
            await response.read()


def _urllib(url):
    with urllib.request.urlopen(url, timeout=5) as response:
        response.read()


async def _tornado(url):
    await AsyncHTTPClient().fetch(url, raise_error=False)


SYNC = {"requests": _requests, "urllib3": _urllib3, "httpx": _httpx, "urllib": _urllib}
ASYNC = {"httpx_async": _httpx_async, "aiohttp": _aiohttp, "tornado": _tornado}
LIBS = sorted([*SYNC, *ASYNC])


def call(lib, urls):
    """Calls every URL in order with ``lib``."""
    if lib in SYNC:
        for url in urls:
            SYNC[lib](url)
        return

    async def run():
        for url in urls:
            await ASYNC[lib](url)

    asyncio.run(run())


def call_concurrently(lib, urls):
    if lib in SYNC:
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            list(pool.map(SYNC[lib], urls))
        return

    async def run():
        limit = asyncio.Semaphore(16)

        async def one(url):
            async with limit:
                await ASYNC[lib](url)

        await asyncio.gather(*(one(url) for url in urls))

    asyncio.run(run())


@pytest.fixture
def server_a():
    server = PeerServer("svc-a")
    yield server
    server.close()


@pytest.fixture
def server_b():
    server = PeerServer("svc-b")
    yield server
    server.close()


@pytest.fixture
def otel_factory():
    created = []

    def make(**kwargs):
        otel = Otel(**kwargs)
        created.append(otel)
        return otel

    yield make
    for otel in created:
        otel.close()


def _count(point):
    return point.count if hasattr(point, "count") else point.value


# Which duration metrics each OTEL_SEMCONV_STABILITY_OPT_IN mode emits.
DURATIONS = {"": {"http.client.duration"}, "http": {"http.client.request.duration"}}
DURATIONS["http/dup"] = DURATIONS[""] | DURATIONS["http"]

N = 3


@pytest.mark.parametrize("semconv", ["", "http", "http/dup"])
@pytest.mark.parametrize("mode", ["sampled", "unsampled", "dropped"])
@pytest.mark.parametrize("lib", LIBS)
def test_peer_name_on_span_client_metrics_and_span_metrics(otel_factory, server_a, lib, mode, semconv):
    """sampled: ALWAYS_ON. unsampled: ALWAYS_OFF with span metrics, so the spans are RECORD_ONLY and still get the
    attribute. dropped: ALWAYS_OFF without span metrics (non-recording spans): the upstream metrics still do."""
    otel = otel_factory(sampled=mode == "sampled", span_metrics=mode != "dropped", semconv=semconv)
    call(lib, [server_a.url()] * N)

    if mode == "dropped":
        assert otel.spans.client_spans() == []
    else:
        spans = otel.spans.client_spans()
        assert len(spans) == N
        assert all(span.attributes.get(PEER) == "svc-a" for span in spans)
        assert all(span.context.trace_flags.sampled is (mode == "sampled") for span in spans)
        span_metric_points = otel.client_span_metric_points()
        assert span_metric_points and all(p.attributes.get(PEER) == "svc-a" for p in span_metric_points)
        assert sum(p.value for p in span_metric_points) == N

    client_metrics = otel.points("http.client.")
    assert DURATIONS[semconv] <= set(client_metrics), client_metrics.keys()
    for name, points in client_metrics.items():
        assert len(points) == 1, f"{name}: one series expected, got {[dict(p.attributes) for p in points]}"
        assert points[0].attributes.get(PEER) == "svc-a", name
        assert _count(points[0]) == N, name


@pytest.mark.parametrize("lib", LIBS)
def test_no_header_means_no_attribute(otel_factory, server_a, lib):
    otel = otel_factory()
    call(lib, [server_a.url("/none")])

    (span,) = otel.spans.client_spans()
    assert PEER not in span.attributes
    for points in otel.points("http.client.").values():
        assert all(PEER not in point.attributes for point in points)
    assert all(PEER not in point.attributes for point in otel.client_span_metric_points())


@pytest.mark.parametrize("lib", LIBS)
def test_a_request_without_a_name_does_not_inherit_the_previous_one(otel_factory, server_a, lib):
    otel = otel_factory()
    call(lib, [server_a.url(), server_a.url("/none")])

    names = sorted(str(span.attributes.get(PEER)) for span in otel.spans.client_spans())
    assert names == ["None", "svc-a"]
    duration = otel.points("http.client.request.duration")["http.client.request.duration"]
    assert sorted((str(p.attributes.get(PEER)), p.count) for p in duration) == [("None", 1), ("svc-a", 1)]


@pytest.mark.parametrize("lib", LIBS)
def test_concurrent_requests_to_two_servers_are_never_mislabeled(otel_factory, server_a, server_b, lib):
    otel = otel_factory()
    expected = {server_a.port: "svc-a", server_b.port: "svc-b"}
    urls = [server.url(f"/hello?delay_ms={random.randint(0, 10)}") for server in [server_a, server_b] * 20]
    random.shuffle(urls)

    switch_interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        call_concurrently(lib, urls)
    finally:
        sys.setswitchinterval(switch_interval)

    spans = otel.spans.client_spans()
    assert len(spans) == 40
    for span in spans:
        assert span.attributes.get(PEER) == expected[port_of(span.attributes)]
    per_server = {"svc-a": 0, "svc-b": 0}
    for name, points in otel.points("http.client.").items():
        for point in points:
            port = port_of(point.attributes)
            # Some libraries (urllib) put no port or URL on their stable metrics: then only the per-name counts
            # below can tell.
            allowed = {expected[port]} if port is not None else set(expected.values())
            assert point.attributes.get(PEER) in allowed, (name, dict(point.attributes))
            if name == "http.client.request.duration":
                per_server[point.attributes[PEER]] += point.count
    assert per_server == {"svc-a": 20, "svc-b": 20}
    calls = {}
    for point in otel.client_span_metric_points():
        calls[point.attributes[PEER]] = calls.get(point.attributes[PEER], 0) + point.value
    assert calls == {"svc-a": 20, "svc-b": 20}


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("svc-b", "svc-b"),
        ("Svc_b.v2", "Svc_b.v2"),
        (" svc-b ", "svc-b"),
        ("svc-b,svc-c", "svc-b"),
        ("svc-b, svc-c", "svc-b"),
        ("x" * 128, "x" * 128),
        ("x" * 129, None),
        ("svc b", None),
        ("svc:b", None),
        ("svc/b", None),
        ("", None),
        (",svc-b", None),
    ],
)
def test_header_value_validation(otel_factory, server_a, raw, expected):
    otel = otel_factory()
    request = requests.Request("GET", server_a.url("/raw"), params={"v": raw}).prepare()
    with requests.Session() as session:
        session.send(request, timeout=5)

    (span,) = otel.spans.client_spans()
    assert span.attributes.get(PEER) == expected
    (point,) = otel.points("http.client.request.duration")["http.client.request.duration"]
    assert point.attributes.get(PEER) == expected


def test_client_libraries_are_instrumented_by_the_step(otel_factory):
    otel = otel_factory()
    clients = otel.installed.split("clients=")[1].split(",")
    assert {"requests", "urllib3", "httpx", "aiohttp-client", "urllib", "tornado"} <= set(clients)
    assert {"grpc_client", "grpc_aio_client"} <= set(clients)


def test_span_metrics_series_are_one_edge_per_callee(otel_factory, server_a, server_b):
    otel = otel_factory(sampled=False)
    call("requests", [server_a.url(), server_b.url(), server_a.url()])

    edges = {
        (p.attributes[PEER], p.attributes[_SpanMetrics.SPAN_KIND]): p.value for p in otel.client_span_metric_points()
    }
    assert edges == {("svc-a", "CLIENT"): 2, ("svc-b", "CLIENT"): 1}
