# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""gRPC, sync and asyncio, with raw-bytes generic handlers (no generated stubs): the server puts its name in the
initial metadata of every RPC, including errors, and the client records it on its span, including streams."""
import asyncio
from concurrent import futures

import grpc
import pytest
from grpc import aio
from rp_helpers import HEADER, OWN_NAME, PEER, Otel

from opentelemetry.instrumentation.grpc import (
    GrpcAioInstrumentorClient,
    GrpcAioInstrumentorServer,
    GrpcInstrumentorClient,
    GrpcInstrumentorServer,
)

SERVICE = "rp.Test"
PEER_METADATA = ((HEADER, "svc-grpc"),)


def _name(metadata):
    return [value for key, value in metadata or () if key == HEADER]


@pytest.fixture
def otel():
    instance = Otel()
    # Like the loader: the upstream instrumentors after the pre step.
    instrumentors = [
        GrpcInstrumentorServer(),
        GrpcAioInstrumentorServer(),
        GrpcInstrumentorClient(),
        GrpcAioInstrumentorClient(),
    ]
    for instrumentor in instrumentors:
        instrumentor.instrument()
    yield instance
    for instrumentor in instrumentors:
        instrumentor.uninstrument()
    instance.close()


# Sync -------------------------------------------------------------------------------------------------------------


def _sync_handlers(send_own_metadata):
    def prefix(context):
        if send_own_metadata:
            context.send_initial_metadata(PEER_METADATA)

    def unary(request, context):
        prefix(context)
        if request == b"abort":
            context.abort(grpc.StatusCode.NOT_FOUND, "nope")
        if request == b"raise":
            raise RuntimeError("boom")
        return b"pong"

    def unary_stream(request, context):
        prefix(context)
        yield b"a"
        yield b"b"

    def stream_unary(request_iterator, context):
        prefix(context)
        return b"".join(request_iterator)

    def stream_stream(request_iterator, context):
        prefix(context)
        for item in request_iterator:
            yield item

    return grpc.method_handlers_generic_handler(
        SERVICE,
        {
            "Unary": grpc.unary_unary_rpc_method_handler(unary),
            "UnaryStream": grpc.unary_stream_rpc_method_handler(unary_stream),
            "StreamUnary": grpc.stream_unary_rpc_method_handler(stream_unary),
            "StreamStream": grpc.stream_stream_rpc_method_handler(stream_stream),
        },
    )


@pytest.fixture
def sync_server_factory(otel):
    servers = []

    def make(send_own_metadata=False):
        server = grpc.server(futures.ThreadPoolExecutor(4))
        server.add_generic_rpc_handlers((_sync_handlers(send_own_metadata),))
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        servers.append(server)
        return f"127.0.0.1:{port}"

    yield make
    for server in servers:
        server.stop(None)


def test_sync_server_sends_its_name_in_initial_metadata(otel, sync_server_factory):
    target = sync_server_factory()
    with grpc.insecure_channel(target) as channel:
        _, call = channel.unary_unary(f"/{SERVICE}/Unary").with_call(b"ping", timeout=5)
        assert _name(call.initial_metadata()) == [OWN_NAME]
        # Upstream's client interceptor hands streams back as plain generators, so read the client span instead.
        assert list(channel.unary_stream(f"/{SERVICE}/UnaryStream")(b"x", timeout=5)) == [b"a", b"b"]
    stream_span = next(span for span in otel.spans.client_spans() if span.name.endswith("UnaryStream"))
    assert stream_span.attributes.get(PEER) == OWN_NAME


@pytest.mark.parametrize(
    "request_bytes,code", [(b"abort", grpc.StatusCode.NOT_FOUND), (b"raise", grpc.StatusCode.UNKNOWN)]
)
def test_sync_server_error_responses_carry_the_name(sync_server_factory, request_bytes, code):
    target = sync_server_factory()
    with grpc.insecure_channel(target) as channel:
        with pytest.raises(grpc.RpcError) as error:
            channel.unary_unary(f"/{SERVICE}/Unary")(request_bytes, timeout=5)
    assert error.value.code() == code
    assert _name(error.value.initial_metadata()) == [OWN_NAME]


def test_sync_server_merges_the_apps_initial_metadata(sync_server_factory):
    target = sync_server_factory(send_own_metadata=True)
    with grpc.insecure_channel(target) as channel:
        _, call = channel.unary_unary(f"/{SERVICE}/Unary").with_call(b"ping", timeout=5)
    assert _name(call.initial_metadata()) == ["svc-grpc"]  # the app's own value, one copy


def test_sync_client_records_the_peer_for_every_call_type(otel, sync_server_factory):
    target = sync_server_factory(send_own_metadata=True)
    with grpc.insecure_channel(target) as channel:
        assert channel.unary_unary(f"/{SERVICE}/Unary")(b"ping", timeout=5) == b"pong"
        channel.unary_unary(f"/{SERVICE}/Unary").with_call(b"ping", timeout=5)
        assert channel.unary_unary(f"/{SERVICE}/Unary").future(b"ping", timeout=5).result() == b"pong"
        assert list(channel.unary_stream(f"/{SERVICE}/UnaryStream")(b"x", timeout=5)) == [b"a", b"b"]
        assert channel.stream_unary(f"/{SERVICE}/StreamUnary")(iter([b"a", b"b"]), timeout=5) == b"ab"
        assert list(channel.stream_stream(f"/{SERVICE}/StreamStream")(iter([b"a", b"b"]), timeout=5)) == [b"a", b"b"]

    spans = otel.spans.client_spans()
    assert len(spans) == 6
    assert [span.attributes.get(PEER) for span in spans] == ["svc-grpc"] * 6
    calls = otel.client_span_metric_points()
    assert calls and all(point.attributes.get(PEER) == "svc-grpc" for point in calls)


# asyncio ----------------------------------------------------------------------------------------------------------


def _aio_handlers(send_own_metadata):
    async def prefix(context):
        if send_own_metadata:
            await context.send_initial_metadata(PEER_METADATA)

    async def unary(request, context):
        await prefix(context)
        if request == b"abort":
            await context.abort(grpc.StatusCode.NOT_FOUND, "nope")
        return b"pong"

    async def unary_stream(request, context):
        await prefix(context)
        yield b"a"
        yield b"b"

    async def unary_stream_write(request, context):
        await context.write(b"a")
        await context.write(b"b")

    async def stream_unary(request_iterator, context):
        await prefix(context)
        return b"".join([item async for item in request_iterator])

    async def stream_stream(request_iterator, context):
        await prefix(context)
        async for item in request_iterator:
            yield item

    return grpc.method_handlers_generic_handler(
        SERVICE,
        {
            "Unary": grpc.unary_unary_rpc_method_handler(unary),
            "UnaryStream": grpc.unary_stream_rpc_method_handler(unary_stream),
            "UnaryStreamWrite": grpc.unary_stream_rpc_method_handler(unary_stream_write),
            "StreamUnary": grpc.stream_unary_rpc_method_handler(stream_unary),
            "StreamStream": grpc.stream_stream_rpc_method_handler(stream_stream),
        },
    )


async def _aio_server(send_own_metadata):
    server = aio.server()
    server.add_generic_rpc_handlers((_aio_handlers(send_own_metadata),))
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, f"127.0.0.1:{port}"


def test_aio_server_sends_its_name_in_initial_metadata(otel):
    async def run():
        server, target = await _aio_server(False)
        try:
            async with aio.insecure_channel(target) as channel:
                call = channel.unary_unary(f"/{SERVICE}/Unary")(b"ping", timeout=5)
                await call
                unary = _name(await call.initial_metadata())
                stream = channel.unary_stream(f"/{SERVICE}/UnaryStream")(b"x", timeout=5)
                assert [item async for item in stream] == [b"a", b"b"]
                streamed = _name(await stream.initial_metadata())
                aborted = channel.unary_unary(f"/{SERVICE}/Unary")(b"abort", timeout=5)
                with pytest.raises(aio.AioRpcError) as error:
                    await aborted
                assert error.value.code() == grpc.StatusCode.NOT_FOUND
                return unary, streamed, _name(error.value.initial_metadata())
        finally:
            await server.stop(None)

    assert asyncio.run(run()) == ([OWN_NAME], [OWN_NAME], [OWN_NAME])


def test_aio_client_records_the_peer_for_every_call_type(otel):
    async def requests():
        yield b"a"
        yield b"b"

    async def run():
        server, target = await _aio_server(True)
        try:
            async with aio.insecure_channel(target) as channel:
                assert await channel.unary_unary(f"/{SERVICE}/Unary")(b"ping", timeout=5) == b"pong"
                stream = channel.unary_stream(f"/{SERVICE}/UnaryStream")(b"x", timeout=5)
                assert [item async for item in stream] == [b"a", b"b"]
                assert await channel.stream_unary(f"/{SERVICE}/StreamUnary")(requests(), timeout=5) == b"ab"
                bidi = channel.stream_stream(f"/{SERVICE}/StreamStream")(requests(), timeout=5)
                assert [item async for item in bidi] == [b"a", b"b"]
        finally:
            await server.stop(None)

    asyncio.run(run())
    spans = otel.spans.client_spans()
    assert len(spans) == 4
    assert [span.attributes.get(PEER) for span in spans] == ["svc-grpc"] * 4


def test_grpc_internal_errors_never_break_an_rpc(otel, sync_server_factory, monkeypatch):
    from plugins.opentelemetry.cloudwatch.response_peer.server import grpc_server  # pylint: disable=C0415

    def boom():
        raise RuntimeError("internal bug")

    monkeypatch.setattr(grpc_server, "own_service_name", boom)
    target = sync_server_factory()
    with grpc.insecure_channel(target) as channel:
        response, call = channel.unary_unary(f"/{SERVICE}/Unary").with_call(b"ping", timeout=5)
    assert response == b"pong" and _name(call.initial_metadata()) == []
