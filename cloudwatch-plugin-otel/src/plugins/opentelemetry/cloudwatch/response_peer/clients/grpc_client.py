# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""gRPC clients (sync and ``grpc.aio``): span attribute only (Python gRPC instrumentation records no metrics).

The upstream gRPC response hook only gets the response message, not the initial metadata, so the plugin adds
standard gRPC client interceptors to every channel:

* sync: wraps ``grpc.insecure_channel`` / ``grpc.secure_channel`` to return ``grpc.intercept_channel(channel,
  interceptor)``. This step runs before GrpcInstrumentorClient wraps the same functions, so upstream's interceptor
  is outer and its client span is current when ours runs.
* aio: wraps ``grpc.aio.insecure_channel`` / ``secure_channel`` to append our interceptors. GrpcAioInstrumentorClient
  later prepends its own, and grpc.aio runs them in list order, so upstream is outer again.

Only the current span named after the method is annotated. Initial metadata is read when a unary response is
done (blocking call, ``with_call``, or a done-callback for ``.future()``), or for streamed responses on the first
message (or at the end of an empty stream), never blocking before the caller iterates.
"""

import importlib
from typing import List

import grpc  # only imported when grpcio is installed
from plugins.opentelemetry.cloudwatch.response_peer._common import (
    LOGGER,
    PEER_ATTRIBUTE,
    RESPONSE_HEADER,
    instrumentation_disabled,
    patch,
    sanitize,
)

from opentelemetry import trace


def _name_from(metadata):
    for key, value in metadata or ():
        if str(key).lower() == RESPONSE_HEADER:
            return sanitize(value)
    return None


def _set(span, metadata):
    name = _name_from(metadata)
    if name is not None:
        span.set_attribute(PEER_ATTRIBUTE, name)


def _apply(span, call):
    try:
        _set(span, call.initial_metadata())
    except Exception:  # pylint: disable=broad-exception-caught
        LOGGER.debug("response peer: gRPC initial metadata failed", exc_info=True)


def _client_span(method):
    if isinstance(method, bytes):  # grpc.aio ClientCallDetails.method is bytes
        method = method.decode("utf-8", "replace")
    span = trace.get_current_span()
    if not span.get_span_context().is_valid:
        return None
    name = getattr(span, "name", None)  # an SDK span; a NonRecordingSpan has none, and set_attribute is a no-op
    if name is not None and name != method:
        return None
    return span


# Sync -------------------------------------------------------------------------------------------------------------


class _StreamCall(grpc.Call, grpc.Future):
    """Delegating response-stream call. Stays a ``grpc.Call`` and a ``grpc.Future``, so upstream's ``_trace_result``
    (``isinstance(result, grpc.Future)``) still ends the span on completion."""

    def __init__(self, call, span):
        self._call, self._span, self._done = call, span, False
        try:
            call.add_done_callback(lambda _: self._once())
        except Exception:  # pylint: disable=broad-exception-caught
            pass

    def _once(self):
        if not self._done:
            self._done = True
            _apply(self._span, self._call)

    def __iter__(self):
        return self

    def __next__(self):
        item = next(self._call)
        self._once()
        return item

    # grpc.RpcContext / grpc.Call
    def is_active(self):
        return self._call.is_active()

    def time_remaining(self):
        return self._call.time_remaining()

    def cancel(self):
        return self._call.cancel()

    def add_callback(self, callback):
        return self._call.add_callback(callback)

    def initial_metadata(self):
        return self._call.initial_metadata()

    def trailing_metadata(self):
        return self._call.trailing_metadata()

    def code(self):
        return self._call.code()

    def details(self):
        return self._call.details()

    # grpc.Future
    def cancelled(self):
        return self._call.cancelled()

    def running(self):
        return self._call.running()

    def done(self):
        return self._call.done()

    def result(self, timeout=None):
        return self._call.result(timeout)

    def exception(self, timeout=None):
        return self._call.exception(timeout)

    def traceback(self, timeout=None):
        return self._call.traceback(timeout)

    def add_done_callback(self, fn):
        return self._call.add_done_callback(fn)

    def __getattr__(self, item):
        return getattr(self._call, item)


class PeerClientInterceptor(
    grpc.UnaryUnaryClientInterceptor,
    grpc.UnaryStreamClientInterceptor,
    grpc.StreamUnaryClientInterceptor,
    grpc.StreamStreamClientInterceptor,
):
    @staticmethod
    def _unary(continuation, details, request):
        span = _client_span(details.method)
        call = continuation(details, request)
        if span is not None:
            try:
                if call.done():
                    _apply(span, call)
                else:  # .future(): registered before upstream's span-ending callback
                    call.add_done_callback(lambda done: _apply(span, done))
            except Exception:  # pylint: disable=broad-exception-caught
                LOGGER.debug("response peer: gRPC client failed", exc_info=True)
        return call

    @staticmethod
    def _stream(continuation, details, request):
        span = _client_span(details.method)
        call = continuation(details, request)
        return call if span is None else _StreamCall(call, span)

    def intercept_unary_unary(self, continuation, client_call_details, request):  # pylint: disable=no-self-use
        return self._unary(continuation, client_call_details, request)

    def intercept_stream_unary(
        self, continuation, client_call_details, request_iterator
    ):  # pylint: disable=no-self-use
        return self._unary(continuation, client_call_details, request_iterator)

    def intercept_unary_stream(self, continuation, client_call_details, request):  # pylint: disable=no-self-use
        return self._stream(continuation, client_call_details, request)

    def intercept_stream_stream(
        self, continuation, client_call_details, request_iterator
    ):  # pylint: disable=no-self-use
        return self._stream(continuation, client_call_details, request_iterator)


_INTERCEPTOR = PeerClientInterceptor()


def _wrap_channel(original):
    def channel(*args, **kwargs):
        return grpc.intercept_channel(original(*args, **kwargs), _INTERCEPTOR)

    return channel


# asyncio ----------------------------------------------------------------------------------------------------------


def _aio_interceptors(aio):
    async def _unary(continuation, details, request):
        span = _client_span(details.method)
        call = await continuation(details, request)
        if span is not None:
            try:
                _set(span, await call.initial_metadata())
            except Exception:  # pylint: disable=broad-exception-caught
                LOGGER.debug("response peer: grpc.aio client failed", exc_info=True)
        return call

    class _AioStream:
        """Async-iterable delegate that reads the initial metadata on the first message or at the end."""

        def __init__(self, call, span):
            self._call, self._span, self._done, self._iterator = call, span, False, None

        async def _once(self):
            if not self._done:
                self._done = True
                try:
                    _set(self._span, await self._call.initial_metadata())
                except Exception:  # pylint: disable=broad-exception-caught
                    LOGGER.debug("response peer: grpc.aio client failed", exc_info=True)

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self._iterator is None:
                self._iterator = self._call.__aiter__()
            try:
                item = await self._iterator.__anext__()
            except StopAsyncIteration:
                await self._once()
                raise
            await self._once()
            return item

        async def read(self):
            item = await self._call.read()
            await self._once()
            return item

        def __await__(self):
            return self._call.__await__()

        def __getattr__(self, item):
            return getattr(self._call, item)

    async def _stream(continuation, details, request):
        span = _client_span(details.method)
        call = await continuation(details, request)
        return call if span is None else _AioStream(call, span)

    # One class per call type: grpc.aio sorts interceptors with an isinstance chain.
    class UnaryUnary(aio.UnaryUnaryClientInterceptor):
        async def intercept_unary_unary(
            self, continuation, client_call_details, request
        ):  # pylint: disable=no-self-use
            return await _unary(continuation, client_call_details, request)

    class StreamUnary(aio.StreamUnaryClientInterceptor):
        async def intercept_stream_unary(
            self, continuation, client_call_details, request_iterator
        ):  # pylint: disable=no-self-use
            return await _unary(continuation, client_call_details, request_iterator)

    class UnaryStream(aio.UnaryStreamClientInterceptor):
        async def intercept_unary_stream(
            self, continuation, client_call_details, request
        ):  # pylint: disable=no-self-use
            return await _stream(continuation, client_call_details, request)

    class StreamStream(aio.StreamStreamClientInterceptor):
        async def intercept_stream_stream(
            self, continuation, client_call_details, request_iterator
        ):  # pylint: disable=no-self-use
            return await _stream(continuation, client_call_details, request_iterator)

    return [UnaryUnary(), StreamUnary(), UnaryStream(), StreamStream()]


def _wrap_aio_channel(interceptors):
    def make_wrapper(original):
        def channel(*args, **kwargs):
            kwargs["interceptors"] = list(kwargs.get("interceptors") or []) + interceptors
            return original(*args, **kwargs)

        return channel

    return make_wrapper


def install() -> List[str]:
    """Sync and aio are gated separately (``grpc_client`` / ``grpc_aio_client``)."""
    # pylint: disable-next=import-outside-toplevel
    from opentelemetry.instrumentation.grpc import GrpcAioInstrumentorClient, GrpcInstrumentorClient

    installed = []
    if not instrumentation_disabled("grpc_client") and not GrpcInstrumentorClient().is_instrumented_by_opentelemetry:
        if [patch(grpc, function, _wrap_channel) for function in ("insecure_channel", "secure_channel")] != [False] * 2:
            installed.append("grpc_client")
    if instrumentation_disabled("grpc_aio_client") or GrpcAioInstrumentorClient().is_instrumented_by_opentelemetry:
        return installed
    try:
        aio = importlib.import_module("grpc.aio")
    except ImportError:
        return installed
    wrap = _wrap_aio_channel(_aio_interceptors(aio))
    if [patch(aio, function, wrap) for function in ("insecure_channel", "secure_channel")] != [False] * 2:
        installed.append("grpc_aio_client")
    return installed
