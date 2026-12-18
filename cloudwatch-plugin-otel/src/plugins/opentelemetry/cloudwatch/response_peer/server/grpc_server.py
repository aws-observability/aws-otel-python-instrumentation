# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""gRPC servers (sync ``grpc.server`` and ``grpc.aio.server``): the service name in the initial metadata.

Wraps the public factories ``grpc.server`` / ``grpc.aio.server`` (the ones upstream's GrpcInstrumentorServer /
GrpcAioInstrumentorServer replace) to append one ``ServerInterceptor``. This step runs before the instrumentors,
so upstream later wraps our wrapper, puts its interceptor first, and ours runs inside the OTel span.

The interceptor rewraps each method handler (namedtuple ``_replace``) so the behavior gets a proxy
``ServicerContext`` that puts ``(x-otel-service-name, name)`` in the initial metadata exactly once:

* the app calls ``send_initial_metadata(md)``: forwarded as md plus ours;
* the app calls ``write()`` (aio), ``abort()`` or ``abort_with_status()``, or the behavior raises: ours is sent
  first, so the client sees the name in ``initial_metadata()`` on errors too;
* otherwise it is sent after a unary response is produced, before the first streamed message, or at the end of
  an empty stream.

A handler that is not a namedtuple is returned unchanged.
"""

import functools
import inspect
from typing import List

from plugins.opentelemetry.cloudwatch.response_peer._common import (
    LOGGER,
    RESPONSE_HEADER,
    instrumentation_disabled,
    module_available,
    own_service_name,
    patch,
)


def _merge(metadata, name):
    metadata = tuple(metadata or ())
    if any(key == RESPONSE_HEADER for key, _ in metadata):
        return metadata
    return metadata + ((RESPONSE_HEADER, name),)


def _delegating_abstract_methods(base, skip):
    """Implementations of ``base``'s abstract methods that delegate to ``self._ctx``, so the proxy is instantiable."""

    def delegate(method):
        return lambda self, *args, **kwargs: getattr(self._ctx, method)(*args, **kwargs)

    return {method: delegate(method) for method in getattr(base, "__abstractmethods__", ()) if method not in skip}


def _rewrap(handler, wrap_unary_response, wrap_stream_response):
    if handler.unary_unary:
        return handler._replace(unary_unary=wrap_unary_response(handler.unary_unary))
    if handler.stream_unary:
        return handler._replace(stream_unary=wrap_unary_response(handler.stream_unary))
    if handler.unary_stream:
        return handler._replace(unary_stream=wrap_stream_response(handler.unary_stream))
    if handler.stream_stream:
        return handler._replace(stream_stream=wrap_stream_response(handler.stream_stream))
    return handler


def _intercept(handler):
    try:
        if handler is None or not hasattr(handler, "_replace"):
            return None
        return own_service_name()
    except Exception:  # pylint: disable=broad-exception-caught
        LOGGER.debug("response peer: gRPC intercept failed", exc_info=True)
        return None


# Sync -------------------------------------------------------------------------------------------------------------


class _SyncContextProxy:
    def __init__(self, ctx, name):
        self._ctx, self._name, self._sent = ctx, name, False

    def send_initial_metadata(self, initial_metadata):
        if self._sent:
            return self._ctx.send_initial_metadata(initial_metadata)
        self._sent = True
        return self._ctx.send_initial_metadata(_merge(initial_metadata, self._name))

    def abort(self, *args, **kwargs):
        self.flush_name()
        return self._ctx.abort(*args, **kwargs)

    def abort_with_status(self, *args, **kwargs):
        self.flush_name()
        return self._ctx.abort_with_status(*args, **kwargs)

    def flush_name(self):
        if self._sent:
            return
        self._sent = True
        try:
            self._ctx.send_initial_metadata(((RESPONSE_HEADER, self._name),))
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: gRPC initial metadata failed", exc_info=True)

    def __getattr__(self, item):
        return getattr(self._ctx, item)


def sync_interceptor(grpc):
    proxy_cls = type(
        "_ResponsePeerServicerContext",
        (_SyncContextProxy, grpc.ServicerContext),
        _delegating_abstract_methods(grpc.ServicerContext, {"send_initial_metadata", "abort", "abort_with_status"}),
    )

    def wrap_unary_response(name):
        def decorate(behavior):
            @functools.wraps(behavior)
            def _behavior(request_or_iterator, context):
                proxy = proxy_cls(context, name)
                try:
                    response = behavior(request_or_iterator, proxy)
                except BaseException:
                    proxy.flush_name()
                    raise
                proxy.flush_name()
                return response

            return _behavior

        return decorate

    def wrap_stream_response(name):
        def decorate(behavior):
            @functools.wraps(behavior)
            def _behavior(request_or_iterator, context):
                proxy = proxy_cls(context, name)
                try:
                    for item in behavior(request_or_iterator, proxy):
                        proxy.flush_name()
                        yield item
                except BaseException:
                    proxy.flush_name()
                    raise
                proxy.flush_name()

            return _behavior

        return decorate

    class ResponsePeerServerInterceptor(grpc.ServerInterceptor):
        def intercept_service(self, continuation, handler_call_details):  # pylint: disable=no-self-use
            handler = continuation(handler_call_details)
            name = _intercept(handler)
            if name is None:
                return handler
            return _rewrap(handler, wrap_unary_response(name), wrap_stream_response(name))

    return ResponsePeerServerInterceptor()


# asyncio ----------------------------------------------------------------------------------------------------------


class _AioContextProxy:
    def __init__(self, ctx, name):
        self._ctx, self._name, self._sent = ctx, name, False

    async def send_initial_metadata(self, initial_metadata):
        if self._sent:
            return await self._ctx.send_initial_metadata(initial_metadata)
        self._sent = True
        return await self._ctx.send_initial_metadata(_merge(initial_metadata, self._name))

    async def write(self, message):
        await self.flush_name()
        return await self._ctx.write(message)

    async def abort(self, *args, **kwargs):
        await self.flush_name()
        return await self._ctx.abort(*args, **kwargs)

    async def abort_with_status(self, *args, **kwargs):
        await self.flush_name()
        return await self._ctx.abort_with_status(*args, **kwargs)

    async def flush_name(self):
        if self._sent:
            return
        self._sent = True
        try:
            await self._ctx.send_initial_metadata(((RESPONSE_HEADER, self._name),))
        except Exception:  # pylint: disable=broad-exception-caught
            LOGGER.debug("response peer: grpc.aio initial metadata failed", exc_info=True)

    def __getattr__(self, item):
        return getattr(self._ctx, item)


def aio_interceptor(aio):
    proxy_cls = type(
        "_ResponsePeerAioServicerContext",
        (_AioContextProxy, aio.ServicerContext),
        _delegating_abstract_methods(
            aio.ServicerContext, {"send_initial_metadata", "write", "abort", "abort_with_status"}
        ),
    )

    def wrap_unary_response(name):
        def decorate(behavior):
            @functools.wraps(behavior)
            async def _behavior(request_or_iterator, context):
                proxy = proxy_cls(context, name)
                try:
                    response = behavior(request_or_iterator, proxy)
                    if inspect.isawaitable(response):
                        response = await response
                except BaseException:
                    await proxy.flush_name()
                    raise
                await proxy.flush_name()
                return response

            return _behavior

        return decorate

    def wrap_stream_response(name):
        def decorate(behavior):
            if inspect.isasyncgenfunction(behavior):

                @functools.wraps(behavior)
                async def _async_generator(request_or_iterator, context):
                    proxy = proxy_cls(context, name)
                    try:
                        async for item in behavior(request_or_iterator, proxy):
                            await proxy.flush_name()
                            yield item
                    except BaseException:
                        await proxy.flush_name()
                        raise
                    await proxy.flush_name()

                return _async_generator

            # Coroutine style: the app streams with ``await context.write(message)``.
            @functools.wraps(behavior)
            async def _coroutine(request_or_iterator, context):
                proxy = proxy_cls(context, name)
                try:
                    result = behavior(request_or_iterator, proxy)
                    if inspect.isawaitable(result):
                        result = await result
                except BaseException:
                    await proxy.flush_name()
                    raise
                await proxy.flush_name()
                return result

            return _coroutine

        return decorate

    class ResponsePeerAioServerInterceptor(aio.ServerInterceptor):
        async def intercept_service(self, continuation, handler_call_details):  # pylint: disable=no-self-use
            handler = await continuation(handler_call_details)
            name = _intercept(handler)
            if name is None:
                return handler
            return _rewrap(handler, wrap_unary_response(name), wrap_stream_response(name))

    return ResponsePeerAioServerInterceptor()


# Install ----------------------------------------------------------------------------------------------------------


def _factory_wrapper(interceptor):
    def make_wrapper(original):
        @functools.wraps(original)
        def server(*args, **kwargs):
            try:
                # grpc.server / grpc.aio.server(thread_pool, handlers=None, interceptors=None, ...)
                if len(args) >= 3:
                    args = list(args)
                    args[2] = list(args[2] or ()) + [interceptor]
                else:
                    kwargs["interceptors"] = list(kwargs.get("interceptors") or ()) + [interceptor]
            except Exception:  # pylint: disable=broad-exception-caught
                LOGGER.debug("response peer: gRPC interceptor append failed", exc_info=True)
            return original(*args, **kwargs)

        return server

    return make_wrapper


def install() -> List[str]:
    if not module_available("grpc"):
        return []
    import grpc  # pylint: disable=import-outside-toplevel

    installed = []
    if not instrumentation_disabled("grpc_server") and patch(grpc, "server", _factory_wrapper(sync_interceptor(grpc))):
        installed.append("grpc_server")
    if instrumentation_disabled("grpc_aio_server"):
        return installed
    try:
        from grpc import aio  # pylint: disable=import-outside-toplevel
    except ImportError:
        return installed
    if patch(aio, "server", _factory_wrapper(aio_interceptor(aio))):
        installed.append("grpc_aio_server")
    return installed
