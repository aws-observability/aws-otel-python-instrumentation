# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Child process for test_genai_openai_agents_e2e.py; not a test module.

Usage: ``python -I child_openai_agents.py [stream]``. Runs the real loader with this package's hooks and the real
upstream ``openai_agents`` entry point, then an OpenAI Agents SDK ``Agent`` with one tool over the SDK's
``LitellmModel`` (``Runner.run``, or ``Runner.run_streamed`` with ``stream``), inside a SERVER span whose context is
extracted from a ``baggage: session.id=S1`` request. Offline: ``litellm.acompletion`` is replaced with canned
responses (a ``ModelResponse``, or ``ChatCompletionChunk`` streams), so the SDK's own ``LitellmModel`` code, and
its generation spans, run for real; LiteLLM reads its bundled cost map; and sockets refuse to connect. Prints the
spans as JSON on stdout.
"""
import asyncio
import json
import os
import socket
import sys

from opentelemetry import context, propagate, trace
from opentelemetry.instrumentation.auto_instrumentation import _load
from opentelemetry.instrumentation.distro import DefaultDistro
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # `-I` leaves this directory off sys.path

from child_e2e import _restrict_entry_points, hide_frameworks  # noqa: E402  pylint: disable=wrong-import-position

MODEL = "bedrock/fake-model"
ANSWER = "It is raining lightly in Seattle."
# Per model call: (input tokens, output tokens).
USAGE = [(11, 7), (23, 5)]


def _no_network(*args, **kwargs):
    raise OSError("network access is disabled in this test")


def _offline():
    os.environ["LITELLM_LOCAL_MODEL_COST_MAP"] = "True"  # else importing litellm fetches the model cost map
    socket.socket.connect = _no_network
    socket.socket.connect_ex = _no_network
    socket.create_connection = _no_network
    socket.getaddrinfo = _no_network


def _model_response(index):
    """A LiteLLM ``ModelResponse``: the tool call, then the answer."""
    # pylint: disable=import-outside-toplevel
    from litellm.types.utils import ChatCompletionMessageToolCall, Choices, Function, Message, ModelResponse, Usage

    tokens_in, tokens_out = USAGE[index]
    if index == 0:
        call = ChatCompletionMessageToolCall(
            id="call_1", type="function", function=Function(name="get_weather", arguments='{"city": "Seattle"}')
        )
        choice = Choices(index=0, finish_reason="tool_calls", message=Message(role="assistant", tool_calls=[call]))
    else:
        choice = Choices(index=0, finish_reason="stop", message=Message(role="assistant", content=ANSWER))
    usage = Usage(prompt_tokens=tokens_in, completion_tokens=tokens_out, total_tokens=tokens_in + tokens_out)
    return ModelResponse(id=f"resp_{index}", model=MODEL, choices=[choice], usage=usage)


async def _chunks(index):
    """The same two responses as ``ChatCompletionChunk`` streams, with usage on the last chunk."""
    # pylint: disable=import-outside-toplevel
    from openai.types.chat import ChatCompletionChunk
    from openai.types.chat.chat_completion_chunk import (
        Choice,
        ChoiceDelta,
        ChoiceDeltaToolCall,
        ChoiceDeltaToolCallFunction,
    )
    from openai.types.completion_usage import CompletionUsage

    tokens_in, tokens_out = USAGE[index]
    if index == 0:
        function = ChoiceDeltaToolCallFunction(name="get_weather", arguments='{"city": "Seattle"}')
        delta = ChoiceDelta(role="assistant", tool_calls=[ChoiceDeltaToolCall(index=0, id="call_1", function=function)])
        finish_reason = "tool_calls"
    else:
        delta, finish_reason = ChoiceDelta(role="assistant", content=ANSWER), "stop"
    usage = CompletionUsage(prompt_tokens=tokens_in, completion_tokens=tokens_out, total_tokens=tokens_in + tokens_out)
    common = {"id": f"resp_{index}", "created": 0, "model": MODEL, "object": "chat.completion.chunk"}
    yield ChatCompletionChunk(choices=[Choice(index=0, delta=delta)], **common)
    yield ChatCompletionChunk(choices=[Choice(index=0, delta=ChoiceDelta(), finish_reason=finish_reason)], **common)
    yield ChatCompletionChunk(choices=[], usage=usage, **common)


def _fake_litellm(calls):
    """Replaces ``litellm.acompletion``, which ``LitellmModel`` calls by attribute."""
    import litellm  # pylint: disable=import-outside-toplevel

    async def acompletion(**kwargs):
        index = len(calls)
        calls.append({"model": kwargs["model"], "stream": kwargs.get("stream")})
        return _chunks(index) if kwargs.get("stream") else _model_response(index)

    litellm.acompletion = acompletion


async def _run(agent, streaming):
    # pylint: disable=import-outside-toplevel
    from agents import Runner

    question = "What is the weather in Seattle?"
    if not streaming:
        return (await Runner.run(agent, question)).final_output
    result = Runner.run_streamed(agent, question)
    async for _ in result.stream_events():
        pass
    return result.final_output


def _run_agent(streaming):
    # pylint: disable=import-outside-toplevel
    from agents import Agent, function_tool
    from agents.extensions.models.litellm_model import LitellmModel

    @function_tool
    def get_weather(city: str) -> str:
        """Return the current weather for a city."""
        return f"light rain in {city}, 52F"

    agent = Agent(
        name="weather_agent",
        instructions="You are a helpful assistant.",
        tools=[get_weather],
        model=LitellmModel(model=MODEL, api_key="testing"),
    )
    # As a WSGI/ASGI instrumentation does: extract with the global textmap, attach, start the SERVER span.
    token = context.attach(propagate.extract({"baggage": "session.id=S1"}))
    try:
        with trace.get_tracer("server").start_as_current_span("POST /invocations", kind=SpanKind.SERVER):
            answer = asyncio.run(_run(agent, streaming))
    finally:
        context.detach(token)
    assert answer == ANSWER, answer


def _jsonable(value):
    return list(value) if isinstance(value, tuple) else value


def main():
    _offline()
    exporter = InMemorySpanExporter()
    provider = TracerProvider(resource=Resource.create({"service.name": "weather-agent"}))
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)

    # Drop the SDK's default processor, which exports to OpenAI: this test is offline.
    from agents.tracing import set_trace_processors  # pylint: disable=import-outside-toplevel

    set_trace_processors([])
    hide_frameworks("langchain", "strands")
    _restrict_entry_points(("openai_agents",))
    _load._load_instrumentors(DefaultDistro())

    calls = []
    _fake_litellm(calls)
    trace.get_tracer("app").start_span("startup").end()  # outside any request
    _run_agent(streaming=sys.argv[1:] == ["stream"])

    spans = [
        {
            "name": span.name,
            "kind": span.kind.name,
            "scope": span.instrumentation_scope.name,
            "span_id": span.context.span_id,
            "parent_id": span.parent.span_id if span.parent else None,
            "status": span.status.status_code.name,
            "attributes": {key: _jsonable(value) for key, value in span.attributes.items()},
            "resource": dict(span.resource.attributes),
        }
        for span in exporter.get_finished_spans()
    ]
    print(json.dumps({"spans": spans, "calls": calls}))


if __name__ == "__main__":
    main()
