# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Child process for test_genai_strands_e2e.py; not a test module.

Usage: ``python -I child_strands.py``. Runs the real loader with only this package's hooks (Strands traces itself
and has no instrumentor), then a Strands ``Agent`` with one tool over a fake ``Model`` (no network), inside a
SERVER span whose context is extracted from a ``baggage: session.id=S1`` request. Prints the spans as JSON on
stdout.
"""
import json
import os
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

ANSWER = "It is raining lightly in Seattle."
# Per model call: (input tokens, output tokens).
USAGE = [(11, 7), (23, 5)]


def _fake_model():
    """A Strands model that asks for the tool, then answers, as a provider's stream events."""
    # pylint: disable=import-outside-toplevel
    from strands.models import Model

    class FakeModel(Model):
        def __init__(self):
            self.calls = 0

        def update_config(self, **model_config):
            pass

        def get_config(self):
            return {"model_id": "fake-model"}

        async def structured_output(self, output_model, prompt, system_prompt=None, **kwargs):
            raise NotImplementedError
            yield  # pylint: disable=unreachable

        async def stream(self, messages, tool_specs=None, system_prompt=None, **kwargs):
            tokens_in, tokens_out = USAGE[self.calls]
            self.calls += 1
            yield {"messageStart": {"role": "assistant"}}
            if self.calls == 1:
                tool = {"toolUseId": "call_1", "name": "get_weather"}
                yield {"contentBlockStart": {"start": {"toolUse": tool}}}
                yield {"contentBlockDelta": {"delta": {"toolUse": {"input": '{"city": "Seattle"}'}}}}
                yield {"contentBlockStop": {}}
                yield {"messageStop": {"stopReason": "tool_use"}}
            else:
                yield {"contentBlockDelta": {"delta": {"text": ANSWER}}}
                yield {"contentBlockStop": {}}
                yield {"messageStop": {"stopReason": "end_turn"}}
            usage = {"inputTokens": tokens_in, "outputTokens": tokens_out, "totalTokens": tokens_in + tokens_out}
            yield {"metadata": {"usage": usage, "metrics": {"latencyMs": 1}}}

    return FakeModel()


def _run_agent():
    # pylint: disable=import-outside-toplevel
    from strands import Agent, tool

    @tool
    def get_weather(city: str) -> str:
        """Return the current weather for a city."""
        return f"light rain in {city}, 52F"

    agent = Agent(name="weather_agent", model=_fake_model(), tools=[get_weather], callback_handler=None)

    # As a WSGI/ASGI instrumentation does: extract with the global textmap, attach, start the SERVER span.
    token = context.attach(propagate.extract({"baggage": "session.id=S1"}))
    try:
        with trace.get_tracer("server").start_as_current_span("POST /invocations", kind=SpanKind.SERVER):
            result = agent("What is the weather in Seattle?")
    finally:
        context.detach(token)
    assert ANSWER in str(result), result


def _jsonable(value):
    return list(value) if isinstance(value, tuple) else value


def main():
    exporter = InMemorySpanExporter()
    provider = TracerProvider(resource=Resource.create({"service.name": "weather-agent"}))
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)

    hide_frameworks("langchain")
    _restrict_entry_points(())
    _load._load_instrumentors(DefaultDistro())
    imported_by_the_hooks = "strands" in sys.modules

    trace.get_tracer("app").start_span("startup").end()  # outside any request
    _run_agent()

    spans = [
        {
            "name": span.name,
            "kind": span.kind.name,
            "scope": span.instrumentation_scope.name,
            "attributes": {key: _jsonable(value) for key, value in span.attributes.items()},
            "resource": dict(span.resource.attributes),
        }
        for span in exporter.get_finished_spans()
    ]
    print(json.dumps({"spans": spans, "strands_imported_by_the_hooks": imported_by_the_hooks}))


if __name__ == "__main__":
    main()
