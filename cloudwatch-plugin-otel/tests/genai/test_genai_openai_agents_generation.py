# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The plugin's chat spans for LiteLLM and any-llm generation spans, with the real SDK span data and util-genai,
driven by hand (the SDK's own call path runs in test_genai_openai_agents_e2e.py)."""
import json
import logging
import sys

import pytest
from genai_helpers import (
    OLD,
    FakeLiteLLMInstrumentor,
    FakeOpenAIAgentsInstrumentor,
    fake_openllmetry_litellm_module,
    messages,
)
from plugins.opentelemetry.cloudwatch.genai import openai_agents as oa
from plugins.opentelemetry.cloudwatch.version import __version__

from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode

pytest.importorskip("agents")
pytest.importorskip("opentelemetry.util.genai")

# pylint: disable=wrong-import-position,wrong-import-order
from agents.tracing.span_data import GenerationSpanData, ResponseSpanData  # noqa: E402
from plugins.opentelemetry.cloudwatch.genai import _openai_agents_generation as gen  # noqa: E402

CONTENT = ("gen_ai.input.messages", "gen_ai.output.messages", "gen_ai.system_instructions", "gen_ai.tool.definitions")
INPUT = [
    {"role": "system", "content": "You are a helpful assistant."},
    {"role": "user", "content": [{"type": "text", "text": "What is the weather in Seattle?"}]},
    {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "call_1",
                "type": "function",
                "function": {"name": "get_weather", "arguments": '{"city": "Seattle"}'},
            }
        ],
    },
    {"role": "tool", "tool_call_id": "call_1", "content": "light rain"},
]
OUTPUT = [{"role": "assistant", "content": "It is raining.", "tool_calls": None, "reasoning_content": "Easy."}]
TOOLS = [
    {
        "type": "function",
        "function": {"name": "get_weather", "description": "The weather.", "parameters": {"type": "object"}},
    }
]
USAGE = {"requests": 1, "input_tokens": 11, "output_tokens": 7, "total_tokens": 18}


class FakeSpan:
    """An SDK span as processors see it: its data and error (hashable and weakly referenceable, as SDK spans are)."""

    def __init__(self, span_data, error=None):
        self.span_data = span_data
        self.error = error


def _generation(model="bedrock/fake-model", impl="litellm", **config):
    return GenerationSpanData(model=model, model_config={"model_impl": impl, **config} if impl else {})


@pytest.fixture
def make_processor(span_exporter, openai_agents_active, monkeypatch):
    """Registers the processor through the step, with util-genai capturing content or not, and OpenLLMetry's LiteLLM
    instrumentor instrumenting or not."""

    def make(capture=True, openllmetry=False):
        if capture:
            monkeypatch.setenv(OLD, "SPAN_ONLY")
        if openllmetry:
            monkeypatch.setitem(sys.modules, oa.OPENLLMETRY_LITELLM_MODULE, fake_openllmetry_litellm_module())
            FakeLiteLLMInstrumentor().instrument()
        added = []
        monkeypatch.setattr(gen, "add_trace_processor", added.append)
        assert oa.model_calls_step() == (oa.PLUGIN_BUT_LITELLM if openllmetry else oa.PLUGIN)
        (processor,) = added
        return processor

    return make


def _call(processor, span, data_input=INPUT, output=OUTPUT, usage=USAGE, tools=TOOLS):
    """As LitellmModel does: start the span, record the request and the response, end the span."""
    processor.on_span_start(span)
    span.span_data.input, span.span_data.tools = data_input, tools
    span.span_data.output, span.span_data.usage = output, usage
    processor.on_span_end(span)


def _chat_spans(span_exporter):
    return [span for span in span_exporter.get_finished_spans() if span.instrumentation_scope.name == gen.SCOPE_NAME]


def test_a_litellm_call_is_a_chat_client_span_with_its_content(make_processor, span_exporter):
    _call(make_processor(), FakeSpan(_generation()))

    (span,) = _chat_spans(span_exporter)
    assert span.name == "chat bedrock/fake-model" and span.kind is SpanKind.CLIENT
    assert span.instrumentation_scope.version == __version__
    attributes = span.attributes
    assert attributes["gen_ai.operation.name"] == "chat"
    assert attributes["gen_ai.provider.name"] == "aws.bedrock"
    assert attributes["gen_ai.request.model"] == "bedrock/fake-model"
    assert (attributes["gen_ai.usage.input_tokens"], attributes["gen_ai.usage.output_tokens"]) == (11, 7)
    assert json.loads(attributes["gen_ai.system_instructions"]) == [
        {"type": "text", "content": "You are a helpful assistant."}
    ]
    assert json.loads(attributes["gen_ai.input.messages"]) == [
        {"role": "user", "parts": [{"type": "text", "content": "What is the weather in Seattle?"}], "name": None},
        {
            "role": "assistant",
            "parts": [{"type": "tool_call", "id": "call_1", "name": "get_weather", "arguments": {"city": "Seattle"}}],
            "name": None,
        },
        {
            "role": "tool",
            "parts": [{"type": "tool_call_response", "id": "call_1", "response": "light rain"}],
            "name": None,
        },
    ]
    assert json.loads(attributes["gen_ai.output.messages"]) == [
        {
            "role": "assistant",
            "parts": [{"type": "reasoning", "content": "Easy."}, {"type": "text", "content": "It is raining."}],
            "finish_reason": "stop",
            "name": None,
        }
    ]
    assert json.loads(attributes["gen_ai.tool.definitions"]) == [
        {"type": "function", "name": "get_weather", "description": "The weather.", "parameters": {"type": "object"}}
    ]


def test_without_sdk_sensitive_data_only_the_metadata_is_recorded(make_processor, span_exporter):
    """``trace_include_sensitive_data=False``: the SDK records no input or output (nor tools)."""
    _call(make_processor(), FakeSpan(_generation()), data_input=None, output=None, tools=None)

    (span,) = _chat_spans(span_exporter)
    assert not set(CONTENT) & set(span.attributes)
    assert span.attributes["gen_ai.request.model"] == "bedrock/fake-model"
    assert span.attributes["gen_ai.provider.name"] == "aws.bedrock"
    assert (span.attributes["gen_ai.usage.input_tokens"], span.attributes["gen_ai.usage.output_tokens"]) == (11, 7)


def test_with_openllmetry_litellm_only_any_llm_calls_are_recorded(make_processor, span_exporter):
    processor = make_processor(openllmetry=True)
    _call(processor, FakeSpan(_generation("bedrock/fake-model", "litellm")))
    _call(processor, FakeSpan(_generation("anthropic/claude", "any-llm", provider="anthropic")))

    (span,) = _chat_spans(span_exporter)
    assert span.attributes["gen_ai.request.model"] == "anthropic/claude"


def test_openllmetry_litellm_loaded_but_not_instrumenting_leaves_litellm_calls_to_the_plugin(
    make_processor, span_exporter, monkeypatch
):
    """Installed but disabled (or failing to import, or pulled in by ``traceloop-sdk``), it records nothing."""
    monkeypatch.setitem(sys.modules, oa.OPENLLMETRY_LITELLM_MODULE, fake_openllmetry_litellm_module())
    processor = make_processor()
    _call(processor, FakeSpan(_generation("bedrock/fake-model", "litellm")))

    (span,) = _chat_spans(span_exporter)
    assert span.attributes["gen_ai.request.model"] == "bedrock/fake-model"


def test_openllmetry_litellm_is_checked_per_call(make_processor, span_exporter, monkeypatch):
    """Instrumenting after the plugin registered: LiteLLM calls go to it; uninstrumented again: back to the plugin."""
    monkeypatch.setitem(sys.modules, oa.OPENLLMETRY_LITELLM_MODULE, fake_openllmetry_litellm_module())
    processor = make_processor()
    FakeLiteLLMInstrumentor().instrument()
    _call(processor, FakeSpan(_generation("bedrock/first", "litellm")))
    FakeLiteLLMInstrumentor().uninstrument()
    _call(processor, FakeSpan(_generation("bedrock/second", "litellm")))

    (span,) = _chat_spans(span_exporter)
    assert span.attributes["gen_ai.request.model"] == "bedrock/second"


def test_an_upstream_uninstrumenting_meanwhile_does_not_turn_the_port_off(make_processor, span_exporter, caplog):
    """``uninstrument`` clears the processor before the instrumented flag: in between, the span is just skipped."""
    processor = make_processor()

    def uninstrumenting():
        FakeOpenAIAgentsInstrumentor()._is_instrumented_by_opentelemetry = False
        raise LookupError("cleared")

    processor._upstream_invocations = uninstrumenting
    _call(processor, FakeSpan(_generation()))

    assert span_exporter.get_finished_spans() == ()
    assert not processor.off and messages(caplog, logging.WARNING) == []


def test_without_content_capture_only_the_metadata_is_recorded(make_processor, span_exporter):
    _call(make_processor(capture=False), FakeSpan(_generation()))

    (span,) = _chat_spans(span_exporter)
    assert not set(CONTENT) & set(span.attributes)
    assert span.attributes["gen_ai.usage.input_tokens"] == 11


@pytest.mark.parametrize(
    "model,impl,config,provider",
    [
        ("bedrock/converse/us.anthropic.claude", "litellm", {}, "aws.bedrock"),
        ("anthropic/claude", "litellm", {}, "anthropic"),
        ("openai/gpt-4o", "litellm", {}, "openai"),
        ("vertex_ai/gemini-pro", "litellm", {}, "gcp.vertex_ai"),
        ("gemini/gemini-pro", "litellm", {}, "gcp.gemini"),
        ("groq/llama", "litellm", {}, None),
        ("gpt-4o", "litellm", {}, None),
        ("anthropic/claude", "any-llm", {"provider": "anthropic"}, "anthropic"),
        ("vertexai/gemini-pro", "any-llm", {"provider": "vertexai"}, "gcp.vertex_ai"),
        ("mistral/mistral-small", "any-llm", {"provider": "mistral"}, "mistral"),
    ],
)
def test_the_provider_comes_from_the_model_prefix_or_any_llm(
    make_processor, span_exporter, model, impl, config, provider
):
    _call(make_processor(), FakeSpan(_generation(model, impl, **config)))

    (span,) = _chat_spans(span_exporter)
    assert span.attributes.get("gen_ai.provider.name") == provider
    assert span.attributes["gen_ai.request.model"] == model


def test_the_provider_names_are_semconv_values():
    semconv = pytest.importorskip("opentelemetry.semconv._incubating.attributes.gen_ai_attributes")
    assert set(gen.PROVIDERS.values()) <= {value.value for value in semconv.GenAiProviderNameValues}


def test_all_zero_usage_is_no_usage(make_processor, span_exporter):
    usage = {"requests": 1, "input_tokens": 0, "output_tokens": 0, "total_tokens": 0}
    _call(make_processor(), FakeSpan(_generation()), usage=usage)

    (span,) = _chat_spans(span_exporter)
    assert "gen_ai.usage.input_tokens" not in span.attributes
    assert "gen_ai.usage.output_tokens" not in span.attributes


@pytest.mark.parametrize(
    "data",
    [
        GenerationSpanData(model="gpt-4o", model_config={"base_url": "https://api.openai.com/v1/"}),
        GenerationSpanData(model="gpt-4o", model_config=None),
        ResponseSpanData(),
    ],
    ids=["openai generation", "no model config", "responses"],
)
def test_other_model_calls_are_left_alone(make_processor, span_exporter, data):
    processor = make_processor()
    span = FakeSpan(data)
    processor.on_span_start(span)
    processor.on_span_end(span)
    assert span_exporter.get_finished_spans() == ()


def test_an_sdk_error_fails_the_span(make_processor, span_exporter):
    error = {"message": "Error getting response", "data": {"error": "boom"}}
    _call(make_processor(), FakeSpan(_generation(), error=error), output=None, usage=None)

    (span,) = _chat_spans(span_exporter)
    assert span.status.status_code is StatusCode.ERROR
    assert span.status.description == "Error getting response"
    assert span.attributes["error.type"] == "_OTHER"


def test_a_recording_failure_still_ends_the_span(make_processor, span_exporter, monkeypatch):
    def broken(invocation, data):
        raise TypeError("unexpected span data")

    monkeypatch.setattr(gen, "_record", broken)
    _call(make_processor(), FakeSpan(_generation()))

    (span,) = _chat_spans(span_exporter)
    assert span.status.status_code is StatusCode.UNSET


def test_the_chat_span_is_a_child_of_the_current_span_and_restores_it(make_processor, span_exporter):
    processor = make_processor()
    span = FakeSpan(_generation())
    with trace.get_tracer("test").start_as_current_span("invoke_agent weather_agent") as agent:
        processor.on_span_start(span)
        assert trace.get_current_span() is not agent  # the chat span is current during the model call
        processor.on_span_end(span)
        assert trace.get_current_span() is agent

    (chat,) = _chat_spans(span_exporter)
    assert chat.parent.span_id == agent.get_span_context().span_id


def test_a_span_the_upstream_processor_handles_is_skipped(make_processor, span_exporter):
    processor = make_processor()
    span = FakeSpan(_generation())
    FakeOpenAIAgentsInstrumentor()._processor._invocations[span] = object()

    _call(processor, span)
    assert span_exporter.get_finished_spans() == ()


def test_an_upstream_reshaped_while_running_turns_the_port_off(make_processor, span_exporter, caplog):
    processor = make_processor()
    FakeOpenAIAgentsInstrumentor()._processor = None

    _call(processor, FakeSpan(_generation()))
    _call(processor, FakeSpan(_generation()))

    assert span_exporter.get_finished_spans() == ()
    assert processor.off
    assert len(messages(caplog, logging.WARNING)) == 1
    assert "cannot check whether" in messages(caplog, logging.WARNING)[0]
    assert oa.model_calls_step() == oa.OFF_UNREADABLE


def test_nothing_is_recorded_once_the_upstream_stops_instrumenting(make_processor, span_exporter, caplog):
    processor = make_processor()
    FakeOpenAIAgentsInstrumentor().uninstrument()

    _call(processor, FakeSpan(_generation()))
    assert span_exporter.get_finished_spans() == ()
    assert not processor.off and messages(caplog, logging.WARNING) == []


def test_a_streamed_call_records_the_response_items(make_processor, span_exporter):
    response = {
        "object": "response",
        "output": [
            {"type": "reasoning", "summary": [{"type": "summary_text", "text": "Need the tool."}]},
            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Checking."}]},
            {"type": "function_call", "call_id": "call_1", "name": "get_weather", "arguments": '{"city": "Seattle"}'},
        ],
    }
    _call(make_processor(), FakeSpan(_generation()), output=[response])

    (span,) = _chat_spans(span_exporter)
    (message,) = json.loads(span.attributes["gen_ai.output.messages"])
    assert message["finish_reason"] == "tool_call"
    assert message["parts"] == [
        {"type": "reasoning", "content": "Need the tool."},
        {"type": "text", "content": "Checking."},
        {"type": "tool_call", "id": "call_1", "name": "get_weather", "arguments": {"city": "Seattle"}},
    ]


def test_the_processor_is_registered_once(make_processor, monkeypatch):
    processor = make_processor()
    monkeypatch.setattr(gen, "add_trace_processor", lambda p: pytest.fail("registered twice"))

    assert oa.model_calls_step() == oa.PLUGIN
    assert oa._processor is processor


def test_shutdown_ends_open_spans(make_processor, span_exporter):
    processor = make_processor()
    span = FakeSpan(_generation())  # held: the processor holds SDK spans weakly
    processor.on_span_start(span)
    processor.shutdown()
    assert len(_chat_spans(span_exporter)) == 1


def test_the_real_upstream_keeps_the_invocation_map_and_ignores_generation_spans():
    upstream = pytest.importorskip(oa.UPSTREAM_MODULE)
    instrumentor = upstream.OpenAIAgentsInstrumentor()
    assert oa.upstream_invocations() is None

    instrumentor.instrument()
    try:
        invocations = oa.upstream_invocations()
        assert invocations is instrumentor._processor._invocations
        span = FakeSpan(_generation())
        instrumentor._processor.on_span_start(span)
        assert span not in invocations  # the premise of the port (open-telemetry/opentelemetry-python-genai#1161)
    finally:
        instrumentor.uninstrument()
    assert oa.upstream_invocations() is None
