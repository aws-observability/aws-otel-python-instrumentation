# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The OpenAI Agents steps: the gate, the genai-openai warning, and when the model-call processor is registered,
against a fake upstream instrumentor and patched distribution metadata (no upstream packages needed)."""
import logging
import sys

import pytest
from genai_helpers import FakeOpenAIAgentsInstrumentor, fake_openai_agents_module, messages
from plugins.opentelemetry.cloudwatch.genai import _pipeline
from plugins.opentelemetry.cloudwatch.genai import openai_agents as oa

OPENAI_WARNING = (
    "CW-PLUGIN genai: OpenAI Agents: if you use OpenAI-client models, install "
    "opentelemetry-instrumentation-genai-openai; without it those model calls have no spans and AgentCore "
    "Evaluations cannot score traces with them"
)
UNREADABLE_WARNING = (
    "CW-PLUGIN genai: OpenAI Agents: cannot check whether opentelemetry-instrumentation-genai-openai-agents handles "
    "model calls itself; LiteLLM/any-llm model calls will not be recorded by the plugin"
)
GENAI_OPENAI = {oa.OPENAI_DIST: "1.3b0"}


def _warnings(caplog):
    return messages(caplog, logging.WARNING)


def test_upstream_is_not_imported_to_check_it(monkeypatch):
    monkeypatch.delitem(sys.modules, oa.UPSTREAM_MODULE, raising=False)
    assert oa.upstream_instrumented() is False
    assert oa.upstream_invocations() is None
    assert oa.openai_agents_step() is None and oa.model_calls_step() is None
    assert oa.UPSTREAM_MODULE not in sys.modules


def test_nothing_applies_while_the_upstream_instrumentor_is_not_instrumenting(monkeypatch, caplog):
    monkeypatch.setitem(sys.modules, oa.UPSTREAM_MODULE, fake_openai_agents_module())
    FakeOpenAIAgentsInstrumentor()  # the singleton exists, but was never instrumented

    assert not _pipeline.genai_instrumentation_active()
    assert oa.openai_agents_step() is None and oa.model_calls_step() is None
    assert messages(caplog) == []


def test_an_instrumenting_upstream_opens_the_gate(openai_agents_active):
    assert oa.upstream_instrumented()
    assert _pipeline.genai_instrumentation_active()
    FakeOpenAIAgentsInstrumentor().uninstrument()
    assert not _pipeline.genai_instrumentation_active()


@pytest.mark.parametrize(
    "extra", [{}, {"opentelemetry-instrumentation-openai-v2": "2.4b0"}], ids=["nothing", "openai-v2 only"]
)
def test_without_genai_openai_it_warns_once(openai_agents_active, installed, caplog, extra):
    installed.update(extra)

    assert oa.openai_agents_step() == oa.INSTRUMENTED
    assert oa.openai_agents_step() == oa.INSTRUMENTED
    assert _warnings(caplog) == [OPENAI_WARNING]


def test_with_genai_openai_it_is_silent(openai_agents_active, installed, caplog):
    installed.update(GENAI_OPENAI)

    assert oa.openai_agents_step() == oa.INSTRUMENTED
    assert messages(caplog) == []


def test_the_upstream_invocation_map_is_read_from_the_singleton(openai_agents_active):
    instance = FakeOpenAIAgentsInstrumentor()
    assert oa.upstream_invocations() is instance._processor._invocations


@pytest.mark.parametrize(
    "processor",
    [None, object(), type("Processor", (), {"_invocations": []})()],
    ids=["no processor", "no map", "not a mapping"],
)
def test_an_unreadable_upstream_turns_the_port_off_with_one_warning(
    openai_agents_active, installed, monkeypatch, caplog, processor
):
    installed.update(GENAI_OPENAI)
    monkeypatch.setattr(oa, "_GENERATION_MODULE", "not.importable")
    FakeOpenAIAgentsInstrumentor()._processor = processor

    with pytest.raises(LookupError):
        oa.upstream_invocations()
    assert oa.model_calls_step() == oa.OFF_UNREADABLE
    assert oa.model_calls_step() == oa.OFF_UNREADABLE
    assert oa._processor is None
    assert _warnings(caplog) == [UNREADABLE_WARNING]


def test_an_upstream_uninstrumenting_meanwhile_is_not_unreadable(openai_agents_active, installed, monkeypatch, caplog):
    """``uninstrument`` clears the processor before the instrumented flag: in between, nothing is latched."""
    monkeypatch.setattr(oa, "_GENERATION_MODULE", "not.importable")

    def uninstrumenting():
        FakeOpenAIAgentsInstrumentor()._is_instrumented_by_opentelemetry = False
        raise LookupError("cleared")

    monkeypatch.setattr(oa, "upstream_invocations", uninstrumenting)

    assert oa.model_calls_step() is None
    assert oa._processor is None and _warnings(caplog) == []
