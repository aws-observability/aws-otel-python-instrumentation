# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The session.id, demotion and resource steps apply only while a bridged GenAI integration is in use, and
never under the kill switch (no upstream packages needed, except in the import check)."""
import json
import subprocess
import sys

import pytest
from genai_helpers import (
    FakeLangChainInstrumentor,
    FakeLlamaIndexInstrumentor,
    FakeOpenAIAgentsInstrumentor,
    child_env,
    run_child,
    summary_parts,
)
from plugins.opentelemetry.cloudwatch import _auto_instrumentation
from plugins.opentelemetry.cloudwatch.genai import _pipeline
from plugins.opentelemetry.cloudwatch.genai import langchain as lc
from plugins.opentelemetry.cloudwatch.genai import openai_agents as oa

from opentelemetry import propagate, trace

INTEGRATIONS = ("langchain", "llama_index", "openai_agents", "strands")
FIXTURES = {"langchain": "genai_active", "llama_index": "llama_index_active", "openai_agents": "openai_agents_active"}


def _state():
    provider = trace.get_tracer_provider()
    return provider._active_span_processor._span_processors, provider.resource, propagate.get_global_textmap()


@pytest.fixture
def use(request, installed, monkeypatch):
    """Puts integrations in use: LangChain, LlamaIndex and OpenAI Agents as (fake) instrumenting singletons, Strands
    as an installed distribution. The LangChain step never activates the real instrumentor, and the OpenAI Agents
    model-call step never registers a processor."""
    monkeypatch.setattr(lc, "_langchain_core_present", lambda: False)
    monkeypatch.setattr(oa, "model_calls_step", lambda: None)

    def use(*names):
        for name in names:
            if name == "strands":
                installed[_pipeline.STRANDS_DIST] = "1.68.0"
            else:
                request.getfixturevalue(FIXTURES[name])

    return use


@pytest.mark.parametrize("names", [(), *((name,) for name in INTEGRATIONS), INTEGRATIONS], ids=str)
def test_the_gate_truth_table(use, names):
    use(*names)
    assert _pipeline.genai_instrumentation_active() is bool(names)


def test_the_gate_follows_the_instrumentor_singletons(genai_active, llama_index_active, openai_agents_active):
    FakeLangChainInstrumentor().uninstrument()
    assert _pipeline.genai_instrumentation_active()
    FakeLlamaIndexInstrumentor().uninstrument()
    assert _pipeline.genai_instrumentation_active()
    FakeOpenAIAgentsInstrumentor().uninstrument()
    assert not _pipeline.genai_instrumentation_active()  # the modules are still imported, but not instrumenting


def test_no_active_genai_instrumentation_installs_nothing(use, span_exporter):
    before = _state()

    _auto_instrumentation.post_instrument()

    assert _state() == before
    assert set(_auto_instrumentation._results.values()) == {None}  # no step applied


@pytest.mark.parametrize("name", INTEGRATIONS)
def test_each_integration_alone_installs_everything(use, span_exporter, name):
    use(name)
    processors, _, textmap = _state()

    _auto_instrumentation.post_instrument()

    after_processors, after_resource, after_textmap = _state()
    assert len(after_processors) == len(processors) + 2
    assert after_resource.attributes["aws.service.type"] == "gen_ai_agent"
    assert after_textmap is textmap  # no step changes global propagation


@pytest.mark.parametrize("env", [{"CW_PLUGIN_GENAI_ENABLED": "false"}, {"OTEL_SDK_DISABLED": "true"}])
@pytest.mark.parametrize("name", INTEGRATIONS)
def test_the_kill_switch_covers_every_integration(use, span_exporter, monkeypatch, env, name):
    use(name)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    before = _state()

    _auto_instrumentation.post_instrument()

    assert _state() == before
    assert _auto_instrumentation._results == {}


IMPORT_CHECK = """
import importlib.metadata, json, sys
from plugins.opentelemetry.cloudwatch.genai import _pipeline, llama_index, openai_agents
active = _pipeline.genai_instrumentation_active()
_pipeline.strands_step()
llama_index.llama_index_step()
openai_agents.openai_agents_step()
openai_agents.model_calls_step()
try:
    importlib.metadata.version("strands-agents")
    strands = True
except importlib.metadata.PackageNotFoundError:
    strands = False
frameworks = ("strands", "llama_index", "langchain_core", "agents", "litellm", "opentelemetry.instrumentation.genai")
imported = sorted(name for name in sys.modules if name.startswith(frameworks))
print(json.dumps({"active": active, "strands_installed": strands, "imported": imported}))
"""


def test_the_gate_and_the_framework_steps_import_nothing():
    """With the real installed distributions, in a fresh interpreter."""
    proc = subprocess.run(
        [sys.executable, "-I", "-c", IMPORT_CHECK], capture_output=True, text=True, env=child_env(), check=False
    )
    assert proc.returncode == 0, proc.stderr
    report = json.loads(proc.stdout)
    assert report["imported"] == []
    assert report["active"] is report["strands_installed"]


def test_a_non_genai_app_is_untouched():
    """The real loader and hooks in an app with no GenAI framework: no processor, resource or propagator change,
    and no GenAI step reports anything."""
    report, _ = run_child("child_non_genai.py")

    assert report["after"] == report["before"]
    assert report["imported"] == []
    assert [r for r in report["records"] if r["level"] in ("WARNING", "ERROR")] == []
    for record in report["records"]:
        if record["level"] == "INFO":  # at most the content-capture outcome, when util-genai is installed
            assert set(summary_parts(record["msg"])) <= {"content capture"}, record
