# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""End to end in a ``python -I`` child: the real loader and hooks, the upstream OpenAI Agents instrumentation, and
an Agents SDK Agent with one tool over ``LitellmModel`` with canned LiteLLM responses (offline), under baggage
``session.id``; with ``Runner.run`` and ``Runner.run_streamed``. Upstream emits no model-call spans for LiteLLM, so
the plugin's ``chat`` spans are the only ones."""
import json

import pytest
from genai_helpers import OLD, child_env, plugin_entry_points, run_child, summary_parts

pytest.importorskip("opentelemetry.instrumentation.genai.openai_agents")
pytest.importorskip("agents.extensions.models.litellm_model")

from child_openai_agents import MODEL, USAGE  # noqa: E402  pylint: disable=wrong-import-position

PLUGIN_SCOPE = "cloudwatch.plugin.otel.genai.openai_agents"
UPSTREAM_SCOPE = "opentelemetry.instrumentation.genai.openai_agents"


@pytest.fixture(scope="module", params=["run", "stream"])
def child_run(request):
    for group in ("opentelemetry_pre_instrument", "opentelemetry_post_instrument"):
        plugin_entry_points(group)
    args = ["stream"] if request.param == "stream" else []
    report, stderr = run_child("child_openai_agents.py", *args, env=child_env(**{OLD: "true"}))
    return report, stderr, request.param


def _chat(spans):
    return [span for span in spans if span["attributes"].get("gen_ai.operation.name") == "chat"]


def test_one_plugin_chat_span_per_model_call_under_invoke_agent(child_run):
    report, _, mode = child_run
    spans = report["spans"]
    assert [call["stream"] for call in report["calls"]] == [mode == "stream"] * len(USAGE)
    chat = _chat(spans)
    assert len(chat) == len(report["calls"]) == len(USAGE)
    assert {(span["scope"], span["kind"]) for span in chat} == {(PLUGIN_SCOPE, "CLIENT")}
    (agent,) = [span for span in spans if span["attributes"].get("gen_ai.operation.name") == "invoke_agent"]
    assert agent["scope"] == UPSTREAM_SCOPE
    assert {span["parent_id"] for span in chat} == {agent["span_id"]}
    for span in chat:
        assert span["name"] == f"chat {MODEL}"
        assert span["attributes"]["gen_ai.provider.name"] == "aws.bedrock"
        assert span["status"] == "UNSET"


def test_the_tokens_match_each_model_call(child_run):
    chat = _chat(child_run[0]["spans"])
    tokens = [
        (s["attributes"]["gen_ai.usage.input_tokens"], s["attributes"]["gen_ai.usage.output_tokens"]) for s in chat
    ]
    assert tokens == USAGE


def test_the_messages_are_recorded(child_run):
    first, second = _chat(child_run[0]["spans"])
    for span in (first, second):
        assert (
            json.loads(span["attributes"]["gen_ai.system_instructions"])[0]["content"] == "You are a helpful assistant."
        )
        assert json.loads(span["attributes"]["gen_ai.tool.definitions"])[0]["name"] == "get_weather"
    (asked,) = json.loads(first["attributes"]["gen_ai.output.messages"])
    assert [part["type"] for part in asked["parts"]] == ["tool_call"] and asked["finish_reason"] == "tool_call"
    roles = [message["role"] for message in json.loads(second["attributes"]["gen_ai.input.messages"])]
    assert roles == ["user", "assistant", "tool"]
    (answer,) = json.loads(second["attributes"]["gen_ai.output.messages"])
    assert answer["parts"] == [{"type": "text", "content": "It is raining lightly in Seattle."}]


def test_every_span_of_the_request_has_the_session_id(child_run):
    spans = child_run[0]["spans"]
    request = [span for span in spans if span["name"] != "startup"]
    operations = {span["attributes"].get("gen_ai.operation.name") for span in request}
    assert {"invoke_workflow", "invoke_agent", "chat", "execute_tool"} <= operations, operations
    assert [span["attributes"].get("session.id") for span in request] == ["S1"] * len(request)
    (startup,) = [span for span in spans if span["name"] == "startup"]
    assert "session.id" not in startup["attributes"]


def test_the_resource_has_the_agent_identity(child_run):
    for span in child_run[0]["spans"]:
        assert span["resource"].get("aws.service.type") == "gen_ai_agent", span["name"]


def test_the_summary_line_and_the_one_warning(child_run):
    stderr = child_run[1]
    assert "Failed to detach context" not in stderr  # each chat span ends in the context it started in
    plugin_lines = [line for line in stderr.splitlines() if "CW-PLUGIN genai: " in line]
    (warning,) = [line for line in plugin_lines if " WARNING " in line]
    assert "unless opentelemetry-instrumentation-genai-openai is installed" in warning  # this env does not have it
    (summary,) = [line for line in plugin_lines if " INFO " in line]
    parts = summary_parts(summary[summary.index("CW-PLUGIN genai: ") :])
    assert parts == {
        "content capture": "SPAN_ONLY (translated from true)",
        "openai_agents": "instrumented",
        "litellm/any-llm model calls": "plugin",
        "session.id": "on",
        "nested chat demotion": "on",
        "agent identity": "service.type",
    }, summary
