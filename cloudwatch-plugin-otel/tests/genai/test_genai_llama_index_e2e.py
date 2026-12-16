# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""End to end in a ``python -I`` child: the real loader and hooks, the upstream LlamaIndex, genai-bedrock and
botocore instrumentations, and a LlamaIndex FunctionAgent over a canned Bedrock client, under baggage
``session.id``. Both Bedrock instrumentations make a CLIENT ``chat`` span per model call, one inside the other
(genai-bedrock is loaded first here, as the loader finds it in this env, so botocore's is outer). With streaming,
botocore's span ends when the call returns and genai-bedrock's when the stream is consumed, after its parent."""
import pytest
from genai_helpers import OLD, child_env, plugin_entry_points, run_child, summary_parts

pytest.importorskip("opentelemetry.instrumentation.genai.llama_index")
pytest.importorskip("opentelemetry.instrumentation.genai.bedrock")
pytest.importorskip("opentelemetry.instrumentation.botocore")
pytest.importorskip("llama_index.core.agent.workflow")
pytest.importorskip("llama_index.llms.bedrock_converse")

from child_llama_index import STREAM_USAGE, USAGE  # noqa: E402  pylint: disable=wrong-import-position

LLAMA_INDEX_SCOPE = "opentelemetry.instrumentation.genai.llama_index"
GENAI_BEDROCK_SCOPE = "opentelemetry.instrumentation.genai.bedrock"
BOTOCORE_SCOPE = "opentelemetry.instrumentation.botocore.bedrock-runtime"
ORDER = "llama_index,bedrock,botocore"


@pytest.fixture(scope="module", params=["converse", "stream"])
def child_run(request):
    for group in ("opentelemetry_pre_instrument", "opentelemetry_post_instrument"):
        plugin_entry_points(group)
    args = [ORDER] + (["stream"] if request.param == "stream" else [])
    report, stderr = run_child("child_llama_index.py", *args, env=child_env(**{OLD: "true"}))
    usage = STREAM_USAGE if request.param == "stream" else USAGE
    return report["spans"], stderr, usage, request.param


def _request_spans(spans):
    return [span for span in spans if span["name"] != "startup"]


def _chat(spans):
    return [span for span in spans if span["attributes"].get("gen_ai.operation.name") == "chat"]


def test_every_span_of_the_request_has_the_session_id(child_run):
    spans, _, _, mode = child_run
    request = _request_spans(spans)
    operations = {span["attributes"].get("gen_ai.operation.name") for span in request}
    if mode == "stream":
        # llama-index-llms-bedrock-converse runs the stream in an executor without the request context
        # (utils.py: `loop.run_in_executor(None, _producer)`), so its chat spans are not checked here.
        request = [span for span in request if span["attributes"].get("gen_ai.operation.name") != "chat"]
        assert "invoke_agent" in operations, operations
    else:
        assert {"invoke_agent", "chat", "execute_tool"} <= operations, operations
    assert [span["attributes"].get("session.id") for span in request] == ["S1"] * len(request)
    (startup,) = [span for span in spans if span["name"] == "startup"]
    assert "session.id" not in startup["attributes"]


def test_one_client_chat_span_per_model_call_and_the_outer_one_is_demoted(child_run):
    spans, _, usage, _ = child_run
    chat = _chat(spans)
    client = [span for span in chat if span["kind"] == "CLIENT"]
    internal = [span for span in chat if span["kind"] == "INTERNAL"]
    assert len(client) == len(internal) == len(usage), chat
    assert {span["scope"] for span in internal} == {BOTOCORE_SCOPE}
    assert {span["scope"] for span in client} == {GENAI_BEDROCK_SCOPE}
    assert {span["parent_id"] for span in client} == {span["span_id"] for span in internal}  # nested pairs
    assert not any(span["scope"] == LLAMA_INDEX_SCOPE for span in chat)  # upstream LlamaIndex emits none


def test_client_token_sums_equal_the_true_usage(child_run):
    spans, _, usage, _ = child_run
    chat = _chat(spans)
    for index, key in enumerate(("gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens")):
        true_usage = sum(call[index] for call in usage)
        assert sum(span["attributes"].get(key, 0) for span in chat if span["kind"] == "CLIENT") == true_usage
        # Both spans of each pair carry the usage: counted on both, the tokens would double.
        assert sum(span["attributes"].get(key, 0) for span in chat) == 2 * true_usage


def test_genai_bedrock_records_the_messages(child_run):
    for span in _chat(child_run[0]):
        if span["scope"] == GENAI_BEDROCK_SCOPE:
            assert span["attributes"].get("gen_ai.input.messages"), span  # `true` reached util-genai


def test_the_resource_has_the_agent_identity(child_run):
    for span in child_run[0]:
        assert span["resource"].get("aws.service.type") == "gen_ai_agent", span["name"]


def test_the_summary_line_names_llama_index(child_run):
    stderr = child_run[1]
    plugin_lines = [line for line in stderr.splitlines() if "CW-PLUGIN genai: " in line]
    assert not any("WARNING" in line for line in plugin_lines), stderr
    (summary,) = [line for line in plugin_lines if " INFO " in line]
    parts = summary_parts(summary[summary.index("CW-PLUGIN genai: ") :])
    assert parts == {
        "content capture": "SPAN_ONLY (translated from true)",
        "llama_index": "instrumented",
        "session.id": "on",
        "nested chat demotion": "on",
        "agent identity": "service.type",
    }, summary
