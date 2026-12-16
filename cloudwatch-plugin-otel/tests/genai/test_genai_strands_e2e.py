# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""End to end in a ``python -I`` child: the real loader and hooks, and a Strands Agent (which traces itself) with
one tool over a fake model, under baggage ``session.id``."""
import pytest
from genai_helpers import plugin_entry_points, run_child, summary_parts

pytest.importorskip("strands")

from child_strands import USAGE  # noqa: E402  pylint: disable=wrong-import-position

STRANDS_SCOPE = "strands.telemetry.tracer"


@pytest.fixture(scope="module")
def child_run():
    for group in ("opentelemetry_pre_instrument", "opentelemetry_post_instrument"):
        plugin_entry_points(group)
    report, stderr = run_child("child_strands.py")
    return report, stderr


def test_every_span_of_the_request_has_the_session_id(child_run):
    spans = child_run[0]["spans"]
    request = [span for span in spans if span["name"] != "startup"]
    operations = {span["attributes"].get("gen_ai.operation.name") for span in request}
    assert {"invoke_agent", "chat", "execute_tool"} <= operations, operations
    assert {span["scope"] for span in request} == {STRANDS_SCOPE, "server"}
    assert [span["attributes"].get("session.id") for span in request] == ["S1"] * len(request)
    (startup,) = [span for span in spans if span["name"] == "startup"]
    assert "session.id" not in startup["attributes"]


def test_strands_chat_spans_are_internal_and_untouched(child_run):
    chat = [span for span in child_run[0]["spans"] if span["attributes"].get("gen_ai.operation.name") == "chat"]
    assert len(chat) == len(USAGE)
    assert {span["kind"] for span in chat} == {"INTERNAL"}  # nothing for the demotion to do


def test_the_resource_has_the_agent_identity(child_run):
    for span in child_run[0]["spans"]:
        assert span["resource"].get("aws.service.type") == "gen_ai_agent", span["name"]


def test_the_hooks_do_not_import_strands(child_run):
    assert child_run[0]["strands_imported_by_the_hooks"] is False


def test_the_summary_line_names_strands(child_run):
    _, stderr = child_run
    plugin_lines = [line for line in stderr.splitlines() if "CW-PLUGIN genai: " in line]
    assert not any("WARNING" in line for line in plugin_lines), stderr
    (summary,) = [line for line in plugin_lines if " INFO " in line]
    parts = summary_parts(summary[summary.index("CW-PLUGIN genai: ") :])
    assert parts["strands"] == "installed", summary
    assert parts["session.id"] == parts["nested chat demotion"] == "on", summary
    assert parts["agent identity"] == "service.type", summary
