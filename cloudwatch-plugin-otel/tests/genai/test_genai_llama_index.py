# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The LlamaIndex step's warnings, against a fake instrumentor and patched distribution metadata; and the real
upstream instrumentor, when installed."""
import logging
import sys

import pytest
from genai_helpers import messages
from plugins.opentelemetry.cloudwatch import _auto_instrumentation
from plugins.opentelemetry.cloudwatch.genai import llama_index as li

CORE = {"llama-index-core": "0.14.26"}
UPSTREAM = {"opentelemetry-instrumentation-genai-llama-index": "1.3b0"}
NOT_INSTALLED_WARNING = (
    "CW-PLUGIN genai: llama-index is installed but opentelemetry-instrumentation-genai-llama-index is not; "
    "install it to get LlamaIndex spans"
)
NO_PROVIDER_WARNING = (
    "CW-PLUGIN genai: LlamaIndex traces have no model-call spans with message content unless a provider "
    "instrumentation is installed, e.g. opentelemetry-instrumentation-genai-bedrock; without one, AgentCore "
    "Evaluations cannot score these traces"
)


def _warnings(caplog):
    return messages(caplog, logging.WARNING)


def test_no_llama_index_is_silent(installed, caplog):
    assert li.llama_index_step() is None
    installed.update(UPSTREAM)  # the instrumentation alone, without the framework
    assert li.llama_index_step() is None
    assert messages(caplog) == []


def test_llama_index_without_the_upstream_instrumentation_warns_once(installed, monkeypatch, caplog):
    monkeypatch.delitem(sys.modules, li.UPSTREAM_MODULE, raising=False)
    installed.update(CORE)

    assert li.llama_index_step() == li.NOT_INSTALLED
    assert li.llama_index_step() == li.NOT_INSTALLED
    assert _warnings(caplog) == [NOT_INSTALLED_WARNING]
    assert li.UPSTREAM_MODULE not in sys.modules


def test_installed_but_not_instrumenting_is_left_to_the_loader(installed, caplog):
    installed.update({**CORE, **UPSTREAM, "opentelemetry-instrumentation-genai-bedrock": "1.3b0"})

    assert li.llama_index_step() is None  # disabled, or skipped by the loader's dependency check
    assert messages(caplog) == []


@pytest.mark.parametrize(
    "extra",
    [{}, {"opentelemetry-instrumentation-botocore": "0.66b2"}, {"opentelemetry-instrumentation-openai-v2": "2.4b0"}],
    ids=["none", "botocore", "openai-v2"],  # content in log events, not on the span
)
def test_instrumenting_without_a_provider_warns_once(llama_index_active, installed, caplog, extra):
    installed.update({**CORE, **UPSTREAM, **extra})

    assert li.llama_index_step() == li.NO_PROVIDER
    assert li.llama_index_step() == li.NO_PROVIDER
    assert _warnings(caplog) == [NO_PROVIDER_WARNING]


@pytest.mark.parametrize(
    "provider",
    [
        "opentelemetry-instrumentation-genai-bedrock",
        "opentelemetry-instrumentation-genai-openai",
        "opentelemetry-instrumentation-genai-anthropic",
        "opentelemetry-instrumentation-google-genai",
    ],
)
def test_each_provider_instrumentation_satisfies_the_check(llama_index_active, installed, caplog, provider):
    installed.update({**CORE, **UPSTREAM, provider: "1.0"})

    assert li.llama_index_step() == li.INSTRUMENTED
    assert messages(caplog) == []


def test_upstream_is_not_imported_to_check_it(monkeypatch):
    monkeypatch.delitem(sys.modules, li.UPSTREAM_MODULE, raising=False)
    assert li.upstream_instrumented() is False
    assert li.UPSTREAM_MODULE not in sys.modules


def test_a_failure_never_escapes_the_hooks(monkeypatch, caplog):
    def broken():
        raise RuntimeError("broken")

    monkeypatch.setattr(li, "upstream_instrumented", broken)
    ran = []
    monkeypatch.setattr(
        _auto_instrumentation,
        "_POST_STEPS",
        [("llama_index", li.llama_index_step), ("test.next", lambda: ran.append(1))],
    )

    _auto_instrumentation.post_instrument()  # must not raise

    assert ran == [1]
    (warning,) = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert warning.getMessage().startswith("CW-PLUGIN: llama_index setup failed")


def test_the_real_upstream_instrumentor_is_read_from_its_singleton():
    upstream = pytest.importorskip(li.UPSTREAM_MODULE)
    instrumentor = upstream.LlamaIndexInstrumentor()
    assert instrumentor is upstream.LlamaIndexInstrumentor()  # a BaseInstrumentor singleton
    assert not li.upstream_instrumented()

    instrumentor.instrument()
    assert li.upstream_instrumented()
    instrumentor.uninstrument()
    assert not li.upstream_instrumented()
