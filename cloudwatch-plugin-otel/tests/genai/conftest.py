# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import logging
import os
import sys

import pytest
from genai_helpers import (
    FAKE_INSTRUMENTORS,
    GENAI_ENV,
    FakeLangChainInstrumentor,
    FakeLlamaIndexInstrumentor,
    FakeOpenAIAgentsInstrumentor,
    fake_llama_index_module,
    fake_openai_agents_module,
    fake_upstream_module,
)
from plugins.opentelemetry.cloudwatch import _auto_instrumentation, response_peer
from plugins.opentelemetry.cloudwatch.genai import _pipeline, _settings, content_capture
from plugins.opentelemetry.cloudwatch.genai import langchain as lc
from plugins.opentelemetry.cloudwatch.genai import llama_index as li
from plugins.opentelemetry.cloudwatch.genai import openai_agents as oa

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.test.globals_test import reset_logging_globals, reset_trace_globals
from opentelemetry.trace import set_tracer_provider


def _real_langchain_instrumentor():
    try:
        # pylint: disable=import-outside-toplevel
        from opentelemetry.instrumentation.genai.langchain import LangChainInstrumentor
    except ImportError:
        return None
    return LangChainInstrumentor


def _uninstrument_all():
    classes = list(FAKE_INSTRUMENTORS)
    real = _real_langchain_instrumentor()
    if real is not None:
        classes.append(real)
    # Only a test that imported the real LlamaIndex or OpenAI Agents instrumentor can have started it (importing
    # them is slow).
    for module, name in (
        (li.UPSTREAM_MODULE, "LlamaIndexInstrumentor"),
        (oa.UPSTREAM_MODULE, "OpenAIAgentsInstrumentor"),
    ):
        real = getattr(sys.modules.get(module), name, None)
        if real is not None and real not in classes:
            classes.append(real)
    for cls in classes:
        instrumentor = cls()
        if instrumentor.is_instrumented_by_opentelemetry:
            instrumentor.uninstrument()


def reset_plugin_state():
    response_peer.uninstall()  # the real pre step installs it; keep it out of the other tests
    _auto_instrumentation._results.clear()
    _settings._warned.clear()
    _settings._debugged.clear()
    content_capture._unpatch()
    oa._processor = None


@pytest.fixture(autouse=True)
def clean_genai_state():
    saved_env = dict(os.environ)
    for name in GENAI_ENV:
        os.environ.pop(name, None)
    loggers = [logging.getLogger(_settings.PLUGIN_LOGGER_NAME), logging.getLogger(_settings.LOGGER_NAME)]
    saved_loggers = [(logger, logger.level, list(logger.handlers)) for logger in loggers]
    reset_trace_globals()  # each test sets the providers it needs; the post steps change the global ones
    reset_logging_globals()
    reset_plugin_state()
    FakeLangChainInstrumentor.calls = []
    FakeLangChainInstrumentor.fail = False
    _uninstrument_all()
    yield
    _uninstrument_all()
    reset_plugin_state()
    reset_trace_globals()
    reset_logging_globals()
    for logger, level, handlers in saved_loggers:
        logger.setLevel(level)
        logger.handlers[:] = handlers
    os.environ.clear()
    os.environ.update(saved_env)


# The distributions the gate and the LlamaIndex and OpenAI Agents steps look up.
FRAMEWORK_DISTS = (
    _pipeline.STRANDS_DIST,
    li.CORE_DIST,
    li.UPSTREAM_DIST,
    *li.PROVIDER_DISTS,
    oa.OPENAI_DIST,
)


@pytest.fixture(autouse=True)
def installed():
    """``{distribution: version}`` that ``_settings.distribution_version`` reports. FRAMEWORK_DISTS start as not
    installed, so in-process tests see no Strands, LlamaIndex or OpenAI provider instrumentation whatever this env
    installs; the others are looked up for real. (Not through ``monkeypatch``: requesting it here would change when
    every test's monkeypatch is undone, which a nested-client test relies on.)"""
    versions = {}
    real = _settings.distribution_version

    def distribution_version(name):
        if name in versions:
            return versions[name]
        return None if name in FRAMEWORK_DISTS else real(name)

    _settings.distribution_version = distribution_version
    yield versions
    _settings.distribution_version = real


@pytest.fixture
def span_exporter():
    """A fresh SDK TracerProvider, set globally, with an in-memory exporter."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    reset_trace_globals()
    set_tracer_provider(provider)
    yield exporter
    provider.shutdown()
    reset_trace_globals()


@pytest.fixture
def genai_active(monkeypatch):
    """A bridged GenAI instrumentation is active: the (fake) LangChain instrumentor is instrumenting."""
    monkeypatch.setitem(sys.modules, lc.UPSTREAM_MODULE, fake_upstream_module())
    FakeLangChainInstrumentor().instrument(skip_dep_check=True)


@pytest.fixture
def openai_agents_active(monkeypatch):
    """The (fake) upstream OpenAI Agents instrumentor is instrumenting."""
    monkeypatch.setitem(sys.modules, oa.UPSTREAM_MODULE, fake_openai_agents_module())
    FakeOpenAIAgentsInstrumentor().instrument()


@pytest.fixture
def llama_index_active(monkeypatch):
    """The (fake) upstream LlamaIndex instrumentor is instrumenting."""
    monkeypatch.setitem(sys.modules, li.UPSTREAM_MODULE, fake_llama_index_module())
    FakeLlamaIndexInstrumentor().instrument()
