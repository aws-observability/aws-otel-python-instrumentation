# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Warn when a LlamaIndex app is missing an instrumentation it needs (a post step). Nothing is activated: the
loader starts the upstream instrumentor, whose dependency check (``llama-index-core``, ``-instrumentation`` and
``-workflows``) is met by a normal ``llama-index-core`` install.

The upstream instrumentor emits agent, tool and retrieval spans only. It ignores model calls so that a provider
instrumentation can emit them (``LlamaIndexSpanHandler.new_span``), so without one the traces have no model-call
spans and AgentCore Evaluations scores empty assistant turns.
"""

import sys
from typing import Optional

from plugins.opentelemetry.cloudwatch.genai import _settings
from plugins.opentelemetry.cloudwatch.genai._settings import warn_once

CORE_DIST = "llama-index-core"
UPSTREAM_DIST = "opentelemetry-instrumentation-genai-llama-index"
UPSTREAM_MODULE = "opentelemetry.instrumentation.genai.llama_index"
# Instrumentations that emit model-call spans with the message content on the span: util-genai inference spans.
# Not botocore, nor openai-v2 by default: they log content as events, so with them alone the traces still score
# empty turns.
PROVIDER_DISTS = (
    "opentelemetry-instrumentation-genai-bedrock",
    "opentelemetry-instrumentation-genai-openai",
    "opentelemetry-instrumentation-genai-anthropic",
    "opentelemetry-instrumentation-google-genai",
)

INSTRUMENTED = "instrumented"
NOT_INSTALLED = "not installed"
NO_PROVIDER = "no provider"


def upstream_instrumented() -> bool:
    """Read from the instrumentor singleton without importing the module, as ``langchain.upstream_instrumented``
    does."""
    cls = getattr(sys.modules.get(UPSTREAM_MODULE), "LlamaIndexInstrumentor", None)
    instance = getattr(cls, "_instance", None)
    return instance is not None and instance.is_instrumented_by_opentelemetry


def llama_index_step() -> Optional[str]:
    """The ``llama_index`` post step: the summary outcome, or None when it does not apply. Found from distribution
    metadata, so nothing is imported."""
    if upstream_instrumented():
        if any(_settings.distribution_version(name) is not None for name in PROVIDER_DISTS):
            return INSTRUMENTED
        warn_once(
            "llama_index provider",
            "LlamaIndex traces have no model-call spans with message content unless a provider instrumentation is "
            "installed, e.g. opentelemetry-instrumentation-genai-bedrock; without one, AgentCore Evaluations cannot "
            "score these traces",
        )
        return NO_PROVIDER
    if _settings.distribution_version(CORE_DIST) is not None and _settings.distribution_version(UPSTREAM_DIST) is None:
        warn_once(
            "llama_index upstream",
            "llama-index is installed but %s is not; install it to get LlamaIndex spans",
            UPSTREAM_DIST,
        )
        return NOT_INSTALLED
    return None
