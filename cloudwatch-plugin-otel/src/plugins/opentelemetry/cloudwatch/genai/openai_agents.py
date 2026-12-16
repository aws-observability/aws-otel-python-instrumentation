# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""OpenAI Agents SDK apps (two post steps): a warning when OpenAI-client model calls cannot be recorded, and the
plugin's own ``chat`` spans for model calls made through LiteLLM or any-llm.

The upstream instrumentation (``opentelemetry-instrumentation-genai-openai-agents``) emits workflow, agent and
tool spans, and leaves model calls to a provider instrumentation: its processor ignores the SDK's
``GenerationSpanData`` (``processor.py``, ``on_span_start``). For OpenAI-client models that is
``opentelemetry-instrumentation-genai-openai``. Models served through the SDK's ``LitellmModel`` or
``AnyLLMModel`` have none, so their traces have no model-call spans and AgentCore Evaluations scores empty turns
(open-telemetry/opentelemetry-python-genai#1161). For those, the plugin turns the SDK's generation spans into
util-genai ``chat`` spans (``_openai_agents_generation``); LiteLLM ones are left to OpenLLMetry's LiteLLM
instrumentation when it is installed (it records LiteLLM calls itself).
"""

import importlib
import sys
from collections.abc import Mapping
from typing import Any, Optional

from plugins.opentelemetry.cloudwatch.genai import _settings
from plugins.opentelemetry.cloudwatch.genai._settings import warn_once

UPSTREAM_DIST = "opentelemetry-instrumentation-genai-openai-agents"
UPSTREAM_MODULE = "opentelemetry.instrumentation.genai.openai_agents"
OPENAI_DIST = "opentelemetry-instrumentation-genai-openai"
OPENLLMETRY_LITELLM_MODULE = "opentelemetry.instrumentation.litellm"
_GENERATION_MODULE = "plugins.opentelemetry.cloudwatch.genai._openai_agents_generation"

INSTRUMENTED = "instrumented"
PLUGIN = "plugin"
PLUGIN_BUT_LITELLM = "plugin (LiteLLM: opentelemetry-instrumentation-litellm)"
OFF_UNREADABLE = "off (cannot check upstream)"

_processor: Optional[Any] = None  # the registered GenerationSpanProcessor


def _upstream_instance():
    """The instrumentor singleton, read without importing the module or calling the class, as
    ``langchain.upstream_instrumented`` does."""
    cls = getattr(sys.modules.get(UPSTREAM_MODULE), "OpenAIAgentsInstrumentor", None)
    return getattr(cls, "_instance", None)


def upstream_instrumented() -> bool:
    instance = _upstream_instance()
    return instance is not None and instance.is_instrumented_by_opentelemetry


def openllmetry_litellm_instrumenting() -> bool:
    """Whether OpenLLMetry's LiteLLM instrumentor (``opentelemetry-instrumentation-litellm``) is instrumenting, read
    from its singleton as ``upstream_instrumented`` does. Installed alone is not enough: disabled, failing to import,
    or pulled in by another package (``traceloop-sdk``), it records nothing."""
    cls = getattr(sys.modules.get(OPENLLMETRY_LITELLM_MODULE), "LiteLLMInstrumentor", None)
    instance = getattr(cls, "_instance", None)
    return instance is not None and instance.is_instrumented_by_opentelemetry


def upstream_invocations() -> Optional[Mapping]:
    """The upstream processor's in-flight invocations, keyed by SDK span, or None while the instrumentor is not
    instrumenting. Raises LookupError when it is instrumenting but they cannot be read.

    Private upstream state (1.3b0): ``_instrument`` keeps the processor in ``self._processor`` (on the singleton
    instance), and the processor keeps ``_invocations``, a ``WeakKeyDictionary`` it fills in ``on_span_start``."""
    instance = _upstream_instance()
    if instance is None or not instance.is_instrumented_by_opentelemetry:
        return None
    invocations = getattr(getattr(instance, "_processor", None), "_invocations", None)
    if not isinstance(invocations, Mapping):
        raise LookupError(f"{UPSTREAM_DIST} keeps no readable `_processor._invocations`")
    return invocations


def warn_unreadable() -> None:
    warn_once(
        "openai_agents upstream",
        "OpenAI Agents: cannot check whether %s handles model calls itself; LiteLLM/any-llm model calls will not be "
        "recorded by the plugin",
        UPSTREAM_DIST,
    )


def openai_agents_step() -> Optional[str]:
    """The ``openai_agents`` post step: the summary outcome, or None while the upstream instrumentor is not
    instrumenting. Found from distribution metadata, so nothing is imported."""
    if not upstream_instrumented():
        return None
    # Not openai-v2: by default it logs content as events, so with it alone the traces still score empty turns
    # (as for llama_index.PROVIDER_DISTS).
    if _settings.distribution_version(OPENAI_DIST) is None:
        warn_once(
            "openai_agents openai",
            "OpenAI Agents: if you use OpenAI-client models, install %s; without it those model calls have no spans "
            "and AgentCore Evaluations cannot score traces with them",
            OPENAI_DIST,
        )
    return INSTRUMENTED


# CW-PLUGIN-WORKAROUND(retire-when: open-telemetry/opentelemetry-python-genai#1161 is fixed, so the upstream
# processor emits chat spans for LiteLLM/any-llm generation spans; this step and its processor then go)
def model_calls_step() -> Optional[str]:
    """The ``litellm/any-llm model calls`` post step: who records those model calls, or None while the upstream
    instrumentor is not instrumenting. Registers the plugin's processor at most once per process; with OpenLLMetry's
    LiteLLM instrumentation instrumenting, the processor leaves LiteLLM calls to it (checked per call)."""
    global _processor  # pylint: disable=global-statement
    if not upstream_instrumented():
        return None
    recording = PLUGIN_BUT_LITELLM if openllmetry_litellm_instrumenting() else PLUGIN
    if _processor is not None:
        return OFF_UNREADABLE if _processor.off else recording
    try:
        upstream_invocations()
    except LookupError:
        # `uninstrument` clears `_processor` before the instrumented flag: unreadable only while still instrumenting.
        if not upstream_instrumented():
            return None
        warn_unreadable()
        return OFF_UNREADABLE
    # Imported only now: it imports `agents` and util-genai, which the upstream instrumentation has imported.
    _processor = importlib.import_module(_GENERATION_MODULE).register(upstream_invocations)
    return recording
