# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""What the session, nested-client and resource post steps share: whether they apply (the registry of bridged
GenAI integrations, ``INTEGRATIONS``), and the SDK pipeline they change. Each step is idempotent rather than aware
of other distros: it changes nothing that is already in place."""

from typing import Optional

from plugins.opentelemetry.cloudwatch.genai import _settings, langchain, llama_index, openai_agents
from plugins.opentelemetry.cloudwatch.genai._settings import debug_once

from opentelemetry import trace

NOT_SDK = "skipped (not an SDK TracerProvider)"


STRANDS_DIST = "strands-agents"


def _strands_installed() -> bool:
    """Strands Agents traces itself through the global tracer provider and has no instrumentor to look at, and the
    post hook runs before the app imports ``strands``, so the installed distribution is the signal. A service that
    gets it only transitively is marked too; ``CW_PLUGIN_GENAI_ENABLED=false`` turns that off."""
    return _settings.distribution_version(STRANDS_DIST) is not None


# Whether each bridged integration is in use. An instrumentor-based one is in use while its instrumentor singleton
# is instrumenting, however it was started (the loader or the plugin).
INTEGRATIONS = (
    langchain.upstream_instrumented,
    llama_index.upstream_instrumented,
    openai_agents.upstream_instrumented,
    _strands_installed,
)


def genai_instrumentation_active() -> bool:
    """Whether a GenAI integration the plugin bridges is in use: the session.id, demotion and identity steps
    apply only then."""
    return any(in_use() for in_use in INTEGRATIONS)


def strands_step() -> Optional[str]:
    """The ``strands`` post step: reports the installed distribution in the summary; it changes nothing."""
    return "installed" if _strands_installed() else None


def sdk_tracer_provider():
    """The global tracer provider if it is an SDK one (it can take span processors), else None after one DEBUG
    line."""
    provider = trace.get_tracer_provider()
    if hasattr(provider, "add_span_processor"):
        return provider
    debug_once("not sdk", "%s is not an SDK TracerProvider; session.id, demotion and resource steps skipped", provider)
    return None


def has_span_processor(provider, cls) -> bool:
    """Whether ``provider`` already runs a ``cls`` instance, so a repeated post hook adds no second one. Only the
    plugin's own processor classes are looked for. Reads the SDK's private processor tuple
    (``TracerProvider._active_span_processor._span_processors``, SDK 1.42 and later); without it, False."""
    active = getattr(provider, "_active_span_processor", None)
    return any(isinstance(p, cls) for p in getattr(active, "_span_processors", ()))
