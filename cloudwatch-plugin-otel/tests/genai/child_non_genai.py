# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Child process for test_genai_gating.py; not a test module.

Usage: ``python -I child_non_genai.py``. An app with no GenAI framework: LangChain and Strands are hidden (in an
env that has neither, that changes nothing), and no LlamaIndex or OpenAI Agents instrumentor is loaded. Runs the
real loader with this package's hooks and the ``requests`` instrumentor, and prints on stdout, as JSON, what the
hooks could have changed.
"""
import json
import logging
import os
import sys

from opentelemetry import _logs, propagate, trace
from opentelemetry.instrumentation.auto_instrumentation import _load
from opentelemetry.instrumentation.distro import DefaultDistro
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # `-I` leaves this directory off sys.path

from child_e2e import FRAMEWORKS, _restrict_entry_points, hide_frameworks  # noqa: E402  pylint: disable=C0413


class _Collect(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append({"name": record.name, "level": record.levelname, "msg": record.getMessage()})


def _state(provider, logger_provider):
    return {
        "processors": [type(p).__name__ for p in provider._active_span_processor._span_processors],
        "resource": dict(provider.resource.attributes),
        "logger_resource": dict(logger_provider.resource.attributes),
        "textmap": type(propagate.get_global_textmap()).__name__,
    }


def main():
    collector = _Collect()
    logging.getLogger().addHandler(collector)
    logging.getLogger().setLevel(logging.DEBUG)

    provider = TracerProvider(resource=Resource.create({"service.name": "orders"}))
    provider.add_span_processor(SimpleSpanProcessor(InMemorySpanExporter()))
    trace.set_tracer_provider(provider)
    logger_provider = LoggerProvider(resource=provider.resource)
    _logs.set_logger_provider(logger_provider)
    before = _state(provider, logger_provider)

    hide_frameworks(*FRAMEWORKS)
    # Only `requests` is loaded, so keep span metrics out too: the response peer pre step instruments it early
    # unless it is disabled.
    os.environ["OTEL_PYTHON_DISABLED_INSTRUMENTATIONS"] = "span_metrics"
    _restrict_entry_points(("requests",))
    _load._load_instrumentors(DefaultDistro())

    report = {
        "before": before,
        "after": _state(provider, logger_provider),
        "imported": sorted(name for name in ("strands", "llama_index", "agents", "litellm") if name in sys.modules),
        "records": [r for r in collector.records if r["name"].startswith("plugins.")],
    }
    print(json.dumps(report))


if __name__ == "__main__":
    main()
