# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""
Derive call-count and duration metrics from every span produced by the active
tracer pipeline, recording spans even when the root sampler would drop them.

``SpanMetricsInstrumentor`` registers a ``SpanMetricsConnector`` (a read-only
``SpanProcessor``) on the installed ``TracerProvider`` and wraps the provider's
root sampler with an ``AlwaysRecordSampler``, so ``DROP`` decisions become
``RECORD_ONLY`` -- the spans still reach the processor to be counted, without
changing what gets exported.

There are two options for enabling this. The first is to use the
``opentelemetry-instrument`` executable, which loads the instrumentor
automatically via its ``opentelemetry_instrumentor`` entry point. The second is to
enable it programmatically as shown below.

Usage
-----

.. code:: python

    from plugins.opentelemetry.cloudwatch import SpanMetricsInstrumentor

    # Attach to the active provider (optionally pass tracer_provider= / meter_provider=).
    SpanMetricsInstrumentor().instrument()

Or attach the pieces directly if you manage your own pipeline:

.. code:: python

    from plugins.opentelemetry.cloudwatch import (
        AlwaysRecordSampler,
        SpanMetricsConnector,
    )

    # Wrap the root sampler so dropped spans are still recorded.
    tracer_provider.sampler = AlwaysRecordSampler(tracer_provider.sampler)
    tracer_provider.add_span_processor(SpanMetricsConnector(meter_provider))

.. note::

    The connector binds its meter at construction time. Set the global
    ``MeterProvider`` (or pass ``meter_provider=`` to ``instrument()``) *before*
    instrumenting, otherwise the derived metrics are dropped to a NoOp meter.
    ``opentelemetry-instrument`` sets up the ``MeterProvider`` before it loads
    instrumentors, so this is handled for you there.

Host distributions
------------------

A distribution that bundles the span metrics processor and registers it itself
(for example the AWS Distro for OpenTelemetry with ``CLOUDWATCH_APM_MODE=dual`` or
``v2``) already records every span. When the tracer provider already has a
``SpanMetricsConnector`` that this instrumentor did not add, ``instrument()`` does
nothing, so span metrics are produced once. A root sampler that already records
every span (this package's ``AlwaysRecordSampler`` or ADOT's) is not wrapped again.

Uninstrument
------------

The SDK has no API to detach a span processor, so ``uninstrument()`` restores the
original sampler and calls ``shutdown()`` on the processor (it stops recording) as
a best effort; the processor stays attached to the provider.
"""

import logging
from typing import Collection, Optional

from plugins.opentelemetry.cloudwatch.sampler.always_record_sampler import AlwaysRecordSampler
from plugins.opentelemetry.cloudwatch.span_metrics.connector import SpanMetricsConnector

from opentelemetry import trace
from opentelemetry.instrumentation.instrumentor import BaseInstrumentor
from opentelemetry.sdk.trace.sampling import Sampler

_logger = logging.getLogger(__name__)

# Samplers from other packages with the same DROP -> RECORD_ONLY contract as AlwaysRecordSampler. Wrapping one again
# only adds a call per span. Matched by qualified class name, because this package must not depend on them.
_RECORD_FORCING_SAMPLERS = frozenset(
    {
        # AWS Distro for OpenTelemetry (ADOT) Python, with Application Signals enabled.
        "amazon.opentelemetry.distro.always_record_sampler.AlwaysRecordSampler",
    }
)
_CONNECTOR_CLASS_NAME = SpanMetricsConnector.__name__


def _is_record_forcing(sampler) -> bool:
    if isinstance(sampler, AlwaysRecordSampler):
        return True
    sampler_class = type(sampler)
    return f"{sampler_class.__module__}.{sampler_class.__qualname__}" in _RECORD_FORCING_SAMPLERS


class SpanMetricsInstrumentor(BaseInstrumentor):
    """An instrumentor that derives span metrics from the active tracer pipeline.

    See `BaseInstrumentor`
    """

    def __init__(self) -> None:
        super().__init__()
        self._processor: Optional[SpanMetricsConnector] = None
        self._tracer_provider = None
        self._original_sampler: Optional[Sampler] = None
        self._installed_sampler: Optional[AlwaysRecordSampler] = None

    def instrumentation_dependencies(self) -> Collection[str]:  # pylint: disable=no-self-use
        return ("opentelemetry-sdk >= 1.42.0",)

    def _instrument(self, **kwargs) -> None:
        tracer_provider = kwargs.get("tracer_provider") or trace.get_tracer_provider()

        if not hasattr(tracer_provider, "add_span_processor"):
            _logger.warning(
                "Active tracer provider %s has no add_span_processor; "
                "SpanMetricsConnector was not registered. Set an SDK TracerProvider "
                "before instrumenting.",
                type(tracer_provider).__name__,
            )
            return

        if tracer_provider is not self._tracer_provider:
            self._tracer_provider = tracer_provider
            self._original_sampler = None
            self._installed_sampler = None
            self._processor = None

        if self._has_foreign_connector(tracer_provider):
            _logger.info(
                "Span metrics: wired by the host distribution, which bundles this plugin; "
                "SpanMetricsInstrumentor does nothing so span metrics are produced once."
            )
            return

        self._set_always_record_sampler(tracer_provider)
        self._set_span_metrics_connector(tracer_provider, kwargs.get("meter_provider"))

    def _uninstrument(self, **kwargs) -> None:
        if self._installed_sampler is not None:
            if getattr(self._tracer_provider, "sampler", None) is self._installed_sampler:
                self._tracer_provider.sampler = self._original_sampler
            self._installed_sampler.enabled = False

        if self._processor is not None:
            self._processor.shutdown()

    def _set_always_record_sampler(self, tracer_provider) -> None:
        root_sampler = getattr(tracer_provider, "sampler", None)
        if root_sampler is None:
            return

        if self._installed_sampler is not None and root_sampler is self._original_sampler:
            self._installed_sampler.enabled = True
            tracer_provider.sampler = self._installed_sampler
            return

        if _is_record_forcing(root_sampler):
            return

        self._original_sampler = root_sampler
        self._installed_sampler = AlwaysRecordSampler(root_sampler)
        tracer_provider.sampler = self._installed_sampler

    def _has_foreign_connector(self, tracer_provider) -> bool:
        """Whether the provider already has a span metrics connector that this instrumentor did not add.

        Matched by class name so a host's bundled copy of the connector counts too. The SDK has no public API to
        list span processors, so this reads the multi span processor's ``_span_processors`` defensively."""
        active = getattr(tracer_provider, "_active_span_processor", None)
        processors = getattr(active, "_span_processors", None) or ()
        return any(
            type(processor).__name__ == _CONNECTOR_CLASS_NAME and processor is not self._processor
            for processor in processors
        )

    def _set_span_metrics_connector(self, tracer_provider, meter_provider) -> None:
        if self._processor is not None:
            self._processor.enabled = True
            return

        self._processor = SpanMetricsConnector(meter_provider=meter_provider)
        tracer_provider.add_span_processor(self._processor)
