# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Validation, the own name, the patch registry, the metric wrappers, the pre step and the loader."""
import logging
import types

import pytest
import requests
from plugins.opentelemetry.cloudwatch import _auto_instrumentation, response_peer
from plugins.opentelemetry.cloudwatch.response_peer import _common, clients
from plugins.opentelemetry.cloudwatch.response_peer.clients import _metrics
from plugins.opentelemetry.cloudwatch.span_metrics.instrumentor import SpanMetricsInstrumentor
from rp_helpers import OWN_NAME, PEER, AllSpans, Otel, PeerServer

from opentelemetry import metrics
from opentelemetry.instrumentation.auto_instrumentation import _load
from opentelemetry.instrumentation.distro import DefaultDistro
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF
from opentelemetry.test.globals_test import reset_metrics_globals, reset_trace_globals
from opentelemetry.trace import set_tracer_provider
from opentelemetry.util._importlib_metadata import entry_points


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("svc", "svc"),
        (b"svc", "svc"),
        ("a.b_c-D9", "a.b_c-D9"),
        (" svc , other", "svc"),
        ("x" * 128, "x" * 128),
        ("x" * 129, None),
        ("", None),
        (None, None),
        ("unknown_service:python", None),
        ("svc b", None),
        ("svcé", None),
        ("svc\nx", None),
    ],
)
def test_sanitize(raw, expected):
    assert _common.sanitize(raw) == expected


@pytest.mark.parametrize(
    "headers,expected",
    [
        ({"x-otel-service-name": "svc"}, "svc"),
        ({"X-Otel-Service-Name": "svc"}, "svc"),  # a case-sensitive mapping with title-cased keys
        ([(b"X-OTEL-SERVICE-NAME", b"svc")], "svc"),
        ([("content-type", "text/plain")], None),
        (None, None),
        ({"x-otel-service-name": "bad value"}, None),
    ],
)
def test_header_value(headers, expected):
    assert _common.header_value(headers) == expected


def test_header_value_never_raises():
    class Broken:
        def get(self, key):
            raise RuntimeError("broken mapping")

    assert _common.header_value(Broken()) is None


@pytest.mark.parametrize("name,expected", [(OWN_NAME, OWN_NAME), ("unknown_service", None), (None, None)])
def test_own_service_name_from_the_sdk_resource(name, expected):
    otel = Otel(service_name=name)
    try:
        assert _common.own_service_name() == expected
    finally:
        otel.close()


def test_own_service_name_without_an_sdk_tracer_provider():
    reset_trace_globals()
    _common.reset_own_service_name()
    assert _common.own_service_name() is None


@pytest.mark.parametrize(
    "version,supported",
    [("0.63b0", True), ("0.66b3", True), ("0.40b0", True), ("0.67b0", True), ("0.39b0", False), ("0.68b0", False)]
    + [("1.0.0", False), ("0.66", False), ("garbage", False)],
)
def test_record_first_version_gate(version, supported):
    assert _metrics.record_first_supported(version) is supported


def test_patch_is_idempotent_and_restorable():
    class Base:
        def method(self):
            return "base"

    class Child(Base):
        pass

    module = types.SimpleNamespace(function=lambda: "original")

    def make(original):
        return lambda *args: "wrapped:" + original(*args)

    assert _common.patch(Child, "method", make) is True
    assert _common.patch(Child, "method", make) is False  # already ours
    assert _common.patch(module, "function", make) is True
    assert Child().method() == "wrapped:base" and module.function() == "wrapped:original"
    _common.restore_patches()
    assert "method" not in Child.__dict__ and Child().method() == "base"
    assert module.function() == "original"


# Metric wrappers --------------------------------------------------------------------------------------------------


@pytest.fixture
def meter_and_reader():
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    yield provider, reader
    provider.shutdown()


def _points(reader):
    data = reader.get_metrics_data()
    return {
        metric.name: [dict(point.attributes) for point in metric.data.data_points]
        for resource_metrics in data.resource_metrics
        for scope_metrics in resource_metrics.scope_metrics
        for metric in scope_metrics.metrics
    }


def test_only_http_client_instruments_are_wrapped(meter_and_reader):
    provider, _ = meter_and_reader
    meter = _metrics.PeerMeterProvider(_metrics.NAME_FIRST, delegate=provider).get_meter("test")
    assert isinstance(meter.create_histogram("http.client.request.duration"), _metrics._PeerInstrument)
    assert isinstance(meter.create_counter("http.client.requests"), _metrics._PeerInstrument)
    assert isinstance(meter.create_up_down_counter("http.client.active_requests"), _metrics._PeerInstrument)
    assert not isinstance(meter.create_histogram("http.server.request.duration"), _metrics._PeerInstrument)


def test_record_first_flushes_a_stale_record_without_a_name(meter_and_reader):
    """If the hook never came, the held-back record is not lost: the next record of the instrument flushes it."""
    provider, reader = meter_and_reader
    histogram = (
        _metrics.PeerMeterProvider(_metrics.RECORD_FIRST, delegate=provider)
        .get_meter("t")
        .create_histogram("http.client.duration")
    )

    def request(name):
        histogram.record(1, attributes={"n": name})

    request("first")  # no hook
    request("second")
    _metrics.flush_pending(types.SimpleNamespace(set_attribute=lambda *a: None), "svc")
    assert sorted(_points(reader)["http.client.duration"], key=str) == [{"n": "first"}, {"n": "second", PEER: "svc"}]


def test_name_first_without_span_check_consumes_the_name_once_per_instrument(meter_and_reader):
    provider, reader = meter_and_reader
    meter = _metrics.PeerMeterProvider(_metrics.NAME_FIRST, span_check=False, delegate=provider).get_meter("t")
    histogram = meter.create_histogram("http.client.duration")
    tracer = TracerProvider().get_tracer("t")
    with tracer.start_as_current_span("client") as span:
        _metrics.set_name(span, "svc")
    histogram.record(1, attributes={"n": "with"})
    histogram.record(1, attributes={"n": "next request"})  # no hook in between: never the previous name
    assert sorted(_points(reader)["http.client.duration"], key=str) == [
        {"n": "next request"},
        {PEER: "svc", "n": "with"},
    ]


# The pre step -----------------------------------------------------------------------------------------------------


def test_step_is_skipped_when_the_sdk_is_disabled(monkeypatch):
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    assert response_peer.response_peer_step() is None


def test_step_summary_and_idempotence():
    otel = Otel()
    try:
        assert otel.installed.startswith("server=propagator,")
        assert "clients=" in otel.installed
        # A second run installs nothing new (already wrapped, already instrumented).
        assert response_peer.install() == "server=none; clients=none"
    finally:
        otel.close()


def test_a_failing_side_is_isolated(monkeypatch, caplog):
    from plugins.opentelemetry.cloudwatch.response_peer import server  # pylint: disable=import-outside-toplevel

    def boom():
        raise RuntimeError("bug")

    monkeypatch.setattr(server, "install", boom)
    otel = Otel()
    try:
        assert otel.installed.startswith("server=failed; clients=")
        assert "requests" in otel.installed
        assert any("response peer server setup failed" in r.getMessage() for r in caplog.records)
    finally:
        otel.close()


def test_pre_instrument_runs_the_step_with_genai_disabled(monkeypatch):
    monkeypatch.setenv("CW_PLUGIN_GENAI_ENABLED", "false")
    reset_trace_globals()
    set_tracer_provider(TracerProvider())
    try:
        _auto_instrumentation.pre_instrument()
        assert "requests" in _auto_instrumentation._results["response peer"]
        assert RequestsInstrumentor().is_instrumented_by_opentelemetry
        assert "content capture" not in _auto_instrumentation._results
    finally:
        response_peer.uninstall()
        _auto_instrumentation._results.clear()
        reset_trace_globals()


# The real loader --------------------------------------------------------------------------------------------------


def _restrict_loader(monkeypatch, instrumentors):
    """``_load_instrumentors`` sees only our pre hook and the real ``instrumentors`` entry points, in that order."""
    real = _load.entry_points
    found = {ep.name: ep for ep in real(group="opentelemetry_instrumentor") if ep.name in instrumentors}
    groups = {
        "opentelemetry_pre_instrument": [
            ep for ep in real(group="opentelemetry_pre_instrument") if ep.value.startswith("cloudwatch_plugin")
        ],
        "opentelemetry_instrumentor": [found[name] for name in instrumentors],
    }
    assert len(groups["opentelemetry_pre_instrument"]) == 1
    monkeypatch.setattr(_load, "entry_points", lambda **params: groups.get(params.get("group"), []))
    monkeypatch.setenv("CW_PLUGIN_GENAI_ENABLED", "false")  # only the response peer pre step


@pytest.fixture
def loader_with_requests_only(monkeypatch):
    _restrict_loader(monkeypatch, ["requests"])


def test_real_loader_instruments_requests_once_with_the_hook_and_no_warning(loader_with_requests_only, caplog):
    caplog.set_level(logging.DEBUG)
    otel = Otel()
    response_peer.uninstall()  # start from what the loader does
    server = PeerServer("svc-a")
    try:
        _load._load_instrumentors(DefaultDistro())
        requests.get(server.url(), timeout=5)
        (span,) = otel.spans.client_spans()
        assert span.attributes.get(PEER) == "svc-a"
        assert not [r for r in caplog.records if "already instrumented" in r.getMessage()]
        # Outside the loader the upstream warning is untouched.
        RequestsInstrumentor().instrument()
        assert [r for r in caplog.records if "already instrumented" in r.getMessage()]
    finally:
        server.close()
        otel.close()
        _auto_instrumentation._results.clear()


@pytest.mark.parametrize("order", [["requests", "span_metrics"], ["span_metrics", "requests"]])
def test_real_loader_unsampled_client_spans_record_the_peer_whatever_the_entry_point_order(monkeypatch, order):
    """An SDK Tracer copies the sampler when it is created. The step instruments requests before the loader reaches
    the span metrics entry point, so it has to install span metrics (and its RECORD_ONLY sampler) first."""
    _restrict_loader(monkeypatch, order)
    reset_trace_globals()
    reset_metrics_globals()
    reader = InMemoryMetricReader()
    meter_provider = MeterProvider(metric_readers=[reader], resource=Resource.create({"service.name": "svc-caller"}))
    metrics.set_meter_provider(meter_provider)
    spans = AllSpans()
    tracer_provider = TracerProvider(sampler=ALWAYS_OFF, resource=Resource.create({"service.name": "svc-caller"}))
    tracer_provider.add_span_processor(spans)
    set_tracer_provider(tracer_provider)
    server = PeerServer("svc-a")
    try:
        _load._load_instrumentors(DefaultDistro())
        requests.get(server.url(), timeout=5)
        (span,) = spans.client_spans()
        assert span.attributes.get(PEER) == "svc-a" and not span.context.trace_flags.sampled
        calls = [
            dict(point.attributes)
            for resource_metrics in reader.get_metrics_data().resource_metrics
            for scope_metrics in resource_metrics.scope_metrics
            for metric in scope_metrics.metrics
            if metric.name == "traces.span.metrics.calls"
            for point in metric.data.data_points
        ]
        assert [c.get(PEER) for c in calls if c["span.kind"] == "CLIENT"] == ["svc-a"]
    finally:
        server.close()
        response_peer.uninstall()
        SpanMetricsInstrumentor().uninstrument()
        meter_provider.shutdown()
        reset_trace_globals()
        reset_metrics_globals()
        _auto_instrumentation._results.clear()


def test_entry_point_is_still_the_shim():
    (hook,) = [ep for ep in entry_points(group="opentelemetry_pre_instrument") if ep.name == "cloudwatch_plugin"]
    assert hook.value == "cloudwatch_plugin_otel_hooks:pre_instrument"
    assert clients.HTTP_LIBRARIES  # the client list is importable without optional libraries
