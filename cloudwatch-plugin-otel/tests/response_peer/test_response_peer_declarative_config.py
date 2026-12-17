# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The switches from declarative configuration (``OTEL_CONFIG_FILE``): YAML wins, the environment variable is the
fallback, then the default. Both readers (opentelemetry-configuration and the PyYAML fallback), the no-op
``cloudwatch`` instrumentor, and the real loader with and without a configuration file."""
import importlib.util
import logging
import os
import sys
import textwrap

import pytest
import requests
from flask import Flask
from plugins.opentelemetry.cloudwatch import _auto_instrumentation, _declarative_config, response_peer
from plugins.opentelemetry.cloudwatch._declarative_config import CloudWatchConfigInstrumentor
from rp_helpers import HEADER, PEER, AllSpans, PeerServer, restrict_loader, values, wsgi_get

from opentelemetry import propagate, trace
from opentelemetry.instrumentation.auto_instrumentation import _load
from opentelemetry.instrumentation.distro import DefaultDistro
from opentelemetry.test.globals_test import reset_metrics_globals, reset_trace_globals
from opentelemetry.util._importlib_metadata import entry_points

SEND = response_peer.CW_PLUGIN_RESPONSE_PEER_SEND
READ = response_peer.CW_PLUGIN_RESPONSE_PEER_READ
CONFIG_FILE = _declarative_config.OTEL_CONFIG_FILE

HAS_CONFIGURATION = importlib.util.find_spec("opentelemetry.configuration") is not None
HAS_PYYAML = importlib.util.find_spec("yaml") is not None
NO_CONFIGURATION = (
    "opentelemetry-configuration is not installed: it pins opentelemetry-sdk==1.46.2, newer than this env's pins "
    "(latest is capped < 1.46 for util-genai, oldest is 1.42)"
)

# Valid for the opentelemetry-configuration schema too (it requires file_format).
HEAD = 'file_format: "1.0"\n'


def _section(body: str) -> str:
    """``body`` (YAML lines) under instrumentation/development.python.cloudwatch.response_peer."""
    return (
        HEAD
        + "instrumentation/development:\n  python:\n    cloudwatch:\n      response_peer:\n"
        + textwrap.indent(textwrap.dedent(body), " " * 8)
    )


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(SEND, raising=False)
    monkeypatch.delenv(READ, raising=False)
    monkeypatch.delenv("OTEL_SDK_DISABLED", raising=False)
    response_peer.uninstall()
    yield
    response_peer.uninstall()


@pytest.fixture(
    params=[
        pytest.param("configuration", marks=pytest.mark.skipif(not HAS_CONFIGURATION, reason=NO_CONFIGURATION)),
        pytest.param("pyyaml", marks=pytest.mark.skipif(not HAS_PYYAML, reason="PyYAML is not installed")),
    ]
)
def reader(request, monkeypatch):
    """Which reader parses the file; ``pyyaml`` hides opentelemetry-configuration so the fallback runs."""
    if request.param == "pyyaml":
        monkeypatch.setitem(sys.modules, "opentelemetry.configuration", None)
    return request.param


@pytest.fixture
def config_file(tmp_path, monkeypatch):
    """Writes the YAML text to a file and points OTEL_CONFIG_FILE at it."""

    def write(text: str, name: str = "otel.yaml") -> str:
        path = tmp_path / name
        path.write_text(text, encoding="utf-8")
        monkeypatch.setenv(CONFIG_FILE, str(path))
        _declarative_config.reset_cache()
        return str(path)

    return write


def _warnings(caplog, text: str):
    return [r for r in caplog.records if r.levelno >= logging.WARNING and text in r.getMessage()]


# Precedence: YAML > environment variable > default ----------------------------------------------------------------


@pytest.mark.parametrize("yaml_value", ["true", "false", None])
@pytest.mark.parametrize("env_value", ["true", "false", None])
def test_yaml_wins_then_env_then_default(reader, config_file, monkeypatch, yaml_value, env_value):
    if yaml_value is None:
        config_file(_section("other: 1\n"))
    else:
        config_file(_section(f"send: {yaml_value}\nread: {yaml_value}\n"))
    if env_value is not None:
        monkeypatch.setenv(SEND, env_value)
        monkeypatch.setenv(READ, env_value)
    for switch, default in ((response_peer.send_enabled, False), (response_peer.read_enabled, True)):
        expected = default
        if env_value is not None:
            expected = env_value == "true"
        if yaml_value is not None:
            expected = yaml_value == "true"
        assert switch() is expected


def test_each_key_falls_back_on_its_own(reader, config_file, monkeypatch):
    config_file(_section("read: false\n"))
    monkeypatch.setenv(SEND, "true")
    monkeypatch.setenv(READ, "true")
    assert response_peer.send_enabled() is True  # no `send` key: the environment variable
    assert response_peer.read_enabled() is False  # the YAML key wins over READ=true


@pytest.mark.parametrize(
    "text",
    [
        HEAD,
        HEAD + "instrumentation/development:\n  python:\n    flask: {}\n",
        HEAD + "instrumentation/development:\n  python:\n    cloudwatch:\n      genai: {}\n",
        _section("send:\nread:\n"),  # null values count as absent
    ],
    ids=["no-instrumentation-section", "no-cloudwatch", "no-response_peer", "null-keys"],
)
def test_missing_section_or_key_uses_env_and_defaults(reader, config_file, monkeypatch, caplog, text):
    config_file(text)
    assert response_peer.send_enabled() is False and response_peer.read_enabled() is True
    monkeypatch.setenv(SEND, "true")
    monkeypatch.setenv(READ, "false")
    assert response_peer.send_enabled() is True and response_peer.read_enabled() is False
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_no_config_file(monkeypatch):
    monkeypatch.delenv(CONFIG_FILE, raising=False)
    assert _declarative_config.cloudwatch_section() == {}
    monkeypatch.setenv(SEND, "true")
    assert response_peer.send_enabled() is True


@pytest.mark.parametrize("value", ["TRUE", "' False '", '"true"'])
def test_string_values_are_accepted(reader, config_file, value):
    config_file(_section(f"send: {value}\nread: {value}\n"))
    expected = "true" in value.lower()
    assert response_peer.send_enabled() is expected
    assert response_peer.read_enabled() is expected


@pytest.mark.parametrize("value", ["1", "maybe", "[true]", "{a: 1}"])
def test_invalid_yaml_value_warns_and_falls_back_to_env(reader, config_file, monkeypatch, caplog, value):
    config_file(_section(f"send: {value}\nread: {value}\n"))
    assert response_peer.send_enabled() is False and response_peer.read_enabled() is True  # defaults
    monkeypatch.setenv(SEND, "true")
    monkeypatch.setenv(READ, "false")
    assert response_peer.send_enabled() is True and response_peer.read_enabled() is False  # the environment
    assert _warnings(caplog, "response_peer.send=") and _warnings(caplog, "response_peer.read=")


def test_invalid_yaml_value_and_invalid_env_use_the_default(reader, config_file, monkeypatch, caplog):
    config_file(_section("send: maybe\n"))
    monkeypatch.setenv(SEND, "yes")
    assert response_peer.send_enabled() is False
    assert _warnings(caplog, "response_peer.send=") and _warnings(caplog, f"invalid {SEND}=")


# ${VAR} substitution ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "value, env, expected",
    [
        ("${RP_TEST_SEND}", {"RP_TEST_SEND": "true"}, True),
        ("${RP_TEST_SEND}", {"RP_TEST_SEND": "False"}, False),
        ("${env:RP_TEST_SEND}", {"RP_TEST_SEND": "true"}, True),
        ("${RP_TEST_UNSET:-true}", {}, True),
        ("${RP_TEST_EMPTY:-true}", {"RP_TEST_EMPTY": ""}, True),  # the default also applies to an empty variable
        ('"${RP_TEST_SEND}"', {"RP_TEST_SEND": "true"}, True),  # quoted: stays the string "true", still accepted
    ],
)
def test_env_substitution(reader, config_file, monkeypatch, value, env, expected):
    for name, val in env.items():
        monkeypatch.setenv(name, val)
    monkeypatch.delenv("RP_TEST_UNSET", raising=False)
    config_file(_section(f"send: {value}\n"))
    assert response_peer.send_enabled() is expected


def test_substitution_of_an_unset_variable_is_null_so_env_applies(reader, config_file, monkeypatch):
    monkeypatch.delenv("RP_TEST_UNSET", raising=False)
    monkeypatch.setenv(SEND, "true")
    config_file(_section("send: ${RP_TEST_UNSET}\n"))
    assert response_peer.send_enabled() is True


def test_unquoted_standalone_reference_is_retyped_as_a_bool(reader, config_file, monkeypatch):
    monkeypatch.setenv("RP_TEST_SEND", "true")
    config_file(_section("send: ${RP_TEST_SEND}\nread: '${RP_TEST_SEND}'\n"))
    assert _declarative_config.cloudwatch_setting(("response_peer", "send")) is True
    assert _declarative_config.cloudwatch_setting(("response_peer", "read")) == "true"


def test_dollar_escape(reader, config_file, monkeypatch, caplog):
    monkeypatch.setenv("RP_TEST_SEND", "true")
    config_file(_section("send: $${RP_TEST_SEND}\n"))
    assert _declarative_config.cloudwatch_setting(("response_peer", "send")) == "${RP_TEST_SEND}"
    assert response_peer.send_enabled() is False  # not a bool: warns, default
    assert _warnings(caplog, "response_peer.send=")


@pytest.mark.parametrize(
    "text, expected",
    [
        ("${RP_TEST_A}", "a"),
        ("x-${RP_TEST_A}-${RP_TEST_A}", "x-a-a"),
        ("${env:RP_TEST_A}", "a"),
        ("${RP_TEST_UNSET}", ""),
        ("${RP_TEST_UNSET:-d}", "d"),
        ("${RP_TEST_A:-d}", "a"),
        ("$$", "$"),
        ("$${RP_TEST_A}", "${RP_TEST_A}"),
        ("$$$${RP_TEST_A}", "$${RP_TEST_A}"),
        ("$$${RP_TEST_A}", "$a"),
        ("${RP_TEST_UNSET:-$${x}}", "${RP_TEST_UNSET:-${x}}"),
        ("no refs", "no refs"),
    ],
)
def test_substitute(monkeypatch, text, expected):
    monkeypatch.setenv("RP_TEST_A", "a")
    monkeypatch.delenv("RP_TEST_UNSET", raising=False)
    assert _declarative_config.substitute(text) == expected


@pytest.mark.parametrize("text", ["${RP_TEST_A:?err}", "${1BAD}", "${sys:x}"])
def test_substitute_rejects_invalid_references(text):
    with pytest.raises(ValueError):
        _declarative_config.substitute(text)


@pytest.mark.skipif(not HAS_CONFIGURATION, reason=NO_CONFIGURATION)
def test_pyyaml_reader_matches_the_official_loader(config_file, monkeypatch):
    """Every file the tests here use, read by both readers."""
    monkeypatch.setenv("RP_TEST_SEND", "true")
    monkeypatch.delenv("RP_TEST_UNSET", raising=False)
    texts = [
        _section("send: ${RP_TEST_SEND}\nread: '${RP_TEST_SEND}'\n"),
        _section("send: ${RP_TEST_UNSET:-false}\nread: x-${RP_TEST_SEND}\n"),
        _section("send: $${RP_TEST_SEND}\nread: ${RP_TEST_UNSET}\n"),
        _section("send: true\nread: 1\nnested: {a: [1, '${RP_TEST_SEND}']}\n"),
        HEAD + "instrumentation/development:\n  python:\n    cloudwatch:\n      genai: {}\n",
    ]
    for text in texts:
        path = config_file(text)
        # pylint: disable-next=import-outside-toplevel
        from opentelemetry.configuration import load_config_file

        official = _declarative_config._read_with_configuration_package(load_config_file, path)
        assert _declarative_config._read_with_pyyaml(path) == official, text


# Unreadable files, readers, caching -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "case",
    ["missing", "directory", "bad-yaml", "not-a-mapping", "invalid-reference"],
)
def test_unreadable_or_invalid_file_warns_once_and_uses_env(reader, config_file, tmp_path, monkeypatch, caplog, case):
    if case == "missing":
        monkeypatch.setenv(CONFIG_FILE, str(tmp_path / "absent.yaml"))
    elif case == "directory":
        monkeypatch.setenv(CONFIG_FILE, str(tmp_path))
    elif case == "bad-yaml":
        config_file(HEAD + "instrumentation/development: [unclosed\n")
    elif case == "not-a-mapping":
        config_file(HEAD + "instrumentation/development:\n  python:\n    cloudwatch: [1, 2]\n")
    else:
        config_file(_section("send: ${RP_TEST_A:?required}\n"))
    _declarative_config.reset_cache()
    monkeypatch.setenv(SEND, "true")
    assert response_peer.send_enabled() is True
    assert response_peer.read_enabled() is True
    assert response_peer.send_enabled() is True
    assert len(_warnings(caplog, "CW-PLUGIN: cannot read instrumentation/development.python.cloudwatch")) == 1


@pytest.mark.skipif(os.name != "posix" or os.geteuid() == 0, reason="needs a non-root POSIX user")
def test_file_without_read_permission(reader, config_file, monkeypatch, caplog):
    path = config_file(_section("send: true\n"))
    os.chmod(path, 0)
    try:
        assert response_peer.send_enabled() is False
        assert len(_warnings(caplog, "CW-PLUGIN: cannot read")) == 1
    finally:
        os.chmod(path, 0o600)


def test_without_any_reader_the_file_is_ignored_with_one_warning(config_file, monkeypatch, caplog):
    monkeypatch.setitem(sys.modules, "opentelemetry.configuration", None)
    monkeypatch.setitem(sys.modules, "yaml", None)
    config_file(_section("send: true\nread: false\n"))
    monkeypatch.setenv(READ, "false")
    assert response_peer.send_enabled() is False and response_peer.read_enabled() is False
    assert response_peer.enabled() is False
    assert len(_warnings(caplog, "neither opentelemetry-configuration nor PyYAML is installed")) == 1


def test_the_file_is_read_once_per_process(reader, config_file, monkeypatch, caplog):
    path = config_file(_section("send: true\n"))
    calls = []
    real = _declarative_config._read
    monkeypatch.setattr(_declarative_config, "_read", lambda p: calls.append(p) or real(p))
    for _ in range(3):
        assert response_peer.send_enabled() is True
        assert response_peer.enabled() is True
    with open(path, "w", encoding="utf-8") as changed:
        changed.write(_section("send: false\n"))
    assert response_peer.send_enabled() is True  # still the first read
    assert calls == [path]
    _declarative_config.reset_cache()
    assert response_peer.send_enabled() is False


def test_cloudwatch_setting_generic_paths(reader, config_file):
    config_file(
        HEAD + "instrumentation/development:\n  python:\n    cloudwatch:\n"
        "      response_peer: {send: true}\n      span_metrics: {dimensions: [a, b]}\n      genai: 3\n"
    )
    setting = _declarative_config.cloudwatch_setting
    assert setting(("span_metrics", "dimensions")) == ["a", "b"]
    assert setting(("span_metrics", "missing"), "d") == "d"
    assert setting(("genai", "x"), "d") == "d"  # through a non-mapping
    assert setting(("absent", "x")) is None
    assert setting(()) == {"response_peer": {"send": True}, "span_metrics": {"dimensions": ["a", "b"]}, "genai": 3}


# The no-op `cloudwatch` instrumentor ------------------------------------------------------------------------------


def test_cloudwatch_entry_point_is_the_no_op():
    (entry_point,) = [ep for ep in entry_points(group="opentelemetry_instrumentor") if ep.name == "cloudwatch"]
    assert entry_point.value == "plugins.opentelemetry.cloudwatch._declarative_config:CloudWatchConfigInstrumentor"
    assert entry_point.load() is CloudWatchConfigInstrumentor


def test_no_op_instrumentor_is_silent_and_idempotent(caplog):
    caplog.set_level(logging.DEBUG)
    instrumentor = CloudWatchConfigInstrumentor()
    try:
        assert instrumentor.instrumentation_dependencies() == []
        instrumentor.instrument(response_peer={"send": True}, genai={"x": 1})  # the YAML options
        instrumentor.instrument(skip_dep_check=True)  # opentelemetry-instrument's loader, second
        assert instrumentor.is_instrumented_by_opentelemetry
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    finally:
        instrumentor.uninstrument()
    assert not instrumentor.is_instrumented_by_opentelemetry


def test_regular_loader_without_a_config_file_is_unaffected(monkeypatch, caplog):
    """The env-only path: the no-op is loaded like any instrumentor, requests is instrumented once, nothing logged."""
    caplog.set_level(logging.DEBUG)
    monkeypatch.delenv(CONFIG_FILE, raising=False)
    monkeypatch.setenv(SEND, "false")
    restrict_loader(monkeypatch, ["cloudwatch", "requests"])
    reset_trace_globals()
    trace.set_tracer_provider(_sdk_tracer_provider())
    spans = AllSpans()
    trace.get_tracer_provider().add_span_processor(spans)
    server = PeerServer("svc-a")
    try:
        _load._load_instrumentors(DefaultDistro())
        assert CloudWatchConfigInstrumentor().is_instrumented_by_opentelemetry
        assert "server=off; clients=" in _auto_instrumentation._results["response peer"]
        requests.get(server.url(), timeout=5)
        (span,) = spans.client_spans()
        assert span.attributes.get(PEER) == "svc-a"
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING], caplog.text
        assert not [r for r in caplog.records if "already instrumented" in r.getMessage()]
    finally:
        server.close()
        CloudWatchConfigInstrumentor().uninstrument()
        trace.get_tracer_provider().shutdown()
        reset_trace_globals()
        _auto_instrumentation._results.clear()


def _sdk_tracer_provider():
    # pylint: disable=import-outside-toplevel
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider

    return TracerProvider(resource=Resource.create({"service.name": "svc-caller"}))


# The real loader with the SDK built from YAML (opentelemetry-configuration) ---------------------------------------

_SDK_YAML = HEAD + textwrap.dedent(
    """\
    resource:
      attributes:
        - name: service.name
          value: ${RP_TEST_SERVICE_NAME:-svc-yaml}
    propagator:
      composite:
        - tracecontext:
        - baggage:
    tracer_provider:
      processors:
        - simple:
            exporter:
              console: {}
    instrumentation/development:
      python:
        cloudwatch:
          response_peer:
            send: ${RP_TEST_SEND}
            read: true
    """
)


def _hello_app():
    app = Flask("rp-yaml")

    @app.route("/hello")
    def hello():
        return "ok"

    return app


@pytest.fixture
def yaml_sdk(config_file, monkeypatch, caplog):
    """Builds the SDK from the YAML file with the SDK's own configurator, as a distro's configurator does, then
    runs the real loader with our pre hook, the no-op ``cloudwatch`` and ``requests``."""
    pytest.importorskip("opentelemetry.configuration", reason=NO_CONFIGURATION)
    # pylint: disable-next=import-outside-toplevel
    from opentelemetry.sdk._configuration import _OTelSDKConfigurator

    caplog.set_level(logging.DEBUG)
    config_file(_SDK_YAML)
    restrict_loader(monkeypatch, ["cloudwatch", "requests"])
    reset_trace_globals()
    reset_metrics_globals()
    textmap = propagate.get_global_textmap()  # the file sets the global propagator
    started = []

    def start():
        class Configurator(_OTelSDKConfigurator):  # a fresh singleton per test
            pass

        Configurator().configure()
        provider = trace.get_tracer_provider()
        assert type(provider).__module__.startswith("opentelemetry.sdk.trace")  # built from the file
        assert provider.resource.attributes["service.name"] == "svc-yaml"
        spans = AllSpans()
        provider.add_span_processor(spans)
        started.append(provider)
        _load._load_instrumentors(DefaultDistro())
        return spans

    yield start
    response_peer.uninstall()
    CloudWatchConfigInstrumentor().uninstrument()
    for provider in started:
        provider.shutdown()
    propagate.set_global_textmap(textmap)
    reset_trace_globals()
    reset_metrics_globals()
    _auto_instrumentation._results.clear()


def _assert_no_loader_noise(caplog):
    assert not [r for r in caplog.records if "not found" in r.getMessage()], caplog.text
    assert not [r for r in caplog.records if "already instrumented" in r.getMessage()], caplog.text
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING], caplog.text


def test_yaml_send_true_sends_the_header(yaml_sdk, monkeypatch, caplog):
    monkeypatch.setenv("RP_TEST_SEND", "true")
    spans = yaml_sdk()
    _, headers, _ = wsgi_get(_hello_app(), "/hello")
    assert values(headers, HEADER) == ["svc-yaml"]
    server = PeerServer("svc-a")
    try:
        requests.get(server.url(), timeout=5)
    finally:
        server.close()
    (span,) = spans.client_spans()
    assert span.attributes.get(PEER) == "svc-a"  # read: true
    assert CloudWatchConfigInstrumentor().is_instrumented_by_opentelemetry
    _assert_no_loader_noise(caplog)


def test_yaml_send_false_wins_over_env_true(yaml_sdk, monkeypatch, caplog):
    monkeypatch.setenv("RP_TEST_SEND", "false")
    monkeypatch.setenv(SEND, "true")
    yaml_sdk()
    _, headers, _ = wsgi_get(_hello_app(), "/hello")
    assert values(headers, HEADER) == []
    assert _auto_instrumentation._results["response peer"].startswith("server=off; clients=")
    _assert_no_loader_noise(caplog)


def test_without_the_no_op_the_configuration_loader_warns(yaml_sdk, monkeypatch, caplog):
    """The control: hide our ``cloudwatch`` entry point from opentelemetry-configuration and its warning appears."""
    # pylint: disable-next=import-outside-toplevel
    from opentelemetry.configuration import _common as configuration_common

    real = configuration_common.entry_points
    monkeypatch.setattr(
        configuration_common,
        "entry_points",
        lambda **params: [] if params.get("name") == "cloudwatch" else real(**params),
    )
    monkeypatch.setenv("RP_TEST_SEND", "true")
    yaml_sdk()
    assert _warnings(caplog, "Plugin 'cloudwatch' not found")
