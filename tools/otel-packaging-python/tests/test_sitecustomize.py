# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Tests for the OpenTelemetry Packaging bootstrap (vendor/sitecustomize.py) as build.sh installs it, with ADOT's
patches: the decisions it makes in a process started the way the operator starts it."""

import json
import re
import subprocess
import sys
import zipapp

import pytest
from conftest import (
    AUTO_INSTRUMENTATION,
    STATE_SCRIPT,
    failing_instrumentor_site,
    operator_pythonpath,
    python_image,
    read_records,
    run_in_container,
    run_python,
    write_distribution,
)


def _bundle_entries(state, payload):
    return [entry for entry in state["sys_path"] if entry == str(payload) or entry.startswith(str(payload) + "/")]


def _first_site_packages_index(state):
    return next(index for index, entry in enumerate(state["sys_path"]) if entry.endswith("site-packages"))


def test_initializes_on_a_supported_python(payload):
    pythonpath = operator_pythonpath(payload)
    state, stderr = run_python(pythonpath)
    assert state["initialized"]
    assert state["pythonpath"] == pythonpath
    assert "cannot auto-instrument" not in stderr


def test_skips_an_unsupported_python_before_initializing(payload):
    # Narrow the allowlist to exclude the running interpreter, which is what an unsupported Python sees.
    bootstrap = payload / "_otel_packaging_sitecustomize.py"
    text = bootstrap.read_text()
    text = re.sub(r"_SUPPORTED_PYTHON_MINORS = \([0-9, ]*\)", "_SUPPORTED_PYTHON_MINORS = (99,)", text)
    bootstrap.write_text(text)
    state, stderr = run_python(operator_pythonpath(payload))
    assert not state["initialized"]
    assert f"unsupported Python version: {sys.version_info[0]}.{sys.version_info[1]}" in stderr
    assert _bundle_entries(state, payload) == []
    assert state["pythonpath"] == ""
    assert state["prefix"] == ""


def test_initialization_failure_deactivates(payload, tmp_path):
    customer_entry = tmp_path / "customer"
    customer_entry.mkdir()
    state, stderr = run_python(operator_pythonpath(payload, customer_entry), {"FAKE_INITIALIZE": "raise"})
    assert "RuntimeError: fake initialization failure" in stderr
    assert _bundle_entries(state, payload) == []
    assert state["pythonpath"] == str(customer_entry)
    assert state["prefix"] == ""


# ADOT patch 0001: an application that ships OpenTelemetry packages of its own (Apache Airflow depends on
# opentelemetry-exporter-otlp) used to be treated as already instrumented and skipped.
def test_application_opentelemetry_packages_do_not_deactivate(payload, tmp_path):
    site_packages = tmp_path / "app-site-packages"
    write_distribution(site_packages, "opentelemetry_exporter_otlp-1.27.0", "opentelemetry-exporter-otlp", "1.27.0")
    write_distribution(site_packages, "opentelemetry_sdk-1.27.0", "opentelemetry-sdk", "1.27.0")
    state, stderr = run_python(operator_pythonpath(payload) + ":" + str(site_packages))
    assert state["initialized"]
    assert "cannot auto-instrument" not in stderr


def test_application_opentelemetry_packages_are_reported_in_debug_runs(payload, tmp_path):
    site_packages = tmp_path / "app-site-packages"
    write_distribution(site_packages, "opentelemetry_sdk-1.27.0", "opentelemetry-sdk", "1.27.0")
    state, stderr = run_python(
        operator_pythonpath(payload) + ":" + str(site_packages), {"OTEL_INJECTOR_LOG_LEVEL": "debug"}
    )
    assert state["initialized"]
    assert "opentelemetry-sdk 1.27.0" in stderr
    assert "Continuing with auto-instrumentation" in stderr


# ADOT patch 0002: the bundle used to be moved to the end of sys.path, behind the application's site-packages.
def test_bundle_stays_ahead_of_site_packages(payload):
    state, _ = run_python(operator_pythonpath(payload))
    bundle_index = state["sys_path"].index(str(payload))
    assert bundle_index < _first_site_packages_index(state)
    assert state["sys_path"][bundle_index + 1] == str(payload / f"cp3{sys.version_info[1]}")


# ADOT patch 0003: the upstream bundle used to set OTEL_*_EXPORTER to its own exporters, which the ADOT payload does
# not contain, so initialization failed whenever the operator left them unset.
def test_does_not_select_exporters(payload):
    state, _ = run_python(operator_pythonpath(payload))
    assert state["initialized"]
    assert state["exporters"] == {"TRACES": None, "METRICS": None, "LOGS": None}


def test_keeps_exporters_the_operator_set(payload):
    state, _ = run_python(operator_pythonpath(payload), {"OTEL_TRACES_EXPORTER": "otlp", "OTEL_LOGS_EXPORTER": "none"})
    assert state["exporters"] == {"TRACES": "otlp", "METRICS": None, "LOGS": "none"}


def test_opentelemetry_package_shadowed_by_an_earlier_entry_deactivates(payload, tmp_path):
    # The SDK pins the exact API version it was built with, so an older API ahead of the bundle cannot work.
    vendor = tmp_path / "vendor"
    write_distribution(vendor, "opentelemetry_api-1.27.0", "opentelemetry-api", "1.27.0")
    state, stderr = run_python(operator_pythonpath(payload, vendor))
    assert not state["initialized"]
    assert "dependency conflicts: opentelemetry-api (requires ==1.45.2, found 1.27.0)" in stderr
    assert _bundle_entries(state, payload) == []
    assert state["pythonpath"] == str(vendor)


def test_general_library_shadowed_by_an_earlier_entry_does_not_deactivate(payload, tmp_path):
    vendor = tmp_path / "vendor"
    write_distribution(vendor, "urllib3-1.26.20", "urllib3", "1.26.20")
    state, stderr = run_python(operator_pythonpath(payload, vendor))
    assert state["initialized"]
    assert "cannot auto-instrument" not in stderr


# ADOT patch 0004: the warning used to carry the whole command line, so any secret in the arguments went to stderr.
# With the hooks, skips print the [aws-instrumentation] line instead (test_adot_hooks.py); without them, this warning.
def test_skip_warning_names_the_program_but_not_its_arguments(payload):
    (payload / "_adot_hooks.py").unlink()
    bootstrap = payload / "_otel_packaging_sitecustomize.py"
    text = re.sub(r"_SUPPORTED_PYTHON_MINORS = \([0-9, ]*\)", "_SUPPORTED_PYTHON_MINORS = (99,)", bootstrap.read_text())
    bootstrap.write_text(text)
    _, stderr = run_python(operator_pythonpath(payload), args=["--db-password", "hunter2"])
    assert "unsupported Python version" in stderr
    assert "[-c]" in stderr
    assert "hunter2" not in stderr


# ADOT patch 0005: every path that leaves the process uninstrumented names its reason code, for the skip record the
# agent reads and for the one stderr line.
def _narrow_allowlist(payload, _tmp_path):
    bootstrap = payload / "_otel_packaging_sitecustomize.py"
    text = re.sub(r"_SUPPORTED_PYTHON_MINORS = \([0-9, ]*\)", "_SUPPORTED_PYTHON_MINORS = (99,)", bootstrap.read_text())
    bootstrap.write_text(text)
    return [], {}


def _unusable_config_file(payload, tmp_path):
    # The bootstrap validates the file with otel-config-check next to the bundle, which the Injector layout ships and
    # the ADOT image does not; a stand-in that rejects every file.
    validator = payload.parent / "otel-config-check"
    validator.write_text("#!/bin/sh\necho 'file_format is missing'\nexit 1\n")
    validator.chmod(0o755)
    return [], {"OTEL_CONFIG_FILE": str(tmp_path / "config.yaml")}


def _unsupported_protocol(_payload, _tmp_path):
    return [], {"OTEL_EXPORTER_OTLP_PROTOCOL": "http/json"}


def _missing_dependency_list(payload, _tmp_path):
    (payload / f"cp3{sys.version_info[1]}" / "all-dependencies.txt").unlink()
    return [], {}


def _shadowed_api(_payload, tmp_path):
    vendor = tmp_path / "vendor"
    write_distribution(vendor, "opentelemetry_api-1.27.0", "opentelemetry-api", "1.27.0")
    return [vendor], {}


def _failing_initialization(_payload, _tmp_path):
    return [], {"FAKE_INITIALIZE": "raise"}


def _broken_packaging_library(_payload, tmp_path):
    # Any error the checks do not handle themselves: here, the packaging library raising on import.
    broken = tmp_path / "broken" / "packaging"
    broken.mkdir(parents=True)
    (broken / "__init__.py").write_text("raise RuntimeError('broken packaging library')\n")
    return [broken.parent], {}


@pytest.mark.parametrize(
    "setup, code",
    [
        (_narrow_allowlist, "python_version_unsupported"),
        (_unusable_config_file, "config_file_invalid"),
        (_unsupported_protocol, "otlp_protocol_unsupported"),
        (_missing_dependency_list, "payload_incomplete"),
        (_shadowed_api, "dependency_conflict"),
        (_failing_initialization, "init_failed"),
        (_broken_packaging_library, "bootstrap_error"),
    ],
)
def test_every_skip_names_its_reason_code(payload, tmp_path, setup, code):
    customer_entries, extra_env = setup(payload, tmp_path)
    extra_env["OTEL_RESOURCE_ATTRIBUTES"] = "k8s.container.name=app"
    state, stderr = run_python(operator_pythonpath(payload, *customer_entries), extra_env)
    assert _bundle_entries(state, payload) == []
    assert stderr.splitlines()[-1].startswith(
        f"[aws-instrumentation] SDK skipped by startup check: reason={code} detail="
    )
    assert [record["reason"] for record in read_records(payload)["app"]] == [code]


def test_skip_without_the_hooks_still_warns_without_the_arguments(payload):
    # A payload without _adot_hooks.py changes no decision: upstream's warning, minus the command line.
    (payload / "_adot_hooks.py").unlink()
    state, stderr = run_python(operator_pythonpath(payload), {"FAKE_INITIALIZE": "raise"}, args=["--password=s3cr3t"])
    assert _bundle_entries(state, payload) == []
    assert "cannot auto-instrument Python process: error when importing/initializing" in stderr
    assert "s3cr3t" not in stderr


# ADOT patch 0006, the original general libraries after the application's: an application that pins its own
# urllib3 (requests 2.31 with urllib3 1.26.20) got the payload's urllib3 2.x instead, which broke it on every Python,
# and crashed it on Python 3.9.
def test_general_libraries_come_after_the_applications_packages(payload):
    state, _ = run_python(operator_pythonpath(payload))
    assert state["sys_path"][-1] == str(payload / "deps")
    assert state["sys_path"].index(str(payload)) < _first_site_packages_index(state)
    assert _first_site_packages_index(state) < len(state["sys_path"]) - 1


def _import_urllib3(payload, *application_entries):
    script = "import json, urllib3; print('STATE ' + json.dumps(urllib3.SOURCE))"
    pythonpath = operator_pythonpath(payload) + "".join(":" + str(entry) for entry in application_entries)
    return run_python(pythonpath, script=script)[0]


def test_application_keeps_its_own_general_library(payload, tmp_path):
    # Appended after the payload, which is where the application's site-packages are.
    application = tmp_path / "application-site-packages"
    write_distribution(
        application, "urllib3-1.26.20", "urllib3", "1.26.20", {"urllib3/__init__.py": "SOURCE = 'application'\n"}
    )
    assert _import_urllib3(payload, application) == "application"


def test_general_library_the_application_lacks_comes_from_the_payload(payload):
    assert _import_urllib3(payload) == "payload"


def test_application_pinning_urllib3_1_26_keeps_it_and_is_instrumented(real_payload, tmp_path):
    application = tmp_path / "application-site-packages"
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--quiet", "--target", str(application),
         "requests==2.31.0", "urllib3==1.26.20"],
        check=True, capture_output=True, text=True,
    )  # fmt: skip
    script = (
        "import json, requests, urllib3; print('STATE ' + json.dumps({"
        "'urllib3': [urllib3.__version__, urllib3.__file__], 'requests': requests.__version__, "
        "'instrumented': hasattr(requests.Session.send, '__wrapped__')}))"
    )
    state, stderr = run_python(
        operator_pythonpath(real_payload) + ":" + str(application),
        {"OTEL_TRACES_EXPORTER": "none", "OTEL_METRICS_EXPORTER": "none", "OTEL_LOGS_EXPORTER": "none"},
        script=script,
    )
    assert state["urllib3"] == ["1.26.20", str(application / "urllib3" / "__init__.py")]
    assert state["requests"] == "2.31.0"
    assert state["instrumented"]
    assert "[aws-instrumentation]" not in stderr


# Reported in review: Python puts the script's directory on sys.path only after sitecustomize ran, so pinning the
# opentelemetry namespace to the path it had then hid the opentelemetry packages an application ships in its own
# directory (opentelemetry-semantic-conventions-ai, installed with the application's code).
def test_application_directory_keeps_its_own_opentelemetry_packages(real_payload, tmp_path):
    application = tmp_path / "application"
    package = application / "opentelemetry" / "semconv_ai"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("SOURCE = 'application'\n")
    script = (
        "import json, opentelemetry.semconv_ai as semconv_ai, opentelemetry.trace as trace; "
        "print('STATE ' + json.dumps([semconv_ai.SOURCE, trace.__file__]))"
    )
    state, _ = run_python(
        operator_pythonpath(real_payload),
        {"OTEL_TRACES_EXPORTER": "none", "OTEL_METRICS_EXPORTER": "none", "OTEL_LOGS_EXPORTER": "none"},
        script=script,
        cwd=application,
    )
    assert state[0] == "application"
    # Our OpenTelemetry modules still come first.
    assert state[1].startswith(str(real_payload) + "/")


def test_application_moving_its_packages_forward_later_keeps_our_opentelemetry(real_payload, tmp_path):
    # ADOT patch 0006 pins the opentelemetry namespace: an application that puts its own site-packages first after
    # startup would otherwise get every opentelemetry module not imported yet from its own copies.
    application = tmp_path / "application-site-packages"
    marker = application / "opentelemetry" / "propagators" / "ot_trace" / "__init__.py"
    marker.parent.mkdir(parents=True)
    marker.write_text("SOURCE = 'application'\n")
    script = (
        f"import json, sys; sys.path.insert(0, {str(application)!r}); "
        "import opentelemetry.propagators.ot_trace as ot_trace; "
        "print('STATE ' + json.dumps(ot_trace.__file__))"
    )
    location, _ = run_python(
        operator_pythonpath(real_payload),
        {"OTEL_TRACES_EXPORTER": "none", "OTEL_METRICS_EXPORTER": "none", "OTEL_LOGS_EXPORTER": "none"},
        script=script,
    )
    assert location.startswith(str(real_payload) + "/")


NO_EXPORTERS = {"OTEL_TRACES_EXPORTER": "none", "OTEL_METRICS_EXPORTER": "none", "OTEL_LOGS_EXPORTER": "none"}


# Reported in review: the namespace path added only directories, so an application run as a zip archive (a zipapp)
# could not import the opentelemetry packages it ships inside it.
def test_zip_application_keeps_its_own_opentelemetry_packages(real_payload, tmp_path):
    source = tmp_path / "application"
    (source / "opentelemetry" / "semconv_ai").mkdir(parents=True)
    (source / "opentelemetry" / "semconv_ai" / "__init__.py").write_text("SOURCE = 'application'\n")
    (source / "__main__.py").write_text(
        "import json, opentelemetry.semconv_ai as semconv_ai, opentelemetry.trace as trace\n"
        "print('STATE ' + json.dumps([semconv_ai.SOURCE, trace.__file__]))\n"
    )
    archive = tmp_path / "application.pyz"
    zipapp.create_archive(source, archive)
    state, _ = run_python(operator_pythonpath(real_payload), NO_EXPORTERS, program=archive)
    assert state[0] == "application"
    # Our OpenTelemetry modules still come first.
    assert state[1].startswith(str(real_payload) + "/")


def _application_directory_with_protobuf(tmp_path, version):
    """A directory with a protobuf installed in it (pip install --target next to the script) and the script."""
    application = tmp_path / "application"
    write_distribution(application, f"protobuf-{version}", "protobuf", version)
    (application / "app.py").write_text(STATE_SCRIPT)
    return application


# Reported in review: Python puts the script's directory (or, for -c and -m, the working directory) on sys.path only
# after sitecustomize ran, so the check for the oldest protobuf our SDK runs on did not see a protobuf installed there.
# Our protobuf then served the application's generated code for protobuf 3.x, which fails on it.
@pytest.mark.parametrize("started_as", ["script", "-c"])
def test_old_protobuf_in_the_applications_directory_deactivates(real_payload, tmp_path, started_as):
    application = _application_directory_with_protobuf(tmp_path, "3.20.3")
    program = application / "app.py" if started_as == "script" else None
    state, stderr = run_python(operator_pythonpath(real_payload), NO_EXPORTERS, program=program, cwd=application)
    assert "reason=dependency_conflict" in stderr
    assert "protobuf" in stderr
    assert state["pythonpath"] is None or str(real_payload) not in state["pythonpath"]


# Controls for the test above: a protobuf our SDK runs on in the same place, and an old one in a directory Python does
# not put on sys.path (safe-path mode), leave the application instrumented.
def test_supported_protobuf_in_the_applications_directory_does_not_deactivate(real_payload, tmp_path):
    application = _application_directory_with_protobuf(tmp_path, "6.33.5")
    _, stderr = run_python(operator_pythonpath(real_payload), NO_EXPORTERS, program=application / "app.py")
    assert "[aws-instrumentation]" not in stderr


@pytest.mark.skipif(sys.version_info < (3, 11), reason="safe-path mode (PYTHONSAFEPATH) is Python 3.11+")
def test_old_protobuf_in_a_directory_python_does_not_add_does_not_deactivate(real_payload, tmp_path):
    application = _application_directory_with_protobuf(tmp_path, "3.20.3")
    _, stderr = run_python(operator_pythonpath(real_payload), dict(NO_EXPORTERS, PYTHONSAFEPATH="1"), cwd=application)
    assert "[aws-instrumentation]" not in stderr


# The tests below start the payload of the built operator image (the image_payload fixture), not the fake one: they
# show that the real SDK starts on a supported Python and that the real image skips an unsupported one, which nothing
# else checks before merge. The containers get the operator's PYTHONPATH and the OTEL_* variables it sets with
# Application Signals enabled (amazon-cloudwatch-agent-operator pkg/instrumentation/python.go and
# defaultinstrumentation.go); the endpoints are unreachable, since run_in_container gives them no network.
IMAGE_MOUNT = "/otel-auto-instrumentation-python"
CLOUDWATCH_AGENT = "cloudwatch-agent.amazon-cloudwatch"
OPERATOR_ENV = {
    "PYTHONPATH": f"{IMAGE_MOUNT}/{AUTO_INSTRUMENTATION.as_posix()}:{IMAGE_MOUNT}",
    "PYTHONDONTWRITEBYTECODE": "1",
    "OTEL_SERVICE_NAME": "built-image-test",
    "OTEL_PYTHON_DISTRO": "aws_distro",
    "OTEL_PYTHON_CONFIGURATOR": "aws_configurator",
    "OTEL_AWS_APPLICATION_SIGNALS_ENABLED": "true",
    "OTEL_AWS_APPLICATION_SIGNALS_EXPORTER_ENDPOINT": f"http://{CLOUDWATCH_AGENT}:4316/v1/metrics",
    "OTEL_TRACES_SAMPLER": "xray",
    "OTEL_TRACES_SAMPLER_ARG": f"endpoint=http://{CLOUDWATCH_AGENT}:2000",
    "OTEL_TRACES_EXPORTER": "otlp",
    "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
    "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/protobuf",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": f"http://{CLOUDWATCH_AGENT}:4316/v1/traces",
    "OTEL_METRICS_EXPORTER": "none",
    "OTEL_LOGS_EXPORTER": "none",
}

# The application: it imports urllib3, which both the payload and (in the skip test) its own site-packages provide.
IMAGE_STATE_SCRIPT = """
import json, os, sys
try:
    import urllib3
    urllib3_file = urllib3.__file__
except ImportError:
    urllib3_file = None
try:
    from opentelemetry import trace
    provider = type(trace.get_tracer_provider())
    provider = provider.__module__ + "." + provider.__name__
except ImportError:
    provider = None
print("STATE " + json.dumps({
    "sys_path": sys.path,
    "pythonpath": os.environ.get("PYTHONPATH"),
    "distro_loaded": "amazon.opentelemetry.distro" in sys.modules,
    "tracer_provider": provider,
    "urllib3": urllib3_file,
}))
"""


def _run_built_image(image_payload, image, copy_in=()):
    result = run_in_container(
        image,
        ["python", "-c", IMAGE_STATE_SCRIPT],
        env=OPERATOR_ENV,
        copy_in=[(image_payload, IMAGE_MOUNT), *copy_in],
    )
    assert result.returncode == 0, result.stderr
    states = [line[len("STATE ") :] for line in result.stdout.splitlines() if line.startswith("STATE ")]
    assert len(states) == 1, result.stdout + result.stderr
    return json.loads(states[0]), result.stderr


def test_built_image_starts_auto_instrumentation_on_a_supported_python(image_payload):
    state, stderr = _run_built_image(image_payload, python_image("3.11"))
    assert "cannot auto-instrument" not in stderr
    assert state["distro_loaded"]
    assert state["tracer_provider"] == "opentelemetry.sdk.trace.TracerProvider"
    assert state["urllib3"].startswith(IMAGE_MOUNT + "/")


# Reported in review: no built-image test ran the real SDK into a failed initialization, so a change to the teardown or
# to the order of the bootstrap's patches could break it without failing CI. The application ships an instrumentation
# that raises once the payload's own instrumentations have started.
def test_built_image_undoes_a_failed_initialization(image_payload, tmp_path):
    site_packages = "/usr/local/lib/python3.11/site-packages"
    application = failing_instrumentor_site(tmp_path)
    state, stderr = _run_built_image(image_payload, python_image("3.11"), copy_in=[(f"{application}/.", site_packages)])
    assert (
        "[aws-instrumentation] SDK skipped by startup check: reason=init_failed "
        'detail="error when importing/initializing Python OpenTelemetry auto-instrumentation: '
        'RuntimeError: instrumentor failed on purpose"'
    ) in stderr
    assert not state["distro_loaded"]
    assert state["tracer_provider"] is None
    assert [entry for entry in state["sys_path"] if entry.startswith(IMAGE_MOUNT)] == []
    assert IMAGE_MOUNT not in state["pythonpath"]


def test_built_image_skips_an_unsupported_python(image_payload, tmp_path):
    # The application ships its own urllib3. Before the bootstrap, the payload's urllib3 2.x came first and broke it.
    own_urllib3 = tmp_path / "urllib3"
    own_urllib3.mkdir()
    (own_urllib3 / "__init__.py").write_text("__version__ = '1.26.20'\n")
    site_packages = "/usr/local/lib/python3.9/site-packages"
    state, stderr = _run_built_image(
        image_payload, python_image("3.9"), copy_in=[(own_urllib3, f"{site_packages}/urllib3")]
    )
    assert (
        'SDK skipped by startup check: reason=python_version_unsupported detail="unsupported Python version: 3.9'
        in stderr
    )
    assert not state["distro_loaded"]
    assert state["tracer_provider"] is None
    assert state["urllib3"] == f"{site_packages}/urllib3/__init__.py"
    assert [entry for entry in state["sys_path"] if entry.startswith(IMAGE_MOUNT)] == []
    assert IMAGE_MOUNT not in state["pythonpath"]
