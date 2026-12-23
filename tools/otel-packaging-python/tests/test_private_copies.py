# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Tests for private_copies.py: the private copies of the general libraries our SDK imports, the original distributions
in deps/, and the build failures that keep a dependency update from changing either silently.

The layout and failure tests build small fake payloads. The tests that start our SDK next to an application's own
libraries use the payload the image ships (the real distro and its dependencies), because what they check is which
copy each side really imports."""

import os
import subprocess
import sys

import pytest
from conftest import (
    AUTO_INSTRUMENTATION,
    BUILD_SCRIPT,
    operator_environment,
    operator_pythonpath,
    python_without_packages,
    run_python,
    write_distribution,
)

OPENTELEMETRY_API = ("opentelemetry_api-1.45.2", "opentelemetry-api", "1.45.2")
DISTRO = ("aws_opentelemetry_distro-0.23.0", "aws-opentelemetry-distro", "0.23.0")
URLLIB3 = ("urllib3-2.8.0", "urllib3", "2.8.0", {"urllib3/__init__.py": "SOURCE = 'payload'\n", "urllib3/util.py": ""})


def _payload_with(tmp_path, *distributions):
    """A payload with the OpenTelemetry API, the distro, and ``distributions`` ((stem, name, version, files) each)."""
    root = tmp_path / "payload"
    (root / AUTO_INSTRUMENTATION).mkdir(parents=True)
    write_distribution(root, *OPENTELEMETRY_API, {"opentelemetry/api.py": ""})
    write_distribution(root, *DISTRO)
    for distribution in distributions:
        write_distribution(root, *distribution)
    return root


def _build(root):
    return subprocess.run(["bash", str(BUILD_SCRIPT), str(root)], capture_output=True, text=True, check=False)


def test_gives_a_general_library_a_private_copy_and_keeps_the_original_in_deps(payload):
    assert (payload / "_adot_private" / "urllib3" / "__init__.py").read_text() == "SOURCE = 'payload'\n"
    # No .dist-info for the copy: importlib.metadata must see only the application's urllib3.
    assert [entry.name for entry in (payload / "_adot_private").iterdir() if entry.suffix == ".dist-info"] == []
    assert (payload / "deps" / "urllib3" / "__init__.py").read_text() == "SOURCE = 'payload'\n"
    assert (payload / "deps" / "urllib3-2.8.0.dist-info" / "RECORD").is_file()
    assert not (payload / "urllib3").exists()
    assert not (payload / "urllib3-2.8.0.dist-info").exists()
    for stem in ("opentelemetry_api-1.45.2", "opentelemetry_sdk-1.45.2", "aws_opentelemetry_distro-0.23.0"):
        assert (payload / f"{stem}.dist-info").is_dir(), stem


def test_rewrites_the_payloads_imports_to_the_private_copies(tmp_path):
    uses = (
        "import urllib3\n"
        "import urllib3.util as util\n"
        "from urllib3 import SOURCE\n"
        "from jaraco import text\n"
        # A module of the jaraco namespace that the payload does not provide stays the application's.
        "import jaraco.context\n"
        "import os, urllib3.util\n"
    )
    root = _payload_with(
        tmp_path,
        URLLIB3,
        ("jaraco_text-4.0.0", "jaraco-text", "4.0.0", {"jaraco/text/__init__.py": ""}),
        ("opentelemetry_sdk-1.45.2", "opentelemetry-sdk", "1.45.2", {"opentelemetry/sdk/uses.py": uses}),
    )
    result = _build(root)
    assert result.returncode == 0, result.stderr
    assert (root / "opentelemetry" / "sdk" / "uses.py").read_text() == (
        "from _adot_private import urllib3\n"
        "import _adot_private.urllib3.util as util\n"
        "from _adot_private.urllib3 import SOURCE\n"
        "from _adot_private.jaraco import text\n"
        "import jaraco.context\n"
        "import os; import _adot_private.urllib3.util; from _adot_private import urllib3\n"
    )


def test_keeps_the_cloudwatch_plugin_at_the_payload_root_with_the_opentelemetry_group(tmp_path):
    # The OpenTelemetry loader finds its entry points by its .dist-info, and it runs on the payload's SDK; its general
    # imports go to the private copies like the rest of the group's.
    plugin = {"plugins/opentelemetry/cloudwatch/__init__.py": "import urllib3\n"}
    root = _payload_with(tmp_path, URLLIB3, ("cloudwatch_plugin_otel-0.1.1", "cloudwatch-plugin-otel", "0.1.1", plugin))
    result = _build(root)
    assert result.returncode == 0, result.stderr
    assert (root / "cloudwatch_plugin_otel-0.1.1.dist-info" / "RECORD").is_file()
    assert (root / "plugins" / "opentelemetry" / "cloudwatch" / "__init__.py").read_text() == (
        "from _adot_private import urllib3\n"
    )
    assert not (root / "deps" / "plugins").exists()
    assert not (root / "_adot_private" / "plugins").exists()
    manifest = (root / ("cp3" + str(sys.version_info[1])) / "all-dependencies.txt").read_text().splitlines()
    assert "cloudwatch-plugin-otel==0.1.1" in manifest


def test_an_instrumentation_keeps_importing_the_library_it_instruments(tmp_path):
    # It must patch the application's urllib3; its other general imports go to the private copies.
    instrumentation = {
        "opentelemetry/instrumentation/urllib3/package.py": '_instruments = ("urllib3 >= 1.0.0, < 3.0.0",)\n',
        "opentelemetry/instrumentation/urllib3/__init__.py": "import urllib3\nimport wrapt\n",
    }
    root = _payload_with(
        tmp_path,
        URLLIB3,
        ("wrapt-2.5.2", "wrapt", "2.5.2", {"wrapt/__init__.py": ""}),
        ("opentelemetry_instrumentation_urllib3-0.66b2", "opentelemetry-instrumentation-urllib3", "0.66b2",
         instrumentation),
    )  # fmt: skip
    result = _build(root)
    assert result.returncode == 0, result.stderr
    instrumented = (root / "opentelemetry" / "instrumentation" / "urllib3" / "__init__.py").read_text()
    assert instrumented == "import urllib3\nfrom _adot_private import wrapt\n"


def test_a_library_shared_with_the_application_is_only_in_deps(tmp_path):
    root = _payload_with(tmp_path, ("psutil-7.2.2", "psutil", "7.2.2", {"psutil/__init__.py": ""}))
    result = _build(root)
    assert result.returncode == 0, result.stderr
    assert (root / "deps" / "psutil" / "__init__.py").is_file()
    assert not (root / "_adot_private").exists()


def test_drops_compiled_modules_that_have_a_pure_python_version_from_the_copies(tmp_path):
    compiled = "wrapt/_wrappers.cpython-311-x86_64-linux-gnu.so"
    root = _payload_with(
        tmp_path, ("wrapt-2.5.2", "wrapt", "2.5.2", {"wrapt/__init__.py": "", "wrapt/wrappers.py": "", compiled: ""})
    )
    result = _build(root)
    assert result.returncode == 0, result.stderr
    assert not (root / "_adot_private" / compiled).exists()
    assert (root / "_adot_private" / "wrapt" / "wrappers.py").is_file()
    assert (root / "deps" / compiled).is_file()


def test_refuses_a_compiled_module_it_cannot_copy(tmp_path):
    root = _payload_with(
        tmp_path,
        ("fastlib-1.0", "fastlib", "1.0", {"fastlib/__init__.py": "", "fastlib/_speedups.cpython-311-darwin.so": ""}),
    )
    result = _build(root)
    assert result.returncode != 0
    assert "_adot_private/fastlib/_speedups.cpython-311-darwin.so is a compiled module" in result.stderr


def test_refuses_a_hand_fix_that_no_longer_applies(tmp_path):
    # certifi finds its bundle by package name; a release that changed how would silently give our TLS connections
    # the application's bundle.
    root = _payload_with(
        tmp_path, ("certifi-2026.11.20", "certifi", "2026.11.20", {"certifi/__init__.py": "", "certifi/core.py": ""})
    )
    result = _build(root)
    assert result.returncode != 0
    assert "hand fix for _adot_private/certifi/core.py no longer applies" in result.stderr


def test_refuses_a_string_module_reference_to_a_general_library(tmp_path):
    loader = "import importlib\nurllib3 = importlib.import_module('urllib3')\n"
    root = _payload_with(
        tmp_path,
        URLLIB3,
        ("opentelemetry_sdk-1.45.2", "opentelemetry-sdk", "1.45.2", {"opentelemetry/sdk/loader.py": loader}),
    )
    result = _build(root)
    assert result.returncode != 0
    assert "still naming a general library" in result.stderr
    assert "opentelemetry/sdk/loader.py:2: urllib3" in result.stderr


def test_refuses_a_distribution_without_a_record(tmp_path):
    root = _payload_with(tmp_path, ("six-1.17.0", "six", "1.17.0", {"six.py": ""}))
    (root / "six-1.17.0.dist-info" / "RECORD").unlink()
    result = _build(root)
    assert result.returncode != 0
    assert "six-1.17.0.dist-info: no RECORD" in result.stderr
    assert not (root / "deps").exists()


def test_refuses_an_entry_both_groups_install(tmp_path):
    # A general library writing into the opentelemetry package could not be separated from it.
    root = _payload_with(tmp_path, ("intruder-1.0", "intruder", "1.0", {"opentelemetry/intruder.py": ""}))
    result = _build(root)
    assert result.returncode != 0
    assert "opentelemetry belong to both" in result.stderr


# The tests below start our SDK in an application that ships its own general libraries. With one copy per library in a
# process, either side had to run on the other's: before, the application got ours (urllib3 2.x broke applications that
# pin 1.26); with the original packages after the application's, our SDK got the application's (reported in review:
# its certifi in our TLS connections, and an old typing_extensions turned our SDK off).
APPLICATION_SCRIPT = """
import importlib, json, os, sys
from opentelemetry import trace

def application(name):
    try:
        module = importlib.import_module(name)
    except ImportError as error:
        return repr(error)
    return [getattr(module, "__version__", None), module.__file__]

deps = os.path.join(os.environ["TEST_PAYLOAD"], "deps") + os.sep
# Before the application imports anything: what our SDK loaded from deps/.
loaded_from_deps = sorted({name.split(".")[0] for name, module in list(sys.modules.items())
                           if (getattr(module, "__file__", None) or "").startswith(deps)})
sampler = sys.modules["amazon.opentelemetry.distro.sampler._aws_xray_sampling_client"]
import google.protobuf
from google.protobuf.internal import api_implementation
from amazon.opentelemetry.distro import _utils
with trace.get_tracer("application").start_as_current_span("checkout"):
    pass
print("STATE " + json.dumps({
    "application": {name: application(name) for name in sys.argv[1:]},
    "tracer_provider": type(trace.get_tracer_provider()).__name__,
    "our_requests": sampler.requests.__name__,
    "our_ca_bundle": sampler.requests.certs.where(),
    "our_urllib3": sys.modules["_adot_private.urllib3"].__version__,
    "our_protobuf": [google.protobuf.__version__, google.protobuf.__file__, api_implementation.Type()],
    "dynamic_instrumentation_available": _utils.IS_BYTECODE_INSTALLED,
    "loaded_from_deps": loaded_from_deps,
}))
"""


def _start_application(real_payload, receiver, tmp_path, requirements, modules):
    """Starts APPLICATION_SCRIPT with ``requirements`` installed as the application's own packages, in a Python with no
    packages of its own; returns its state and stderr."""
    pythonpath = operator_pythonpath(real_payload)
    if requirements:
        application = tmp_path / "application-site-packages"
        subprocess.run(
            [sys.executable, "-m", "pip", "install", "--quiet", "--target", str(application), *requirements],
            check=True, capture_output=True, text=True,
        )  # fmt: skip
        pythonpath += os.pathsep + str(application)
    environment = operator_environment(receiver)
    environment["TEST_PAYLOAD"] = str(real_payload)
    return run_python(
        pythonpath, environment, script=APPLICATION_SCRIPT, python=python_without_packages(tmp_path), args=modules
    )


def _assert_our_sdk_ran_on_its_own_copies(state, stderr, receiver, real_payload):
    assert "[aws-instrumentation]" not in stderr
    assert state["tracer_provider"] == "TracerProvider"
    assert state["our_requests"] == "_adot_private.requests"
    assert state["our_ca_bundle"] == str(real_payload / "_adot_private" / "certifi" / "cacert.pem")
    assert state["our_urllib3"].startswith("2.")
    # protobuf is shared with the application: compiled either way, whether it is the application's or ours.
    assert state["our_protobuf"][2] == "upb"
    # The distro installs bytecode only for Pythons before 3.12 (later ones use sys.monitoring); where the payload has
    # it, the distro must find the private copy, which importlib.metadata cannot see.
    assert state["dynamic_instrumentation_available"] is (real_payload / "_adot_private" / "bytecode").is_dir()
    # Application Signals exports over OTLP/protobuf, through our protobuf.
    assert "/v1/metrics" in receiver.requests


def test_application_keeps_its_own_certifi_and_our_tls_keeps_ours(real_payload, receiver, tmp_path):
    state, stderr = _start_application(
        real_payload, receiver, tmp_path, ["certifi==2024.2.2", "requests==2.32.3"], ["certifi", "requests"]
    )
    application = tmp_path / "application-site-packages"
    assert state["application"]["certifi"] == ["2024.02.02", str(application / "certifi" / "__init__.py")]
    assert state["application"]["requests"] == ["2.32.3", str(application / "requests" / "__init__.py")]
    _assert_our_sdk_ran_on_its_own_copies(state, stderr, receiver, real_payload)


def test_application_with_an_old_typing_extensions_is_instrumented(real_payload, receiver, tmp_path):
    state, stderr = _start_application(
        real_payload, receiver, tmp_path, ["typing_extensions==4.1.1"], ["typing_extensions"]
    )
    application = tmp_path / "application-site-packages"
    assert state["application"]["typing_extensions"][1] == str(application / "typing_extensions.py")
    _assert_our_sdk_ran_on_its_own_copies(state, stderr, receiver, real_payload)


# protobuf is shared with the application rather than copied: its compiled backend cannot be copied under another
# name, and our SDK exports correctly on every protobuf an application can run from 4.21 on (5 on Python 3.14).
def test_our_sdk_exports_on_the_applications_own_protobuf(real_payload, receiver, tmp_path):
    version = "5.29.5" if sys.version_info >= (3, 14) else "4.25.8"
    state, stderr = _start_application(real_payload, receiver, tmp_path, [f"protobuf=={version}"], ["google.protobuf"])
    application_protobuf = str(tmp_path / "application-site-packages" / "google" / "protobuf" / "__init__.py")
    assert state["application"]["google.protobuf"] == [version, application_protobuf]
    assert state["our_protobuf"][:2] == [version, application_protobuf]
    _assert_our_sdk_ran_on_its_own_copies(state, stderr, receiver, real_payload)


PROTOBUF_VERSION_SCRIPT = (
    "import json; from importlib.metadata import version; print('STATE ' + json.dumps(version('protobuf')))"
)


def _start_with_protobuf(real_payload, receiver, tmp_path, version):
    application = tmp_path / "application-site-packages"
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--quiet", "--target", str(application), f"protobuf=={version}"],
        check=True, capture_output=True, text=True,
    )  # fmt: skip
    return run_python(
        operator_pythonpath(real_payload) + os.pathsep + str(application),
        operator_environment(receiver),
        script=PROTOBUF_VERSION_SCRIPT,
        python=python_without_packages(tmp_path),
    )


# protobuf 3.x is unsupported upstream: 3.19 and older lack what OpenTelemetry's generated code imports (our SDK failed
# initialization on it), and 3.20 has no compiled backend on Python 3.11 and later (exports cost several times more).
def test_application_protobuf_older_than_our_sdk_supports_is_skipped_with_its_reason(real_payload, receiver, tmp_path):
    found, stderr = _start_with_protobuf(real_payload, receiver, tmp_path, "3.20.3")
    assert found == "3.20.3"
    # The minimum that applies on this Python: protobuf 5 from Python 3.14 on.
    minimum = ">=5" if sys.version_info >= (3, 14) else ">=4.21"
    assert (
        '[aws-instrumentation] SDK skipped: reason=dependency_conflict detail="dependency conflicts: protobuf '
        f'(requires {minimum}, found 3.20.3)"'
    ) in stderr


# protobuf 4.x does not run on Python 3.14, the application's own use of it included.
@pytest.mark.skipif(sys.version_info < (3, 14), reason="the protobuf 4.x limit applies from Python 3.14 on")
def test_application_protobuf_4_on_python_3_14_is_skipped_with_its_reason(real_payload, receiver, tmp_path):
    found, stderr = _start_with_protobuf(real_payload, receiver, tmp_path, "4.25.8")
    assert found == "4.25.8"
    assert 'reason=dependency_conflict detail="dependency conflicts: protobuf (requires >=5, found 4.25.8)"' in stderr


def test_our_sdk_imports_no_original_except_the_libraries_it_instruments(real_payload, receiver, tmp_path):
    # An import the rewrite missed would load the original from deps/. Only an instrumentation patching a library may
    # (it imports the application's copy, which here is the payload's original), with what that library imports; and
    # psutil and protobuf (the google namespace), which our SDK shares with the application.
    state, stderr = _start_application(real_payload, receiver, tmp_path, [], ["yaml"])
    instrumented = {"requests", "urllib3", "certifi", "idna", "charset_normalizer"}
    assert set(state["loaded_from_deps"]) <= instrumented | {"psutil", "google"}
    # An application that imports a library it never installed still gets ours, from deps/.
    assert state["application"]["yaml"][1] == str(real_payload / "deps" / "yaml" / "__init__.py")
    _assert_our_sdk_ran_on_its_own_copies(state, stderr, receiver, real_payload)


def test_the_copies_carry_no_compiled_module(real_payload):
    private = real_payload / "_adot_private"
    compiled = sorted(str(path.relative_to(private)) for path in private.rglob("*") if path.suffix in (".so", ".pyd"))
    assert compiled == []
    # psutil and protobuf have no copy: our SDK shares the originals with the application.
    for shared in ("psutil", os.path.join("google", "protobuf")):
        assert (real_payload / "deps" / shared).is_dir(), shared
        assert not (private / shared).exists(), shared
