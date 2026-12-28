# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Fixtures that build a small ADOT payload with build.sh and run Python processes against it the way the operator does.

The payload is fake where it does not matter (a stand-in ``initialize()``, controlled by FAKE_INITIALIZE) and real where
it does: the bootstrap and the shim are the files build.sh installs, and the dependency-conflict check reads real
``.dist-info`` metadata.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

TOOL_DIRECTORY = Path(__file__).resolve().parent.parent
REPOSITORY_ROOT = TOOL_DIRECTORY.parent.parent
BUILD_SCRIPT = TOOL_DIRECTORY / "build.sh"
AUTO_INSTRUMENTATION = Path("opentelemetry", "instrumentation", "auto_instrumentation")
# ECR Public no longer mirrors these; they come from Docker Hub.
_PYTHON_IMAGES_ONLY_ON_DOCKER_HUB = ("2.7", "3.5")


def python_image(version):
    """Docker's official slim python image for ``version`` ("3.9", say). From its ECR Public mirror where it has one:
    Docker Hub limits anonymous pulls per address, and CI runners can share one (CodeBuild's do)."""
    if version in _PYTHON_IMAGES_ONLY_ON_DOCKER_HUB:
        return f"python:{version}-slim"
    return f"public.ecr.aws/docker/library/python:{version}-slim"


# Stands in for upstream's initialize(): records the call, and fails when FAKE_INITIALIZE=raise, the way upstream fails
# (logged and swallowed by default, raised with swallow_exceptions=False).
FAKE_INITIALIZE = """
import os


def initialize(*, swallow_exceptions=True):
    os.environ["FAKE_INITIALIZE_CALLED"] = "1"
    if os.environ.get("FAKE_INITIALIZE") == "raise":
        if swallow_exceptions:
            return
        raise RuntimeError("fake initialization failure")
"""

# Printed by every process the tests start, after sitecustomize has run.
STATE_SCRIPT = """
import json, os, sys
print("STATE " + json.dumps({
    "sys_path": sys.path,
    "pythonpath": os.environ.get("PYTHONPATH"),
    "prefix": os.environ.get("PYTHON_AUTO_INSTRUMENTATION_AGENT_PATH_PREFIX"),
    "initialized": os.environ.get("FAKE_INITIALIZE_CALLED") == "1",
    "exporters": {s: os.environ.get("OTEL_%s_EXPORTER" % s) for s in ("TRACES", "METRICS", "LOGS")},
}))
"""

PAYLOAD_DISTRIBUTIONS = {
    "opentelemetry_api-1.45.2": ("opentelemetry-api", "1.45.2", None),
    "opentelemetry_sdk-1.45.2": ("opentelemetry-sdk", "1.45.2", None),
    "aws_opentelemetry_distro-0.23.0": ("aws-opentelemetry-distro", "0.23.0", None),
    # A general library, which build.sh gives a private copy and moves to deps/.
    "urllib3-2.8.0": ("urllib3", "2.8.0", {"urllib3/__init__.py": "SOURCE = 'payload'\n"}),
}


def write_distribution(directory, dist_info_stem, name, version, files=None):
    """Write an installed distribution's metadata; ``files`` maps paths it installs to their contents."""
    dist_info = Path(directory, dist_info_stem + ".dist-info")
    dist_info.mkdir(parents=True, exist_ok=True)
    (dist_info / "METADATA").write_text(f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n\n")
    for relative, content in (files or {}).items():
        Path(directory, relative).parent.mkdir(parents=True, exist_ok=True)
        Path(directory, relative).write_text(content, encoding="utf-8")
    recorded = [*(files or {}), f"{dist_info.name}/METADATA", f"{dist_info.name}/RECORD"]
    (dist_info / "RECORD").write_text("".join(f"{path},,\n" for path in recorded))


def build_payload(root, tool_directory=TOOL_DIRECTORY):
    """Create a fake installed payload in ``root``, run build.sh on it, and return the completed process."""
    auto_instrumentation = root / AUTO_INSTRUMENTATION
    auto_instrumentation.mkdir(parents=True)
    # Regular packages, so that the payload's opentelemetry package is used rather than merged with the test
    # environment's.
    (root / "opentelemetry" / "__init__.py").write_text("")
    (root / "opentelemetry" / "instrumentation" / "__init__.py").write_text("")
    (auto_instrumentation / "__init__.py").write_text(FAKE_INITIALIZE)
    (auto_instrumentation / "sitecustomize.py").write_text(
        "raise AssertionError('upstream sitecustomize must be replaced')\n"
    )
    for stem, (name, version, files) in PAYLOAD_DISTRIBUTIONS.items():
        write_distribution(root, stem, name, version, files)
    return subprocess.run(
        ["bash", str(tool_directory / "build.sh"), str(root)], capture_output=True, text=True, check=False
    )


def supported_minors():
    text = (TOOL_DIRECTORY / "UPSTREAM").read_text()
    return re.search(r'^SUPPORTED_PYTHON_MINORS="([0-9 ]+)"$', text, re.MULTILINE).group(1).split()


@pytest.fixture(name="payload")
def fixture_payload(tmp_path):
    if sys.version_info[0] != 3 or str(sys.version_info[1]) not in supported_minors():
        supported = ", 3.".join(supported_minors())
        pytest.fail(
            f"run these tests on a Python the payload supports (3.{supported}); "
            f"the bootstrap skips {sys.version_info[0]}.{sys.version_info[1]} by design"
        )
    root = tmp_path / "otel-auto-instrumentation-python"
    result = build_payload(root)
    assert result.returncode == 0, result.stderr
    return root


# The payload fixture above stands in for initialize(), so it cannot show that the real SDK starts. This one is the
# payload of a built operator image (ADOT_IMAGE, for example pr-build/3.11 in the PR build), copied out of the image's
# /autoinstrumentation the way the operator's init container copies it.
@pytest.fixture(name="image_payload", scope="session")
def fixture_image_payload(tmp_path_factory):
    image = os.environ.get("ADOT_IMAGE")
    if not image:
        pytest.skip("starts the payload of a built operator image; set ADOT_IMAGE")
    root = tmp_path_factory.mktemp("image") / "otel-auto-instrumentation-python"
    # The image is FROM scratch with no command, so docker create needs one; it never runs.
    create = ["docker", "create", image, "/bin/cp"]
    container = subprocess.run(create, capture_output=True, text=True, check=True).stdout.strip()
    try:
        copy = ["docker", "cp", f"{container}:/autoinstrumentation", str(root)]
        subprocess.run(copy, capture_output=True, text=True, check=True)
    finally:
        subprocess.run(["docker", "rm", "--force", container], capture_output=True, check=False)
    return root


CONTAINER = "OTEL_RESOURCE_ATTRIBUTES"

# What the operator sets for Python with Application Signals (pkg/instrumentation/defaultinstrumentation.go in the
# CloudWatch agent operator), pointed at the test receiver.
OPERATOR_ENV = {
    "OTEL_AWS_APPLICATION_SIGNALS_ENABLED": "true",
    "OTEL_AWS_APPLICATION_SIGNALS_EXPORTER_ENDPOINT": "http://127.0.0.1:{port}/v1/metrics",
    "OTEL_TRACES_SAMPLER": "xray",
    "OTEL_TRACES_SAMPLER_ARG": "endpoint=http://127.0.0.1:{port}",
    "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://127.0.0.1:{port}/v1/traces",
    "OTEL_METRICS_EXPORTER": "none",
    "OTEL_LOGS_EXPORTER": "none",
    "OTEL_PYTHON_DISTRO": "aws_distro",
    "OTEL_PYTHON_CONFIGURATOR": "aws_configurator",
    "OTEL_PROPAGATORS": "tracecontext,baggage,xray",
}


def operator_environment(receiver):
    """The operator's variables (OPERATOR_ENV), pointed at the receiver fixture, for a container named app."""
    port = receiver.server_address[1]
    environment = {name: value.format(port=port) for name, value in OPERATOR_ENV.items()}
    environment["AWS_OPERATOR_DEFAULT_ENV"] = ",".join(OPERATOR_ENV)
    environment["AWS_OPERATOR_RESOURCE_ATTRIBUTE_KEYS"] = "k8s.pod.name"
    environment[CONTAINER] = "k8s.container.name=app,k8s.pod.name=pod-1"
    environment["OTEL_SERVICE_NAME"] = "checkout"
    environment["TEST_PORT"] = str(port)
    return environment


def python_without_packages(tmp_path):
    """A Python with no packages of its own, like an application image: the test environment has packaging (pytest
    depends on it), which would otherwise stand in for the application's copy or hide the payload's."""
    venv = tmp_path / "bare-venv"
    subprocess.run([sys.executable, "-m", "venv", "--without-pip", str(venv)], check=True, capture_output=True)
    return str(venv / "bin" / "python")


# An instrumentor that fails after the payload's own instrumentors have patched their libraries: initialization has
# already started everything when it raises.
FAILING_INSTRUMENTOR = """
import logging
import threading
import time

from opentelemetry.instrumentation.instrumentor import BaseInstrumentor


class AddedDuringInitialization(logging.Handler):
    def emit(self, record):
        pass


class FailingInstrumentor(BaseInstrumentor):
    def instrumentation_dependencies(self):
        return []

    def _instrument(self, **kwargs):
        # A thread that imports more of the SDK while it finishes, the way a final flush can: the teardown waits for
        # it, and must remove what it imported meanwhile.
        def import_late():
            time.sleep(0.5)
            import opentelemetry.instrumentation.zz_failing.late  # noqa: F401  (the application's, not ours)

        threading.Thread(target=import_late).start()
        # Changes to logging that no uninstrument() undoes, the way a configurator makes them.
        logging.getLogger().addHandler(AddedDuringInitialization())
        logging.getLogger().setLevel(logging.DEBUG)
        logging.setLogRecordFactory(lambda *args, **kwargs: logging.LogRecord(*args, **kwargs))
        raise RuntimeError("instrumentor failed on purpose")

    def _uninstrument(self, **kwargs):
        pass
"""


def failing_instrumentor_site(tmp_path):
    """Site-packages with an instrumentation package the application installed itself (FAILING_INSTRUMENTOR):
    opentelemetry.* modules that are not the payload's, which the teardown must remove too."""
    site = tmp_path / "application-site-packages"
    dist_info = site / "opentelemetry_instrumentation_zz_failing-1.0.dist-info"
    dist_info.mkdir(parents=True)
    (dist_info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: opentelemetry-instrumentation-zz-failing\nVersion: 1.0\n\n"
    )
    (dist_info / "entry_points.txt").write_text(
        "[opentelemetry_instrumentor]\nzz_failing = opentelemetry.instrumentation.zz_failing:FailingInstrumentor\n"
    )
    package = site / "opentelemetry" / "instrumentation" / "zz_failing"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text(FAILING_INSTRUMENTOR)
    (package / "late.py").write_text("")
    return site


def operator_pythonpath(payload, *customer_entries):
    """PYTHONPATH as the operator sets it: the auto_instrumentation directory, the customer's entries, the payload."""
    return os.pathsep.join([str(payload / AUTO_INSTRUMENTATION), *map(str, customer_entries), str(payload)])


def subprocess_environment(**variables):
    """The few variables the operator starts an application with, plus ``variables``. Keeps LD_LIBRARY_PATH when it is
    set: a Python built as a shared library (setup-python's, on runners where it is not installed at the path it was
    built for) exits 127 without it, before running anything."""
    env = {"PATH": os.environ.get("PATH", "")}
    if "LD_LIBRARY_PATH" in os.environ:
        env["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH"]
    env.update(variables)
    return env


def run_python(
    pythonpath,
    extra_env=None,
    script=STATE_SCRIPT,
    python=sys.executable,
    args=(),
    cwd=None,
    timeout=None,
    program=None,
):  # pylint: disable=too-many-arguments
    """Start a Python process the way the operator would and return (state, stderr). ``timeout`` turns a process that
    hangs into a failed test instead of a stuck test run. ``program`` (a script, or a zip archive run as one) runs
    instead of ``script``, the way ``python <program>`` does."""
    env = subprocess_environment(PYTHONPATH=pythonpath, PYTHONDONTWRITEBYTECODE="1", **(extra_env or {}))
    command = [python, str(program)] if program else [python, "-c", script]
    result = subprocess.run(
        [*command, *args], capture_output=True, text=True, env=env, cwd=cwd, check=False, timeout=timeout
    )
    assert result.returncode == 0, result.stderr
    states = [line[len("STATE ") :] for line in result.stdout.splitlines() if line.startswith("STATE ")]
    assert len(states) == 1, result.stdout
    return json.loads(states[0]), result.stderr


def _docker(*args):
    """Run a docker command that must succeed, failing with docker's own error (a pull that failed, say) if not."""
    result = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    assert result.returncode == 0, f"docker {args[0]} failed: {result.stderr}"
    return result.stdout.strip()


def run_in_container(image, command, env=None, copy_in=(), copy_out=()):
    """Run ``command`` in a fresh ``image`` container and return the completed process.

    Files go in and out with ``docker cp`` rather than bind mounts: on CI runners whose Docker daemon does not share the
    job's filesystem (such as CodeBuild), a bind mount of a test's temporary directory comes up empty. ``copy_in`` and
    ``copy_out`` are (source, destination) pairs; ``copy_out`` runs after the command exits."""
    create = ["create", "--network", "none"]
    for name, value in (env or {}).items():
        create += ["-e", f"{name}={value}"]
    container = _docker(*create, image, *command)
    try:
        for source, destination in copy_in:
            _docker("cp", str(source), f"{container}:{destination}")
        result = subprocess.run(["docker", "start", "--attach", container], capture_output=True, text=True, check=False)
        for source, destination in copy_out:
            subprocess.run(
                ["docker", "cp", f"{container}:{source}", str(destination)], capture_output=True, check=False
            )
        return result
    finally:
        subprocess.run(["docker", "rm", "--force", container], capture_output=True, check=False)


def read_records(payload):
    """The skip record lines, per container name: {name: [{field: value}]}."""
    results = payload / ".results"
    if not results.is_dir():
        return {}
    return {path.name: [parse_record(line) for line in path.read_text().splitlines()] for path in results.iterdir()}


def parse_record(line):
    fields = {}
    for match in re.finditer(r'([a-z_]+)=("(?:[^"\\]|\\.)*"|\S*)', line):
        value = match.group(2)
        if value.startswith('"'):
            value = re.sub(r"\\(.)", r"\1", value[1:-1])
        fields[match.group(1)] = value
    return fields


@pytest.fixture(name="real_payload", scope="session")
def fixture_real_payload(tmp_path_factory):
    """The payload the image ships, built the way the Dockerfile builds it: the ADOT distro from this repository and
    its dependencies, installed with pip --target, then build.sh. Built once per session; it needs PyPI."""
    if sys.version_info[0] != 3 or str(sys.version_info[1]) not in supported_minors():
        pytest.fail("run these tests on a Python the payload supports")
    work = tmp_path_factory.mktemp("real-payload")
    distro = work / "aws-opentelemetry-distro"
    shutil.copytree(REPOSITORY_ROOT / "aws-opentelemetry-distro", distro, ignore=shutil.ignore_patterns("tests"))
    pyproject = distro / "pyproject.toml"
    lines = pyproject.read_text().splitlines(keepends=True)
    pyproject.write_text("".join(line for line in lines if "opentelemetry-exporter-otlp-proto-grpc" not in line))
    root = work / "otel-auto-instrumentation-python"
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--quiet", "--target", str(root), str(distro)],
        check=True, capture_output=True, text=True,
    )  # fmt: skip
    result = subprocess.run(["bash", str(BUILD_SCRIPT), str(root)], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    return root


_RECEIVER_ANSWERS = {
    "/GetSamplingRules": b'{"SamplingRuleRecords": []}',
    "/SamplingTargets": b'{"SamplingTargetDocuments": [], "UnprocessedStatistics": [], "LastRuleModification": 0}',
}


class _Receiver(BaseHTTPRequestHandler):
    def log_message(self, *args):  # pylint: disable=arguments-differ
        pass

    def _answer(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        self.server.requests.append(self.path)
        self.send_response(200)
        self.end_headers()
        # Empty but valid answers for the X-Ray sampler's polls.
        self.wfile.write(_RECEIVER_ANSWERS.get(self.path, b"{}"))

    do_GET = do_POST = _answer


@pytest.fixture(name="receiver")
def fixture_receiver():
    """A local HTTP endpoint for the agent's OTLP and sampling URLs; records the path of every request.

    A real listener rather than a mock: the exporters run in the process under test, which nothing in this process can
    intercept. Bound to 127.0.0.1 on a free port."""
    server = HTTPServer(("127.0.0.1", 0), _Receiver)
    server.requests = []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()
