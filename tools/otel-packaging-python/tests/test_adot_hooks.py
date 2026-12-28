# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Tests for adot_hooks.py, which the bootstrap calls through patch 0005: the skip record and stderr line, the removal
of the operator's variables on a skip, the teardown after a failed initialization, and the crash-loop guard.

The record and variable tests use the small fake payload from conftest. The teardown tests use the payload the image
ships (the real ADOT distro, SDK and instrumentations), because what they check is that everything those start is
undone."""

# pylint: disable=too-many-lines  # one test file per source file

import ast
import logging
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

import packaging
import pytest
from conftest import (
    AUTO_INSTRUMENTATION,
    CONTAINER,
    OPERATOR_ENV,
    STATE_SCRIPT,
    TOOL_DIRECTORY,
    failing_instrumentor_site,
    operator_environment,
    operator_pythonpath,
    python_image,
    python_without_packages,
    read_records,
    run_in_container,
    run_python,
    subprocess_environment,
    write_distribution,
)

# Interpreters older than the payload supports, which the operator injects into just the same.
OLD_INTERPRETERS = ["2.7", "3.5", "3.6", "3.7", "3.8", "3.9"]

# Printed by the application after sitecustomize ran: what the process looks like to it.
APPLICATION_STATE_SCRIPT = """
import json, logging, os, sys, threading, time
from urllib.request import OpenerDirector, urlopen

payload = os.environ["TEST_PAYLOAD"]
urlopen("http://127.0.0.1:%s/application" % os.environ["TEST_PORT"], timeout=5).read()
if os.environ.get("TEST_WAIT_FOR_THREADS"):
    deadline = time.time() + 5
    while len(threading.enumerate()) > 1 and time.time() < deadline:
        time.sleep(0.05)
opentelemetry_modules = [
    name for name in sys.modules if name.split(".")[0] == "opentelemetry" or name.startswith("amazon.opentelemetry")
]
try:
    import opentelemetry
    application_import = list(opentelemetry.__path__)
except ImportError as error:
    application_import = type(error).__name__


def from_payload(module):
    location = getattr(module, "__file__", None) or ""
    return location.startswith(payload)


print("STATE " + json.dumps({
    "threads": [thread.name for thread in threading.enumerate()],
    "urllib_patched": hasattr(OpenerDirector.open, "__wrapped__"),
    "threading_patched": hasattr(threading.Thread.start, "__wrapped__"),
    "opentelemetry_modules": opentelemetry_modules,
    "payload_modules": sorted(name for name, module in list(sys.modules.items())
                              if name != "sitecustomize" and from_payload(module)),
    "payload_on_sys_path": [entry for entry in sys.path if entry.startswith(payload)],
    "cwd_on_sys_path": os.getcwd() in sys.path,
    "meta_path": [type(finder).__name__ for finder in sys.meta_path],
    "root_handlers": [type(handler).__name__ for handler in logging.getLogger().handlers],
    "root_level": logging.getLogger().level,
    "default_record_factory": logging.getLogRecordFactory() is logging.LogRecord,
    "logging_disabled": logging.root.manager.disable,
    "application_import": application_import,
    "environ": dict(os.environ),
}))
"""

# Forks the way a pre-fork server (gunicorn) starts its workers, and reports the threads of both processes.
FORK_STATE_SCRIPT = """
import json, os, threading, time

read_end, write_end = os.pipe()
child = os.fork()
if child == 0:
    time.sleep(1.5)
    os.write(write_end, json.dumps([thread.name for thread in threading.enumerate()]).encode())
    os._exit(0)
os.close(write_end)
os.waitpid(child, 0)
print("STATE " + json.dumps({
    "parent_threads": [thread.name for thread in threading.enumerate()],
    "child_threads": json.loads(os.read(read_end, 65536).decode()),
}))
"""


def _narrow_allowlist(payload):
    # Excludes the running interpreter, which is what an unsupported Python sees.
    bootstrap = payload / "_otel_packaging_sitecustomize.py"
    bootstrap.write_text(
        re.sub(r"_SUPPORTED_PYTHON_MINORS = \([0-9, ]*\)", "_SUPPORTED_PYTHON_MINORS = (99,)", bootstrap.read_text())
    )


def _environment_script():
    return "import json, os; print('STATE ' + json.dumps(dict(os.environ)))"


def _only_record(payload, container="app"):
    records = read_records(payload)
    assert list(records) == [container]
    assert len(records[container]) == 1
    return records[container][0]


# ---------------------------------------------------------------------------------------------------------------------
# Skip record and stderr line


def test_skip_writes_one_record_line(payload):
    _narrow_allowlist(payload)
    run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app,k8s.pod.name=pod-1"})
    record = _only_record(payload)
    assert record["layer"] == "sdk"
    assert record["language"] == "python"
    assert record["decision"] == "skip"
    assert record["source"] == "startup_check"
    assert record["reason"] == "python_version_unsupported"
    assert record["detail"].startswith(f"unsupported Python version: {sys.version_info[0]}.{sys.version_info[1]}")
    assert record["pid"].isdigit()
    assert record["program"] == f"{sys.executable} -c"
    assert record["version"] == "0.23.0"
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", record["time"])


def test_inject_writes_one_record_line(payload):
    run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"})
    record = _only_record(payload)
    assert record["decision"] == "inject"
    assert "reason" not in record


def test_skip_writes_one_stderr_line(payload):
    _narrow_allowlist(payload)
    _, stderr = run_python(operator_pythonpath(payload))
    lines = stderr.splitlines()
    assert len(lines) == 1
    assert lines[0].startswith(
        "[aws-instrumentation] SDK skipped by startup check: reason=python_version_unsupported "
        f'detail="unsupported Python version: {sys.version_info[0]}.{sys.version_info[1]}.'
    )


def test_record_and_stderr_never_carry_the_arguments(payload):
    # Arguments can hold passwords; only the program is recorded.
    _narrow_allowlist(payload)
    _, stderr = run_python(
        operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"}, args=["--password=s3cr3t"]
    )
    assert "s3cr3t" not in stderr
    assert "s3cr3t" not in (payload / ".results" / "app").read_text()


def _record(program, decision="inject", reason=None):
    line = f"time=2026-11-25T00:00:00Z layer=sdk pid=1 program={program} language=python decision={decision}"
    return line + (f" reason={reason}" if reason else "") + " version=0.23.0"


# A frequent short-lived Python process (an exec probe, a helper script) appends a line on every start; trimming to the
# last lines would push the main process's decision out of the file within minutes.
def test_frequent_short_lived_processes_keep_the_main_process_decision(payload):
    (payload / ".results").mkdir()
    main = _record("/app/main.py", "skip", "init_failed")
    probes = [_record("/app/probe.py").replace("pid=1", f"pid={number}") for number in range(300)]
    (payload / ".results" / "app").write_text("\n".join([main, *probes]) + "\n")
    run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"})
    lines = (payload / ".results" / "app").read_text().splitlines()
    # The newest line of each program, oldest first: the main process, the probe, and this process.
    assert lines[:2] == [main, probes[-1]]
    assert len(lines) == 3
    assert "decision=inject" in lines[-1]


def test_trimming_keeps_the_newest_fifty_programs(payload):
    (payload / ".results").mkdir()
    lines = [_record(f"/app/helper-{number}.py") for number in range(300)]
    (payload / ".results" / "app").write_text("\n".join(lines) + "\n")
    run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"})
    kept = (payload / ".results" / "app").read_text().splitlines()
    assert len(kept) == 50
    assert kept[:49] == lines[-49:]


def test_short_file_is_only_appended_to(payload):
    (payload / ".results").mkdir()
    existing = [_record("/app/main.py")] * 3
    (payload / ".results" / "app").write_text("\n".join(existing) + "\n")
    run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"})
    assert (payload / ".results" / "app").read_text().splitlines()[:3] == existing


# Workers of a pre-fork server, or several helpers, start at the same moment; rewriting the file lost all but one line.
def test_processes_starting_together_lose_no_line(payload):
    environment = subprocess_environment(
        PYTHONPATH=operator_pythonpath(payload), PYTHONDONTWRITEBYTECODE="1", **{CONTAINER: "k8s.container.name=app"}
    )
    # Started together and only then waited for, so a with block per process would serialize them.
    processes = [
        subprocess.Popen(  # pylint: disable=consider-using-with
            [sys.executable, "-c", "pass"], env=environment, stderr=subprocess.DEVNULL
        )
        for _ in range(20)
    ]
    for process in processes:
        assert process.wait() == 0
    assert len((payload / ".results" / "app").read_text().splitlines()) == 20


def test_results_directory_is_writable_by_every_container_user(payload):
    # The emptyDir is shared by every container the operator injects, which can run as different users.
    run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"})
    assert (payload / ".results").stat().st_mode & 0o7777 == 0o1777


def test_container_name_falls_back_to_the_command_line_hash(payload):
    run_python(operator_pythonpath(payload))
    names = list(read_records(payload))
    if os.path.exists("/proc/1/cmdline"):
        assert len(names) == 1 and re.fullmatch(r"cmdline-[0-9a-f]{8}", names[0])
    else:
        assert names == ["unknown"]


def test_container_name_that_could_leave_the_results_directory_is_not_used(payload):
    run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=../escaped"})
    assert not (payload / "escaped").exists()
    assert "../escaped" not in list(read_records(payload))


def test_record_that_cannot_be_written_changes_no_decision(payload):
    (payload / ".results").write_text("a file where the directory should be\n")
    _narrow_allowlist(payload)
    state, stderr = run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"})
    assert not state["initialized"]
    assert "reason=python_version_unsupported" in stderr
    assert state["pythonpath"] == ""


# Reported in review: the record is opened and locked before the application's first line, so a record file that
# blocks (a FIFO, a lock another process keeps) hung every new Python process in the container.
@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs os.mkfifo")
def test_record_file_that_is_a_fifo_does_not_block_startup(payload):
    (payload / ".results").mkdir()
    os.mkfifo(payload / ".results" / "app")
    _narrow_allowlist(payload)
    state, stderr = run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"}, timeout=30)
    assert not state["initialized"]
    assert "reason=python_version_unsupported" in stderr


@pytest.mark.skipif(sys.platform == "win32", reason="needs fcntl")
def test_record_file_another_process_keeps_locked_does_not_block_startup(payload):
    record = payload / ".results" / "app"
    record.parent.mkdir()
    record.write_text("")
    holder = subprocess.Popen(  # pylint: disable=consider-using-with
        [sys.executable, "-c", "import fcntl, os, sys, time; descriptor = os.open(sys.argv[1], os.O_RDWR); "
         "fcntl.flock(descriptor, fcntl.LOCK_EX); print('locked', flush=True); time.sleep(120)", str(record)],
        stdout=subprocess.PIPE, text=True,
    )  # fmt: skip
    try:
        assert holder.stdout.readline().strip() == "locked"
        _narrow_allowlist(payload)
        started = time.time()
        state, stderr = run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"}, timeout=30)
        assert time.time() - started < 10
        assert not state["initialized"]
        assert "reason=python_version_unsupported" in stderr
    finally:
        holder.kill()
        holder.wait()


@pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1" or shutil.which("docker") is None,
    reason="starts python:<version>-slim containers; set RUN_DOCKER_TESTS=1",
)
@pytest.mark.parametrize("version", OLD_INTERPRETERS)
def test_old_interpreters_write_the_skip_record(payload, version):
    mount = "/otel-auto-instrumentation-python"
    pythonpath = f"{mount}/{AUTO_INSTRUMENTATION.as_posix()}:{mount}"
    result = run_in_container(
        python_image(version),
        ["python", "-c", "import os; print(os.environ.get('OTEL_PYTHON_DISTRO'))"],
        env={
            "PYTHONPATH": pythonpath,
            "PYTHONDONTWRITEBYTECODE": "1",
            CONTAINER: "k8s.container.name=app",
            "OTEL_PYTHON_DISTRO": "aws_distro",
        },
        copy_in=[(payload, mount)],
        # The record is written inside the container; copied back next to the payload's, where _only_record reads.
        copy_out=[(f"{mount}/.results", payload / ".results")],
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["None"]
    assert result.stderr.splitlines()[0].startswith(
        "[aws-instrumentation] SDK skipped by startup check: reason=python_version_unsupported"
    )
    record = _only_record(payload)
    assert record["reason"] == "python_version_unsupported"
    assert record["env_removed"] == "OTEL_PYTHON_DISTRO"


# ---------------------------------------------------------------------------------------------------------------------
# The operator's variables


def test_skip_removes_the_variables_the_operator_lists(payload):
    _narrow_allowlist(payload)
    environ, _ = run_python(
        operator_pythonpath(payload),
        {
            "AWS_OPERATOR_DEFAULT_ENV": "OTEL_PROPAGATORS,OTEL_TRACES_EXPORTER",
            "AWS_OPERATOR_RESOURCE_ATTRIBUTE_KEYS": "k8s.pod.name,k8s.namespace.name",
            "OTEL_PROPAGATORS": "tracecontext,baggage,xray",
            "OTEL_TRACES_EXPORTER": "otlp",
            "OTEL_SERVICE_NAME": "customers-own",
            CONTAINER: "team=checkout,k8s.pod.name=pod-1,k8s.namespace.name=default",
        },
        script=_environment_script(),
    )
    assert "OTEL_PROPAGATORS" not in environ
    assert "OTEL_TRACES_EXPORTER" not in environ
    assert environ["OTEL_SERVICE_NAME"] == "customers-own"
    assert environ[CONTAINER] == "team=checkout"


def test_skip_without_the_list_removes_only_values_nothing_but_our_sdk_uses(payload):
    _narrow_allowlist(payload)
    environ, _ = run_python(
        operator_pythonpath(payload),
        {
            "OTEL_PYTHON_DISTRO": "aws_distro",
            "OTEL_PYTHON_CONFIGURATOR": "aws_configurator",
            "OTEL_PROPAGATORS": "tracecontext,baggage,xray",
            "OTEL_TRACES_SAMPLER": "xray",
            "OTEL_TRACES_SAMPLER_ARG": "endpoint=http://cloudwatch-agent.amazon-cloudwatch:2000",
            "OTEL_TRACES_EXPORTER": "otlp",
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://cloudwatch-agent.amazon-cloudwatch:4316/v1/traces",
        },
        script=_environment_script(),
    )
    for removed in (
        "OTEL_PYTHON_DISTRO",
        "OTEL_PYTHON_CONFIGURATOR",
        "OTEL_PROPAGATORS",
        "OTEL_TRACES_SAMPLER",
        "OTEL_TRACES_SAMPLER_ARG",
    ):
        assert removed not in environ, removed
    # Values an application's own OpenTelemetry can use as well: possibly the customer's, so they stay.
    assert environ["OTEL_TRACES_EXPORTER"] == "otlp"
    assert environ["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] == "http://cloudwatch-agent.amazon-cloudwatch:4316/v1/traces"


def test_skip_without_the_list_keeps_the_customers_own_values(payload):
    _narrow_allowlist(payload)
    customer = {
        "OTEL_PROPAGATORS": "tracecontext",
        "OTEL_TRACES_SAMPLER": "parentbased_always_on",
        "OTEL_TRACES_SAMPLER_ARG": "0.5",
    }
    environ, _ = run_python(operator_pythonpath(payload), customer, script=_environment_script())
    for name, value in customer.items():
        assert environ[name] == value


# Reported in review: a customer whose own OpenTelemetry uses exactly the operator's default propagators lost the
# variable on a skip. Removed, it is only when the application could not load one of them: left behind, a propagator
# it lacks breaks its own OpenTelemetry ("Propagator b3 not found").
def test_skip_without_the_list_keeps_propagators_the_application_can_load(payload, tmp_path):
    application = tmp_path / "application-site-packages"
    write_distribution(application, "opentelemetry_api-1.45.2", "opentelemetry-api", "1.45.2")
    write_distribution(application, "opentelemetry_propagator_aws_xray-1.0.2", "opentelemetry-propagator-aws-xray",
                       "1.0.2")  # fmt: skip
    (application / "opentelemetry_api-1.45.2.dist-info" / "entry_points.txt").write_text(
        "[opentelemetry_propagator]\ntracecontext = opentelemetry.trace.propagation:X\n"
        "baggage = opentelemetry.baggage.propagation:X\n"
    )
    (application / "opentelemetry_propagator_aws_xray-1.0.2.dist-info" / "entry_points.txt").write_text(
        "[opentelemetry_propagator]\nxray = opentelemetry.propagators.aws:AwsXRayPropagator\n"
    )
    _narrow_allowlist(payload)
    environ, _ = run_python(
        operator_pythonpath(payload) + os.pathsep + str(application),
        {"OTEL_PROPAGATORS": "tracecontext,baggage,xray", "OTEL_PYTHON_DISTRO": "aws_distro"},
        script=_environment_script(),
    )
    assert environ["OTEL_PROPAGATORS"] == "tracecontext,baggage,xray"
    assert "OTEL_PYTHON_DISTRO" not in environ


def test_inject_keeps_the_operator_variables(payload):
    environ, _ = run_python(
        operator_pythonpath(payload),
        {"AWS_OPERATOR_DEFAULT_ENV": "OTEL_PROPAGATORS", "OTEL_PROPAGATORS": "tracecontext,baggage,xray"},
        script=_environment_script(),
    )
    assert environ["OTEL_PROPAGATORS"] == "tracecontext,baggage,xray"


# ---------------------------------------------------------------------------------------------------------------------
# Teardown after a failed initialization, on the payload the image ships


def _run_application(
    payload, receiver, tmp_path, fail, script=APPLICATION_STATE_SCRIPT, extra_env=None, site=None, earlier_site=None
):  # pylint: disable=too-many-arguments
    # The failing instrumentor sits after the payload, where an application's site-packages are, so that its entry
    # point loads last. ``site`` is that site-packages, prepared by the test. ``earlier_site`` holds instrumentations
    # that must load before the failing one: entry points load in sys.path order, but in no defined order within one
    # directory (os.listdir's, which differs between filesystems and so between CI runners).
    pythonpath = operator_pythonpath(payload)
    if fail:
        if earlier_site:
            pythonpath += os.pathsep + str(earlier_site)
        pythonpath += os.pathsep + str(site or failing_instrumentor_site(tmp_path))
    environment = operator_environment(receiver)
    environment["TEST_PAYLOAD"] = str(payload)
    if fail:
        environment["TEST_WAIT_FOR_THREADS"] = "1"
    environment.update(extra_env or {})
    working_directory = tmp_path / "application"
    working_directory.mkdir(exist_ok=True)
    shutil.rmtree(payload / ".results", ignore_errors=True)
    state, stderr = run_python(pythonpath, environment, script=script, cwd=working_directory)
    # Whatever the process exported while exiting has arrived by now.
    time.sleep(1)
    return state, stderr, environment


def _exports(receiver):
    return [path for path in receiver.requests if path.startswith("/v1/")]


def _our_lines(stderr):
    # ServiceEvents logs its own startup at INFO level; everything else on stderr is ours or an error.
    return [line for line in stderr.splitlines() if " - INFO - " not in line]


def test_failed_initialization_is_undone(real_payload, receiver, tmp_path):
    state, stderr, environment = _run_application(real_payload, receiver, tmp_path, fail=True)
    # Instrumentation patches, threads, providers and modules: gone.
    assert state["threads"] == ["MainThread"]
    assert not state["urllib_patched"]
    assert not state["threading_patched"]
    assert state["opentelemetry_modules"] == []
    assert state["payload_modules"] == []
    # The application's own opentelemetry packages (here, its instrumentation package) are importable again, and only
    # from its own site-packages.
    assert state["application_import"] == [str(tmp_path / "application-site-packages" / "opentelemetry")]
    # sys.path, import hooks and logging: as before initialization.
    assert state["payload_on_sys_path"] == []
    assert not state["cwd_on_sys_path"]
    assert "ServiceEventsMetaPathFinder" not in state["meta_path"]
    assert state["root_handlers"] == []
    assert state["root_level"] == logging.WARNING
    assert state["default_record_factory"]
    assert state["logging_disabled"] == 0
    # The variables: the operator's are gone, the customer's and everything else are as they were.
    for name in OPERATOR_ENV:
        assert name not in state["environ"], name
    assert state["environ"][CONTAINER] == "k8s.container.name=app"
    assert state["environ"]["OTEL_SERVICE_NAME"] == "checkout"
    # Compared with the same interpreter started without the payload, which sets a few variables itself (PEP 538's
    # LC_CTYPE, for one).
    baseline, _ = run_python("", environment, script=_environment_script())
    assert state["environ"]["PYTHON_AUTO_INSTRUMENTATION_AGENT_PATH_PREFIX"] == ""
    added = set(state["environ"]) - set(baseline) - {"PYTHON_AUTO_INSTRUMENTATION_AGENT_PATH_PREFIX"}
    assert added == set(), added
    # Nothing exported, not even while exiting; one line on stderr; one record.
    assert _exports(receiver) == []
    assert "/application" in receiver.requests
    assert _our_lines(stderr) == [
        "[aws-instrumentation] SDK skipped by startup check: reason=init_failed "
        'detail="error when importing/initializing Python OpenTelemetry auto-instrumentation: '
        'RuntimeError: instrumentor failed on purpose"'
    ]
    record = _only_record(real_payload)
    assert record["reason"] == "init_failed"
    assert set(record["env_removed"].split(",")) == set(OPERATOR_ENV) | {CONTAINER}


def _add_instrumentation(site, name, source):
    """An instrumentation package of the application's, loaded through its entry point like the failing one."""
    dist_info = site / f"opentelemetry_instrumentation_{name}-1.0.dist-info"
    dist_info.mkdir(parents=True)
    (dist_info / "METADATA").write_text(
        f"Metadata-Version: 2.1\nName: opentelemetry-instrumentation-{name}\nVersion: 1.0\n\n"
    )
    (dist_info / "entry_points.txt").write_text(
        f"[opentelemetry_instrumentor]\n{name} = opentelemetry.instrumentation.{name}:Instrumentor\n"
    )
    package = site / "opentelemetry" / "instrumentation" / name
    package.mkdir(parents=True)
    (package / "__init__.py").write_text(
        "from opentelemetry.instrumentation.instrumentor import BaseInstrumentor\n"
        + source
        + "\nclass Instrumentor(BaseInstrumentor):\n"
        "    def instrumentation_dependencies(self):\n        return []\n\n"
        "    def _instrument(self, **kwargs):\n        loaded()\n\n"
        "    def _uninstrument(self, **kwargs):\n        pass\n"
    )


# Reported in review: six registers an import hook for six.moves when it is first imported, which initialization does
# in an application with boto3 (botocore imports it). Restoring the import hooks from before initialization dropped
# six's while six stayed imported, so the application crashed on "import six.moves.urllib" after any failed
# initialization, a configuration typo such as OTEL_BSP_MAX_QUEUE_SIZE=0 included.
def test_failed_initialization_keeps_the_import_hooks_of_the_applications_libraries(real_payload, receiver, tmp_path):
    site = tmp_path / "library-site-packages"
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--quiet", "--target", str(site), "six==1.17.0"],
        check=True, capture_output=True, text=True,
    )  # fmt: skip
    _add_instrumentation(site, "imports_six", "def loaded():\n    import six  # noqa: F401\n")
    script = APPLICATION_STATE_SCRIPT.replace('print("STATE "', 'import six.moves.urllib  # noqa: F401\nprint("STATE "')
    state, stderr, _ = _run_application(real_payload, receiver, tmp_path, fail=True, script=script, earlier_site=site)
    assert "reason=init_failed" in stderr
    assert "_SixMetaPathImporter" in state["meta_path"]
    assert "ServiceEventsMetaPathFinder" not in state["meta_path"]
    assert state["threads"] == ["MainThread"]


# Found with the crash demo after the six report: the same holds for every process-wide change a library of the
# application's makes when initialization imports it. Restoring the environment, sys.path, the root logging handlers
# and the exception hook from before initialization undid those too, while the library stayed imported and believed
# itself configured.
APPLICATION_LIBRARY = """
import logging, os, sys
os.environ["APPLICATION_LIBRARY_CONFIGURED"] = "1"
sys.path.append("/application-library-extra")
handler = logging.NullHandler()
handler.set_name("application-library")
logging.getLogger().addHandler(handler)
_previous = sys.excepthook
def application_library_excepthook(*args):
    return _previous(*args)
sys.excepthook = application_library_excepthook
"""


def test_failed_initialization_keeps_what_the_applications_libraries_changed(real_payload, receiver, tmp_path):
    site = tmp_path / "library-site-packages"
    _add_instrumentation(site, "imports_a_library", "def loaded():\n    import application_library  # noqa: F401\n")
    (site / "application_library.py").write_text(APPLICATION_LIBRARY)
    script = APPLICATION_STATE_SCRIPT.replace(
        'print("STATE "',
        'state_kept = [os.environ.get("APPLICATION_LIBRARY_CONFIGURED") == "1", '
        '"/application-library-extra" in sys.path, '
        '"application-library" in [h.get_name() for h in logging.getLogger().handlers], '
        'getattr(sys.excepthook, "__name__", "") == "application_library_excepthook"]\n'
        'print("STATE "',
    ).replace('"environ": dict(os.environ),', '"environ": dict(os.environ), "state_kept": state_kept,')
    state, stderr, _ = _run_application(real_payload, receiver, tmp_path, fail=True, script=script, earlier_site=site)
    assert "reason=init_failed" in stderr
    assert state["state_kept"] == [True, True, True, True]
    # Ours is still undone.
    assert state["threads"] == ["MainThread"]
    assert not state["cwd_on_sys_path"]
    assert "OTEL_PYTHON_DISTRO" not in state["environ"]


# Reported in review: our SDK shares the application's protobuf, so initialization registers the .proto files of our
# opentelemetry-proto in its descriptor pool, which cannot forget a file. Removing our generated modules after a failed
# initialization made the application's own copy (which its own OTLP exporter installs) a duplicate: "duplicate file
# name opentelemetry/proto/common/v1/common.proto". Both import forms, because the bare one also needs the package
# above the kept modules to point at them.
@pytest.mark.parametrize(
    "statement",
    [
        "from opentelemetry.proto.common.v1 import common_pb2",
        "import opentelemetry.proto.common.v1.common_pb2\ncommon_pb2 = opentelemetry.proto.common.v1.common_pb2",
    ],
)
def test_failed_initialization_leaves_the_application_its_own_opentelemetry_proto(
    real_payload, receiver, tmp_path, statement
):
    # Installed first: pip install --target skips a top-level directory that already exists (opentelemetry/).
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--quiet", "--target", str(tmp_path / "application-site-packages"),
         "opentelemetry-proto==1.30.0", "protobuf==5.29.5"],
        check=True, capture_output=True, text=True,
    )  # fmt: skip
    site = failing_instrumentor_site(tmp_path)
    script = APPLICATION_STATE_SCRIPT.replace(
        'print("STATE "',
        statement + "\nserialized = common_pb2.AnyValue(string_value='x').SerializeToString()\nprint(\"STATE \"",
    ).replace('"environ": dict(os.environ),', '"environ": dict(os.environ), "serialized": len(serialized),')
    state, stderr, _ = _run_application(real_payload, receiver, tmp_path, fail=True, script=script, site=site)
    assert "reason=init_failed" in stderr
    assert state["serialized"] > 0
    # The rest is still undone, and the application's other opentelemetry packages come from its own site-packages.
    assert state["threads"] == ["MainThread"]
    assert not state["urllib_patched"]
    assert state["payload_on_sys_path"] == []
    assert state["application_import"] == [str(site / "opentelemetry")]
    assert "OTEL_PYTHON_DISTRO" not in state["environ"]


def test_every_variable_the_distro_sets_is_one_the_teardown_undoes():
    """The teardown undoes OTEL_* variables and OUR_OTHER_VARIABLES; a variable the distro starts setting under another
    name would stay behind after a failed initialization."""
    tree = ast.parse((TOOL_DIRECTORY / "adot_hooks.py").read_text())
    (ours,) = [
        ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == "OUR_OTHER_VARIABLES"
    ]
    source_root = TOOL_DIRECTORY.parent.parent / "aws-opentelemetry-distro" / "src" / "amazon"
    sources = {path: path.read_text() for path in source_root.rglob("*.py") if "tests" not in path.parts}
    constants = {}
    for text in sources.values():
        constants.update(re.findall(r'^([A-Z][A-Z0-9_]+)(?:: *str)? *= *"([^"]+)"', text, re.MULTILINE))
    written = set()
    for text in sources.values():
        for name in re.findall(r'os\.environ\[\s*("[^"]+"|[A-Za-z_][A-Za-z0-9_]*)\s*\]\s*=(?!=)', text) + re.findall(
            r'os\.environ\.setdefault\(\s*("[^"]+"|[A-Za-z_][A-Za-z0-9_]*)', text
        ):
            written.add(name.strip('"') if name.startswith('"') else constants.get(name, name))
    assert written, "found no variable the distro sets"
    others = sorted(name for name in written if not name.startswith("OTEL_") and name not in ours)
    assert others == []


# Reported in review: isinstance looks __class__ up on the object, which an object can make raise (a pure-Python
# protobuf object on Alpine did); the first such object ended the whole loop, so later objects were never shut down
# and our threads kept running.
def test_failed_initialization_is_undone_past_an_object_that_breaks_isinstance(real_payload, receiver, tmp_path):
    site = tmp_path / "library-site-packages"
    _add_instrumentation(
        site,
        "odd_object",
        "class Odd:\n    @property\n    def __class__(self):\n        raise RuntimeError('no class')\n\n"
        "ODD = []\n\ndef loaded():\n    ODD.append(Odd())\n",
    )
    state, stderr, _ = _run_application(real_payload, receiver, tmp_path, fail=True, earlier_site=site)
    assert "reason=init_failed" in stderr
    assert state["threads"] == ["MainThread"]
    assert not state["urllib_patched"]
    assert _exports(receiver) == []


# Reported in review: the teardown shut down every OpenTelemetry object in the process. Objects that existed before
# initialization are not ours: something that ran before the bootstrap (a .pth file) created them. Called directly,
# because nothing of the application's can run before the bootstrap in an ordinary start.
def test_failed_initialization_leaves_objects_that_existed_before_it(real_payload):
    script = """
import json, runpy, sys
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter

class Exporter(SpanExporter):
    def __init__(self):
        self.stopped = False
    def export(self, spans):
        pass
    def shutdown(self):
        self.stopped = True

def provider():
    exporter = Exporter()
    created = TracerProvider()
    created.add_span_processor(SimpleSpanProcessor(exporter))
    return exporter

hooks = runpy.run_path(sys.argv[1])
application = provider()
hooks["before_initialize"]()
ours = provider()
hooks["initialize_failed"]()
print("STATE " + json.dumps({"application_stopped": application.stopped, "ours_stopped": ours.stopped}))
"""
    state, _ = run_python(str(real_payload), script=script, args=[str(real_payload / "_adot_hooks.py")])
    assert state == {"application_stopped": False, "ours_stopped": True}


# A control for the test above: the same process without the failing instrumentor is instrumented and exports, so
# that what the test above sees missing would have been there.
def test_successful_initialization_is_kept(real_payload, receiver, tmp_path):
    state, stderr, _ = _run_application(real_payload, receiver, tmp_path, fail=False)
    assert state["urllib_patched"]
    assert state["threading_patched"]
    assert len(state["threads"]) > 1
    assert state["opentelemetry_modules"] != []
    assert state["environ"]["OTEL_PYTHON_DISTRO"] == "aws_distro"
    # Application Signals metrics, at least; the X-Ray sampler decides about the spans.
    assert _exports(receiver) != []
    assert "[aws-instrumentation]" not in stderr


# Pre-fork servers (gunicorn) fork their workers after sitecustomize ran. ServiceEvents, Dynamic Instrumentation and
# the SDK restart their threads in every child through os.register_at_fork handlers, which cannot be removed.
@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_failed_initialization_stays_undone_in_forked_workers(real_payload, receiver, tmp_path):
    state, stderr, _ = _run_application(
        real_payload,
        receiver,
        tmp_path,
        fail=True,
        script=FORK_STATE_SCRIPT,
        extra_env={
            "OTEL_AWS_DYNAMIC_INSTRUMENTATION_ENABLED": "true",
            # On macOS any urlopen starts native system threads, so Python 3.12+ warns about every fork there. Linux
            # has none; the Python-level threads are checked below on every platform.
            **({"PYTHONWARNINGS": "ignore::DeprecationWarning"} if sys.platform == "darwin" else {}),
        },
    )
    assert state == {"parent_threads": ["MainThread"], "child_threads": ["MainThread"]}
    assert _exports(receiver) == []
    assert len(_our_lines(stderr)) == 1


def _conflicting_opentelemetry_api(tmp_path):
    """An opentelemetry-api older than the SDK's ahead of the payload: the bootstrap skips with dependency_conflict."""
    vendor = tmp_path / "vendor"
    dist_info = vendor / "opentelemetry_api-1.27.0.dist-info"
    dist_info.mkdir(parents=True)
    (dist_info / "METADATA").write_text("Metadata-Version: 2.1\nName: opentelemetry-api\nVersion: 1.27.0\n\n")
    return vendor


def test_skip_forgets_the_modules_the_bootstrap_loaded_from_the_payload(real_payload, receiver, tmp_path):
    # The dependency-conflict check imports the payload's packaging library, as the application has none; after a skip
    # the application must not get it.
    script = (
        "import json, os, sys; payload = os.environ['TEST_PAYLOAD']; "
        "print('STATE ' + json.dumps(sorted(name for name, module in list(sys.modules.items()) "
        "if name != 'sitecustomize' and (getattr(module, '__file__', None) or '').startswith(payload))))"
    )
    environment = operator_environment(receiver)
    environment["TEST_PAYLOAD"] = str(real_payload)
    shutil.rmtree(real_payload / ".results", ignore_errors=True)
    pythonpath = operator_pythonpath(real_payload, _conflicting_opentelemetry_api(tmp_path))
    modules, stderr = run_python(pythonpath, environment, script=script, python=python_without_packages(tmp_path))
    assert modules == []
    assert "reason=dependency_conflict" in stderr
    assert _only_record(real_payload)["reason"] == "dependency_conflict"


# Reported in review: after a dependency-conflict skip, an application that ships its own packaging (21.3) got the
# payload's (26.x), which the check had already imported.
def test_skip_leaves_the_application_its_own_packaging(real_payload, receiver, tmp_path):
    # The application's copy is real code, so that the bootstrap's check can use it where it comes first.
    application_site = tmp_path / "app-site-packages"
    shutil.copytree(Path(packaging.__file__).parent, application_site / "packaging")
    with open(application_site / "packaging" / "__init__.py", "a", encoding="utf-8") as init:
        init.write("APPLICATION_COPY = True\n")
    script = "import json, packaging; print('STATE ' + json.dumps(getattr(packaging, 'APPLICATION_COPY', False)))"
    shutil.rmtree(real_payload / ".results", ignore_errors=True)
    pythonpath = operator_pythonpath(real_payload, _conflicting_opentelemetry_api(tmp_path))
    pythonpath += os.pathsep + str(application_site)
    application_copy, stderr = run_python(
        pythonpath, operator_environment(receiver), script=script, python=python_without_packages(tmp_path)
    )
    assert application_copy is True
    assert "reason=dependency_conflict" in stderr
    assert _only_record(real_payload)["reason"] == "dependency_conflict"


# ---------------------------------------------------------------------------------------------------------------------
# Crash-loop guard. Each test plays a container's runs: a run is a new kubelet termination-log mount (a fake
# mountinfo naming a new run id), and the window is shortened from 100 s to 1 s. A run that "ends early" is a process
# that exits at once; a "healthy" run is one that lives past the window.

GUARD_ON = {"OTEL_AWS_INSTRUMENTATION_GUARD_ENABLED": "true", CONTAINER: "k8s.container.name=app"}
GUARD_SKIP_LINE = "[aws-instrumentation] SDK skipped by crash-loop guard: reason=repeated_failures detail="
GUARD_RESTORE_LINE = "[aws-instrumentation] SDK restored by crash-loop guard: reason=repeated_failures detail="
LIVE_SCRIPT = STATE_SCRIPT + "\nimport time\ntime.sleep(1.6)\n"


class Container:
    """The runs of one container under the guard, against the fake payload."""

    def __init__(self, payload, tmp_path):
        self.payload = payload
        self.mountinfo = tmp_path / "mountinfo"
        self.runs = 0
        hooks = payload / "_adot_hooks.py"
        source = hooks.read_text()
        assert 'MOUNTINFO = "/proc/self/mountinfo"' in source and "GUARD_HEALTHY_SECONDS = 100" in source
        source = source.replace('MOUNTINFO = "/proc/self/mountinfo"', f"MOUNTINFO = {str(self.mountinfo)!r}")
        hooks.write_text(source.replace("GUARD_HEALTHY_SECONDS = 100", "GUARD_HEALTHY_SECONDS = 1"))

    def new_run(self, name="app"):
        self.runs += 1
        root = f"/var/lib/kubelet/pods/uid-1/containers/{name}/run{self.runs:04d}"
        self.mountinfo.write_text(f"1 0 0:1 {root} /dev/termination-log rw - ext4 x rw\n")

    def process(self, healthy=False, env=None):
        """A process of the current run: (whether the SDK loaded, the guard's stderr lines)."""
        script = LIVE_SCRIPT if healthy else STATE_SCRIPT
        state, stderr = run_python(operator_pythonpath(self.payload), {**GUARD_ON, **(env or {})}, script=script)
        return state["initialized"], _our_lines(stderr)

    def run(self, healthy=False, env=None, name="app"):
        self.new_run(name)
        return self.process(healthy, env)


@pytest.fixture(name="container")
def fixture_container(payload, tmp_path):
    return Container(payload, tmp_path)


def test_guard_skips_the_sdk_after_two_runs_end_early(container, payload):
    assert container.run() == (True, [])
    assert container.run() == (True, [])
    loaded, lines = container.run()
    assert not loaded
    assert len(lines) == 1 and lines[0].startswith(GUARD_SKIP_LINE)
    record = read_records(payload)["app"][-1]
    assert (record["decision"], record["source"], record["reason"]) == ("skip", "crash_loop_guard", "repeated_failures")


def test_guard_skip_leaves_the_application_as_any_other_skip(container, payload):
    container.run()
    container.run()
    container.new_run()
    state, _ = run_python(operator_pythonpath(payload), GUARD_ON)
    assert not state["initialized"]
    assert state["pythonpath"] == ""
    assert not any(entry.startswith(str(payload)) for entry in state["sys_path"])


def test_guard_healthy_run_resets_the_count(container):
    container.run()
    assert container.run(healthy=True) == (True, [])
    container.run()
    assert container.run() == (True, [])


def test_guard_keeps_skipping_while_the_application_is_healthy_without_the_sdk(container):
    container.run()
    container.run()
    assert not container.run(healthy=True)[0]
    loaded, lines = container.run()
    assert not loaded
    assert lines[0].startswith(GUARD_SKIP_LINE)


# If the application also ends early without the SDK, the SDK was not the cause: an application with its own startup
# bug must not lose its telemetry too, and must not cycle between losing and regaining it.
def test_guard_restores_the_sdk_when_the_application_fails_without_it_and_never_acts_again(container, payload):
    container.run()
    container.run()
    assert not container.run()[0]
    loaded, lines = container.run()
    assert loaded
    assert len(lines) == 1 and lines[0].startswith(GUARD_RESTORE_LINE)
    record = [line for line in read_records(payload)["app"] if line.get("source") == "crash_loop_guard"][-1]
    assert (record["decision"], record["reason"]) == ("inject", "repeated_failures")
    for _ in range(4):
        assert container.run() == (True, [])


# Customers can set k8s.container.name themselves, to the same value on several containers of a pod. The state must not
# be shared then: each container would count the other's runs as its own failures.
def test_guard_counts_containers_with_the_same_resource_attribute_separately(container, payload):
    assert container.run(name="a") == (True, [])
    assert container.run(name="b") == (True, [])
    assert container.run(name="a") == (True, [])
    assert "failures=1" in (payload / ".guard" / "a").read_text()
    assert "failures=0" in (payload / ".guard" / "b").read_text()


def test_guard_restore_record_stays_with_the_other_records_of_the_container(container, payload):
    for _ in range(4):
        container.run(env={CONTAINER: "k8s.container.name=custom"})
    records = read_records(payload)
    assert list(records) == ["custom"]
    guard_records = [record for record in records["custom"] if record.get("source") == "crash_loop_guard"]
    assert [record["decision"] for record in guard_records] == ["skip", "inject"]


def test_guard_is_off_unless_enabled(container, payload):
    for _ in range(4):
        container.new_run()
        state, stderr = run_python(operator_pythonpath(payload), {CONTAINER: "k8s.container.name=app"})
        assert state["initialized"] and not _our_lines(stderr)
    assert not (payload / ".guard").exists()


def test_guard_is_off_outside_kubernetes(container, payload):
    # No kubelet termination-log mount: no run id, so no history to judge.
    for _ in range(4):
        container.mountinfo.write_text("1 0 0:1 / / rw - overlay overlay rw\n")
        assert container.process() == (True, [])
    assert not (payload / ".guard").exists()


def test_guard_counts_a_run_once_however_many_processes_it_starts(container):
    container.run()
    container.process()
    container.process()
    assert container.run() == (True, [])


def test_guard_later_processes_of_a_skipped_run_skip_too(container):
    container.run()
    container.run()
    assert not container.run()[0]
    loaded, lines = container.process()
    assert not loaded
    assert lines[0].startswith(GUARD_SKIP_LINE)


def _processes_together(payload, count=10):
    """Starts ``count`` processes of the current run at the same moment: [(stdout, stderr)]."""
    environment = subprocess_environment(
        PYTHONPATH=operator_pythonpath(payload), PYTHONDONTWRITEBYTECODE="1", **GUARD_ON
    )
    # Started together and only then waited for, so a with block per process would serialize them.
    processes = [
        subprocess.Popen(  # pylint: disable=consider-using-with
            [sys.executable, "-c", STATE_SCRIPT], env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        for _ in range(count)
    ]
    results = [process.communicate() for process in processes]
    assert all(process.returncode == 0 for process in processes)
    return [(stdout.decode(), stderr.decode()) for stdout, stderr in results]


# Workers of a pre-fork server, or several helpers, start at the same moment: the first process of the run decides,
# the others follow it.
def test_guard_processes_starting_together_make_one_decision(container, payload):
    container.run()
    container.run()
    container.new_run()
    results = _processes_together(payload)
    assert all('"initialized": false' in stdout for stdout, _ in results)
    assert all(GUARD_SKIP_LINE in stderr for _, stderr in results)


def test_guard_processes_starting_together_report_a_restore_once(container, payload):
    container.run()
    container.run()
    container.run()
    container.new_run()
    results = _processes_together(payload)
    assert all('"initialized": true' in stdout for stdout, _ in results)
    assert sum(stderr.count(GUARD_RESTORE_LINE) for _, stderr in results) == 1


# A later process of a run never decides on its own, even when the first one's decision has not appeared yet (the
# first process is still deciding, or died while deciding): it waits briefly, then loads the SDK as usual.
def test_guard_later_process_follows_the_first_one_and_never_decides_itself(container, payload):
    container.run()
    container.run()
    container.run()
    container.new_run()
    (payload / ".guard" / f"app.run{container.runs:04d}.run").write_text("")
    assert container.process() == (True, [])
    assert "mode=skip" in (payload / ".guard" / "app").read_text()


# The SDK raised while starting and the teardown undid it: the application runs on without the SDK, so the way the run
# ends says nothing about the SDK.
def test_guard_does_not_count_runs_whose_sdk_failed_to_start(container):
    container.run(env={"FAKE_INITIALIZE": "raise"})
    container.run(env={"FAKE_INITIALIZE": "raise"})
    assert container.run()[0]


# Found by the crash demo: after a failed initialization the application must run as if it was never injected, so the
# guard's timer, of no use once the run is not counted, must not stay behind as a thread of ours.
def test_guard_leaves_no_thread_behind_after_the_sdk_failed_to_start(container, payload):
    container.new_run()
    script = "import json, threading; print('STATE ' + json.dumps([t.name for t in threading.enumerate()]))"
    threads, _ = run_python(operator_pythonpath(payload), {**GUARD_ON, "FAKE_INITIALIZE": "raise"}, script=script)
    assert threads == ["MainThread"]


def test_guard_with_a_garbled_state_loads_the_sdk(container, payload):
    container.run()
    container.run()
    (payload / ".guard" / "app").write_text("\x00garbage mode=nonsense failures=x\n")
    assert container.run() == (True, [])


def test_guard_that_cannot_write_its_state_loads_the_sdk(container, payload):
    (payload / ".guard").write_text("a file where the directory should be\n")
    for _ in range(4):
        assert container.run() == (True, [])


def test_guard_directory_is_writable_by_every_container_user(container, payload):
    container.run()
    assert (payload / ".guard").stat().st_mode & 0o7777 == 0o1777
