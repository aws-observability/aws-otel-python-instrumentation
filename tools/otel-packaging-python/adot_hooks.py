# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# ADOT additions to the OpenTelemetry Packaging bootstrap. build.sh installs this file as <bundle>/_adot_hooks.py, next
# to the bootstrap (<bundle>/_otel_packaging_sitecustomize.py), which loads it through patch 0005 and calls:
#
#   skip(code, detail[, source])
#                            on every path that leaves the process uninstrumented, after it removed the bundle from
#                            sys.path and PYTHONPATH. Writes the skip record and the stderr line, and removes the
#                            variables the operator set for our SDK.
#   guard_decision()         after every startup check passed, right before the SDK starts: the crash-loop guard. A
#                            detail means skip (the bootstrap then skips with source "crash-loop guard"); None, load.
#   before_initialize()      right before it imports and initializes auto-instrumentation.
#   initialize_failed()      when initialization raised. Undoes everything initialization started.
#   initialize_succeeded()   when the process is instrumented. Writes the inject record.
#
# The shim (adot_sitecustomize.py) loads it the same way and calls skip("bootstrap_error", ...) when it cannot run the
# bootstrap at all.
#
# The record is one line per decision, appended to <bundle>/.results/<container name>; the last RESULTS_KEEP_LINES
# lines are kept. The OTel Injector writes the same lines with layer=injector; a reader takes the last line for a pid
# as the final decision.
#
# IMPORTANT: this file must stay valid Python 2.7, use only the standard library, and never raise. skip() runs on every
# interpreter the operator reaches, including the ones the version gate rejects. The teardown only runs behind the
# gate, on the Python versions the payload supports.

# pylint: disable=consider-using-f-string  # f-strings are a SyntaxError on Python 2.7
# pylint: disable=broad-exception-caught  # nothing here may raise into the application's startup
# pylint: disable=global-statement,import-outside-toplevel
# pylint: disable=too-many-lines  # one file: the bootstrap loads it by path, on every interpreter it reaches

import io
import os
import sys
import time

# build.sh writes the payload's aws-opentelemetry-distro version into this line.
SDK_VERSION = "unknown"  # sdk-version
LAYER = "sdk"
LANGUAGE = "python"
RESULTS_DIRECTORY_NAME = ".results"
# Once the file is larger than RESULTS_TRIM_BYTES (about 100 lines), it is trimmed to the newest line per program and
# layer, and to at most RESULTS_KEEP_LINES of those. Only its size is checked on every start: most starts only append.
RESULTS_KEEP_LINES = 50
RESULTS_TRIM_BYTES = 20000
DETAIL_MAX_LENGTH = 200
STDERR_PREFIX = "[aws-instrumentation]"
# What decided, in the stderr line ("SDK skipped by <source>:") and, with underscores, in the record's source field.
STARTUP_CHECK = "startup check"
CRASH_LOOP_GUARD = "crash-loop guard"

# The operator lists the variables it set. Without the list (older operators), only values that the
# CloudWatch agent operator sets and that nothing but the ADOT distro can use are removed: left behind, they break an
# application's own OpenTelemetry (an unknown distro, configurator, sampler or propagator).
OPERATOR_DEFAULT_ENV = "AWS_OPERATOR_DEFAULT_ENV"
OPERATOR_RESOURCE_ATTRIBUTE_KEYS = "AWS_OPERATOR_RESOURCE_ATTRIBUTE_KEYS"
KNOWN_OPERATOR_VALUES = {
    "OTEL_PYTHON_DISTRO": ("aws_distro",),
    "OTEL_PYTHON_CONFIGURATOR": ("aws_configurator",),
    "OTEL_TRACES_SAMPLER": ("xray",),
    "OTEL_PROPAGATORS": ("tracecontext,baggage,xray", "tracecontext,baggage,b3,xray"),
}
# Removed only together with OTEL_TRACES_SAMPLER=xray, and only when it points at the CloudWatch agent.
SAMPLER_ARGUMENT = "OTEL_TRACES_SAMPLER_ARG"

BUNDLE_ROOT = os.path.dirname(os.path.abspath(__file__))

_snapshot = None


# ---------------------------------------------------------------------------------------------------------------------
# Skip record


def _single_line(value, limit=None):
    value = " ".join(("%s" % (value,)).split())
    if limit is not None and len(value) > limit:
        value = value[: limit - 3] + "..."
    return value


def _field(value):
    value = _single_line(value)
    if not value:
        return '""'
    if any(character in value for character in ' "=\\'):
        return '"%s"' % value.replace("\\", "\\\\").replace('"', '\\"')
    return value


def _program():
    # The program path only, never the arguments: they can carry passwords.
    argv = getattr(sys, "argv", None) or []
    first = argv[0] if argv else ""
    if first in ("", "-c", "-m"):
        return ("%s %s" % (sys.executable or "python", first)).strip()
    try:
        return os.path.abspath(first)
    except Exception:
        return first


def _valid_container_name(name):
    # Kubernetes container names are DNS labels; anything else could escape the results directory.
    return 0 < len(name) <= 253 and name[0] != "." and all(c.isalnum() or c in "-._" for c in name)


def _container_name_from_resource_attributes():
    for item in os.environ.get("OTEL_RESOURCE_ATTRIBUTES", "").split(","):
        key, separator, value = item.partition("=")
        if separator and key.strip() == "k8s.container.name" and _valid_container_name(value.strip()):
            return value.strip()
    return None


MOUNTINFO = "/proc/self/mountinfo"


def _termination_log_source():
    """(container name, run id) from the kubelet's /dev/termination-log mount, or None outside Kubernetes. The kubelet
    mounts it from .../pods/<uid>/containers/<container name>/<id>, with a new random id for every start of the
    container ("to make the path unique for different instances of the same container", makeUID in
    kuberuntime_container.go): every process of one run sees the same id, the next restart a new one. The run id is
    None when the path has no such last part."""
    try:
        with io.open(MOUNTINFO, "r", encoding="utf-8", errors="replace") as mountinfo:
            for line in mountinfo:
                fields = line.split(" ")
                if len(fields) < 5 or fields[4] != "/dev/termination-log":
                    continue
                parts = fields[3].split("/")
                for index in range(2, len(parts) - 1):
                    if parts[index] == "containers" and parts[index - 2] == "pods":
                        if _valid_container_name(parts[index + 1]):
                            run = parts[index + 2] if index + 2 < len(parts) else ""
                            return parts[index + 1], (run if _valid_container_name(run) else None)
    except Exception:
        pass
    return None


def _container_name_from_mountinfo():
    source = _termination_log_source()
    return source[0] if source else None


def _container_name_from_command_line():
    # FNV-1a (32-bit) of the container's first process's command line.
    try:
        with io.open("/proc/1/cmdline", "rb") as cmdline:
            data = bytearray(cmdline.read())
    except Exception:
        return None
    value = 0x811C9DC5
    for byte in data:
        value = ((value ^ byte) * 0x01000193) & 0xFFFFFFFF
    return "cmdline-%08x" % value


def container_name():
    return (
        _container_name_from_resource_attributes()
        or _container_name_from_mountinfo()
        or _container_name_from_command_line()
        or "unknown"
    )


def _record_line(decision, code=None, detail=None, removed_variables=None, source=None):
    fields = [
        ("time", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
        ("layer", LAYER),
        ("pid", os.getpid()),
        ("program", _program()),
        ("language", LANGUAGE),
        ("decision", decision),
    ]
    if source is not None:
        fields.append(("source", source.replace(" ", "_").replace("-", "_")))
    if code is not None:
        fields.append(("reason", code))
    if detail is not None:
        fields.append(("detail", _single_line(detail, DETAIL_MAX_LENGTH)))
    if removed_variables:
        fields.append(("env_removed", ",".join(removed_variables)))
    fields.append(("version", SDK_VERSION))
    return " ".join("%s=%s" % (key, _field(value)) for key, value in fields)


def _record_key(line):
    # The line's program and layer: trimming keeps the newest line of each, so that a frequent short-lived process (an
    # exec probe, a helper script) cannot push the main process's decision out of the file.
    import re  # only when trimming: most processes never pay for it

    fields = {}
    for match in re.finditer(r'(program|layer)=("(?:[^"\\]|\\.)*"|\S*)', line):
        fields[match.group(1)] = match.group(2)
    if "program" not in fields:
        return line
    return (fields["program"], fields.get("layer"))


def _trim(lines):
    newest = {}
    for index, line in enumerate(lines):
        newest[_record_key(line)] = index
    kept = sorted(newest.values())[-RESULTS_KEEP_LINES:]
    return [lines[index] for index in kept]


# The record is best effort: a lock another process holds for longer than this (one stopped in a debugger, a frozen
# cgroup) makes this process skip the write instead of waiting before the application's first line.
LOCK_WAIT_SECONDS = 0.1


def _lock(descriptor, exclusive):
    """Takes the lock without blocking, retrying for LOCK_WAIT_SECONDS. Returns whether the write may go ahead."""
    try:
        import fcntl
    except Exception:
        return True  # no flock on this platform: O_APPEND alone keeps lines whole
    operation = (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB
    deadline = time.time() + LOCK_WAIT_SECONDS
    while True:
        try:
            fcntl.flock(descriptor, operation)
            return True
        except Exception:
            if time.time() >= deadline:
                return False
            time.sleep(0.005)


def _open_record(path, flags):
    """Opens the record file without blocking and without following a link; None unless it is a regular file. A FIFO
    at the path would otherwise block the open until a reader appears."""
    import stat

    flags |= getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_NOFOLLOW", 0)
    descriptor = os.open(path, flags, 0o666)
    try:
        if stat.S_ISREG(os.fstat(descriptor).st_mode):
            return descriptor
    except Exception:
        pass
    os.close(descriptor)
    return None


def _append_record(line, name=None):
    try:
        directory = os.path.join(BUNDLE_ROOT, RESULTS_DIRECTORY_NAME)
        try:
            # Shared by every container the operator injects, which can run as different users: writable by all,
            # like /tmp. It lives in the pod's own emptyDir.
            os.mkdir(directory)
            os.chmod(directory, 0o1777)
        except OSError:
            pass
        path = os.path.join(directory, name or container_name())
        data = (line + "\n").encode("utf-8") if not isinstance(line, bytes) else line + b"\n"
        # Appended in one write with O_APPEND, which the kernel keeps whole when processes start at the same moment.
        # A shared lock lets a trim (below) finish first, so that no line lands in a file being rewritten.
        descriptor = _open_record(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT)
        if descriptor is None:
            return
        try:
            if not _lock(descriptor, exclusive=False):
                return
            os.write(descriptor, data)
        finally:
            os.close(descriptor)
        if os.path.getsize(path) > RESULTS_TRIM_BYTES:
            _trim_file(path)
    except Exception:
        pass


def _trim_file(path):
    # Rewritten in place under an exclusive lock, so that appenders wait and then append to the same file.
    descriptor = _open_record(path, os.O_RDWR)
    if descriptor is None:
        return
    try:
        if not _lock(descriptor, exclusive=True):
            return
        content = b""
        while True:
            chunk = os.read(descriptor, 65536)
            if not chunk:
                break
            content += chunk
        lines = content.decode("utf-8", "replace").splitlines()
        kept = ("\n".join(_trim(lines)) + "\n").encode("utf-8")
        os.lseek(descriptor, 0, os.SEEK_SET)
        os.write(descriptor, kept)
        os.ftruncate(descriptor, len(kept))
    finally:
        os.close(descriptor)


def _write_stderr(line):
    try:
        sys.stderr.write(line + "\n")
        sys.stderr.flush()
    except Exception:
        pass


# ---------------------------------------------------------------------------------------------------------------------
# Operator variables


def _list_variable(name):
    return [item.strip() for item in os.environ.get(name, "").split(",") if item.strip()]


def _remove_resource_attribute_keys(keys):
    value = os.environ.get("OTEL_RESOURCE_ATTRIBUTES")
    if value is None or not keys:
        return False
    kept = [item for item in value.split(",") if item.partition("=")[0].strip() not in keys]
    if len(kept) == len(value.split(",")):
        return False
    if any(item.strip() for item in kept):
        os.environ["OTEL_RESOURCE_ATTRIBUTES"] = ",".join(kept)
    else:
        del os.environ["OTEL_RESOURCE_ATTRIBUTES"]
    return True


def remove_operator_variables():
    """Remove the variables the operator set for our SDK. Returns the names removed or changed."""
    removed = []
    listed = _list_variable(OPERATOR_DEFAULT_ENV)
    if listed:
        for name in listed:
            if name in os.environ and name not in (OPERATOR_DEFAULT_ENV, OPERATOR_RESOURCE_ATTRIBUTE_KEYS):
                del os.environ[name]
                removed.append(name)
        if _remove_resource_attribute_keys(_list_variable(OPERATOR_RESOURCE_ATTRIBUTE_KEYS)):
            removed.append("OTEL_RESOURCE_ATTRIBUTES")
        return removed
    for name in sorted(KNOWN_OPERATOR_VALUES):
        value = os.environ.get(name)
        if value is None or value.strip().replace(" ", "") not in KNOWN_OPERATOR_VALUES[name]:
            continue
        if name == "OTEL_PROPAGATORS" and _application_has_propagators(value):
            # The operator's default value, or the customer's own: the application's OpenTelemetry can load all of
            # them, so it works with the variable and keeps it.
            continue
        del os.environ[name]
        removed.append(name)
    argument = os.environ.get(SAMPLER_ARGUMENT, "")
    if "OTEL_TRACES_SAMPLER" in removed and argument.startswith("endpoint=") and "cloudwatch-agent" in argument:
        del os.environ[SAMPLER_ARGUMENT]
        removed.append(SAMPLER_ARGUMENT)
    return removed


def _application_has_propagators(value):
    """Whether every propagator in ``value`` is an entry point the application can load. Runs after the bundle left
    sys.path, so only the application's distributions are seen. False where importlib.metadata is missing (before
    Python 3.8): left behind, a propagator the application lacks breaks its own OpenTelemetry."""
    try:
        from importlib.metadata import entry_points

        points = entry_points()
        if hasattr(points, "select"):
            group = points.select(group="opentelemetry_propagator")
        else:
            group = points.get("opentelemetry_propagator", [])  # pylint: disable=no-member  # Python 3.8, 3.9
        available = set(point.name for point in group)
        wanted = [name.strip() for name in value.split(",") if name.strip()]
        return bool(wanted) and all(name in available for name in wanted)
    except Exception:
        return False


# ---------------------------------------------------------------------------------------------------------------------
# Hooks


def skip(code, detail, source=STARTUP_CHECK):
    """Report that this process is not instrumented. Returns True once the stderr line is written. ``source`` is what
    decided: the startup check (every check the bootstrap makes) or the crash-loop guard."""
    # Named before the operator's variables go: the container name can come from OTEL_RESOURCE_ATTRIBUTES.
    name = container_name()
    removed = []
    try:
        removed = remove_operator_variables()
    except Exception:
        pass
    _attempt(_forget_bundle_modules)
    _append_record(_record_line("skip", code, detail, removed, source), name)
    _write_stderr(
        "%s SDK skipped by %s: reason=%s detail=%s"
        % (STDERR_PREFIX, source, _field(code), _field(_single_line(detail, DETAIL_MAX_LENGTH)))
    )
    return True


def initialize_succeeded():
    global _snapshot
    _snapshot = None
    _append_record(_record_line("inject"))


def before_initialize():
    """Record the process state initialization starts from, so that a failure can return to it."""
    global _snapshot
    import threading

    logging_state = None
    if "logging" in sys.modules:
        import logging

        root = logging.getLogger()
        logging_state = (list(root.handlers), root.level, logging.getLogRecordFactory(), logging.getLoggerClass())
    _snapshot = {
        "modules": set(sys.modules),
        "path": list(sys.path),
        "meta_path": list(sys.meta_path),
        "path_hooks": list(sys.path_hooks),
        "environ": dict(os.environ),
        "threads": set(threading.enumerate()),
        "logging": logging_state,
        "profile": (sys.getprofile(), sys.gettrace(), threading.getprofile(), threading.gettrace()),
        "excepthooks": (sys.excepthook, threading.excepthook),
        "existing": _existing_instances(),
    }


# What the teardown shuts down or uninstruments, by (module, class).
_INSTRUMENTOR_CLASSES = (("opentelemetry.instrumentation.instrumentor", "BaseInstrumentor"),)
_EXPORTER_CLASSES = (
    ("opentelemetry.sdk.trace.export", "SpanExporter"),
    ("opentelemetry.sdk.metrics.export", "MetricExporter"),
    ("opentelemetry.sdk._logs.export", "LogRecordExporter"),
    ("opentelemetry.sdk._logs.export", "LogExporter"),
)
_PROVIDER_CLASSES = (
    ("opentelemetry.sdk.trace", "TracerProvider"),
    ("opentelemetry.sdk.metrics", "MeterProvider"),
    ("opentelemetry.sdk._logs", "LoggerProvider"),
)
_COMPONENT_CLASSES = (
    ("opentelemetry.sdk.trace", "SpanProcessor"),
    ("opentelemetry.sdk.metrics.export", "MetricReader"),
    ("opentelemetry.sdk._logs", "LogRecordProcessor"),
)


def _existing_instances():
    """ids of the objects the teardown would act on that exist before initialization: they are not ours (something
    that ran before the bootstrap, such as a .pth file, created them). Nothing to look for, and no gc scan, unless one
    of their classes is already imported, which is the rare case."""
    classes = _classes(*(_INSTRUMENTOR_CLASSES + _EXPORTER_CLASSES + _PROVIDER_CLASSES + _COMPONENT_CLASSES))
    if not classes:
        return set()
    try:
        import gc

        return set(id(instance) for instance in gc.get_objects() if _is_instance(instance, classes))
    except Exception:
        return set()


def initialize_failed():
    """Undo everything initialization started: patches, providers, threads, hooks, modules, path and environment."""
    global _snapshot
    _guard_not_attempted()
    snapshot, _snapshot = _snapshot, None
    if snapshot is None:
        return
    try:
        import logging
    except Exception:
        return
    previous_disable = logging.root.manager.disable
    # The SDK logs every shutdown step; none of that is the application's.
    logging.disable(logging.CRITICAL)
    try:
        _teardown(snapshot)
    except Exception:
        pass
    finally:
        logging.disable(previous_disable)


# ---------------------------------------------------------------------------------------------------------------------
# Crash-loop guard. When the SDK breaks an application, it breaks it on every start, and Kubernetes restarts the
# container in place, so it crash-loops until someone steps in. The guard stops loading the SDK in a container whose
# runs keep ending soon after the SDK starts, and gives it back if the application fails without it too.
#
# Opt-in (GUARD_FLAG=true), and only inside Kubernetes: the decision needs the run id of the kubelet's
# termination-log mount, and the pod's emptyDir (this directory), which survives container restarts and is cleared
# when the pod is replaced. Per container, .guard/<container> holds the state of the latest run that asked the guard:
#
#   run=<id> mode=<inject|skip|restored> failures=<n> attempted=<0|1> since=<epoch seconds>
#
# attempted=1 is written right before the SDK starts (the "starting" marker); .guard/<container>.<run>.healthy is
# written GUARD_HEALTHY_SECONDS later by a timer in any process of the run that is still alive. A failure is a run that
# was attempted but never healthy: it ended while the SDK was starting or soon after, whatever the cause.
#
#   mode      previous run                    decision
#   inject    healthy                         inject; failures reset
#   inject    failure, failures < 2           inject
#   inject    failure, failures reach 2       skip
#   skip      healthy                         keep skipping for the rest of this pod's life
#   skip      ended early without the SDK     restore (the SDK was not the cause); the guard stays off in this pod
#   restored  any                             inject
#
# The first process of a run decides (it creates .guard/<container>.<run>.run atomically); later processes of the run
# follow its decision. Every error turns the guard off for the process, and the SDK loads as before: a broken guard
# never blocks the application.

GUARD_FLAG = "OTEL_AWS_INSTRUMENTATION_GUARD_ENABLED"
GUARD_DIRECTORY_NAME = ".guard"
GUARD_HEALTHY_SECONDS = 100
GUARD_FAILURES_TO_SKIP = 2
# How long a later process of a run waits for the first one's decision before it loads the SDK as usual.
GUARD_WAIT_SECONDS = 0.2
GUARD_REASON = "repeated_failures"
GUARD_SKIP_DETAIL = (
    "the previous %d runs of this container ended within %d s of the SDK starting; the SDK stays off in this pod"
    " (a new pod tries again)"
)
GUARD_RESTORE_DETAIL = (
    "the run without the SDK also ended within %d s, so the SDK is not the cause; it is loaded again and the guard"
    " stays off in this pod"
)

_guard = None


def _guard_enabled():
    return os.environ.get(GUARD_FLAG, "").strip().lower() == "true"


def _guard_directory():
    directory = os.path.join(BUNDLE_ROOT, GUARD_DIRECTORY_NAME)
    try:
        # Shared by every container the operator injects, which can run as different users, like .results.
        os.mkdir(directory)
        os.chmod(directory, 0o1777)
    except OSError:
        pass
    return directory


def _read_guard_state(path):
    """The state fields, or {} for a missing, unreadable or garbled file (treated as no history: the SDK loads)."""
    state = {}
    try:
        descriptor = _open_record(path, os.O_RDONLY)
        if descriptor is None:
            return {}
        try:
            content = os.read(descriptor, 4096).decode("utf-8", "replace")
        finally:
            os.close(descriptor)
        for item in content.split():
            key, separator, value = item.partition("=")
            if separator:
                state[key] = value
        if state.get("mode") not in ("inject", "skip", "restored"):
            return {}
        state["failures"] = int(state.get("failures", "0"))
        state["since"] = float(state.get("since", "0"))
    except Exception:
        return {}
    return state


def _write_guard_state(path, state):
    # Written to a temporary file and renamed over the state, so that a process killed mid-write leaves the old or the
    # new state, never a torn one.
    temporary = "%s.%d.tmp" % (path, os.getpid())
    content = "run=%s mode=%s failures=%d attempted=%s since=%.3f\n" % (
        state["run"],
        state["mode"],
        state["failures"],
        state["attempted"],
        state["since"],
    )
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0), 0o666)
    try:
        os.write(descriptor, content.encode("utf-8"))
    finally:
        os.close(descriptor)
    os.rename(temporary, path)


def _healthy_marker(directory, name, run):
    return os.path.join(directory, "%s.%s.healthy" % (name, run))


def _claim_run(directory, name, run):
    """True for the first process of this run, which decides; False for the later ones, which follow."""
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        os.close(os.open(os.path.join(directory, "%s.%s.run" % (name, run)), flags, 0o666))
        return True
    except OSError as error:
        import errno

        if error.errno == errno.EEXIST:
            return False
        raise


def _decide(directory, name, run, now):
    """The first process of a run: judge the previous run, write this run's state, and report a restore."""
    path = os.path.join(directory, name)
    previous = _read_guard_state(path)
    mode = previous.get("mode", "inject")
    failures = previous.get("failures", 0)
    previous_run = previous.get("run")
    if previous_run and previous_run != run:
        healthy = os.path.exists(_healthy_marker(directory, name, previous_run))
        if mode == "inject":
            if healthy:
                failures = 0
            elif previous.get("attempted") == "1":
                failures += 1
            if failures >= GUARD_FAILURES_TO_SKIP:
                mode = "skip"
        elif mode == "skip" and not healthy:
            mode = "restored"
            _report_restore()
    state = {
        "run": run,
        "mode": mode,
        "failures": failures,
        "attempted": "0" if mode == "skip" else "1",
        "since": now,
    }
    _write_guard_state(path, state)
    _remove_other_runs(directory, name, run)
    return state


def _remove_other_runs(directory, name, run):
    # The previous run's markers were read above; nothing reads older ones.
    try:
        for entry in os.listdir(directory):
            if entry.startswith(name + ".") and entry.split(".")[-1] in ("run", "healthy"):
                if entry not in ("%s.%s.run" % (name, run), "%s.%s.healthy" % (name, run)):
                    os.remove(os.path.join(directory, entry))
    except Exception:
        pass


def _follow(directory, name, run):
    """A later process of a run: the first process's decision, or None if it does not appear in time."""
    path = os.path.join(directory, name)
    deadline = time.time() + GUARD_WAIT_SECONDS
    while True:
        state = _read_guard_state(path)
        if state.get("run") == run:
            return state
        if time.time() >= deadline:
            return None
        time.sleep(0.01)


def _report_restore():
    detail = GUARD_RESTORE_DETAIL % GUARD_HEALTHY_SECONDS
    _append_record(_record_line("inject", GUARD_REASON, detail, None, CRASH_LOOP_GUARD))
    _write_stderr(
        "%s SDK restored by %s: reason=%s detail=%s"
        % (STDERR_PREFIX, CRASH_LOOP_GUARD, GUARD_REASON, _field(_single_line(detail, DETAIL_MAX_LENGTH)))
    )


def _start_healthy_timer(directory, name, run, since):
    import threading

    def mark_healthy():
        try:
            os.close(os.open(_healthy_marker(directory, name, run), os.O_WRONLY | os.O_CREAT, 0o666))
        except Exception:
            pass

    timer = threading.Timer(max(0.0, since + GUARD_HEALTHY_SECONDS - time.time()), mark_healthy)
    timer.daemon = True
    timer.name = "aws-instrumentation-guard"
    timer.start()
    return timer


def guard_decision():
    """Called by the bootstrap right before the SDK starts, after every startup check passed. Returns the detail of a
    skip, or None to load the SDK."""
    global _guard
    _guard = None
    try:
        if not _guard_enabled():
            return None
        source = _termination_log_source()
        if source is None or source[1] is None:
            return None
        # The kubelet's container name, not container_name(): customers can set k8s.container.name to the same value on
        # several containers, which would then share one state and count each other's runs.
        name, run = source
        directory = _guard_directory()
        now = time.time()
        if _claim_run(directory, name, run):
            state = _decide(directory, name, run, now)
        else:
            state = _follow(directory, name, run)
        if state is None:
            return None
        _guard = {"directory": directory, "name": name, "state": state}
        _guard["timer"] = _start_healthy_timer(directory, name, run, state["since"])
        if state["mode"] == "skip":
            return GUARD_SKIP_DETAIL % (GUARD_FAILURES_TO_SKIP, GUARD_HEALTHY_SECONDS)
    except Exception:
        _guard = None
    return None


def _guard_not_attempted():
    # The SDK raised while starting and the teardown undid it: the application runs on without the SDK, so the way this
    # run ends says nothing about the SDK, and nothing of ours may stay behind in it, the guard's timer included.
    global _guard
    guard, _guard = _guard, None
    if guard is None or guard["state"]["mode"] == "skip":
        return
    try:
        guard["timer"].cancel()
        guard["timer"].join(1)
    except Exception:
        pass
    try:
        path = os.path.join(guard["directory"], guard["name"])
        state = _read_guard_state(path)
        if state.get("run") == guard["state"]["run"]:
            state["attempted"] = "0"
            _write_guard_state(path, state)
    except Exception:
        pass


# ---------------------------------------------------------------------------------------------------------------------
# Teardown. Runs only behind the bootstrap's version gate, after initialization raised and before the bootstrap
# removes the bundle from sys.path and PYTHONPATH. Every step is attempted on its own; nothing new is imported from
# the bundle.


def _inside(path, directory):
    path = os.path.normpath(os.path.abspath(path))
    directory = os.path.normpath(directory)
    return path == directory or path.startswith(directory + os.sep)


def _loaded(module_name, attribute):
    module = sys.modules.get(module_name)
    return getattr(module, attribute, None) if module is not None else None


def _classes(*names):
    classes = []
    for module_name, attribute in names:
        cls = _loaded(module_name, attribute)
        if isinstance(cls, type):
            classes.append(cls)
    return tuple(classes)


def _is_instance(instance, classes):
    # isinstance looks __class__ up on the instance, which an object can make raise; one such object in the heap must
    # not end the loop that looks at the others.
    try:
        return isinstance(instance, classes)
    except Exception:
        return False


def _attempt(function, *args):
    try:
        function(*args)
    except Exception:
        pass


def _call(instance, method):
    # Looked up inside the try: a missing method must not end the loop it is called from.
    try:
        getattr(instance, method)()
    except Exception:
        pass


def _loaded_from_bundle(module):
    try:
        namespace = vars(module)
    except Exception:
        return False
    locations = []
    if namespace.get("__file__"):
        locations.append(namespace["__file__"])
    else:
        locations.extend(list(namespace.get("__path__") or []))
    return bool(locations) and all(_inside(location, BUNDLE_ROOT) for location in locations)


def _being_imported(name, module):
    # The module running this (sitecustomize, from the bundle) is still being imported: removing it from sys.modules
    # would make its own import fail, on every interpreter.
    spec = getattr(module, "__spec__", None)
    return name in ("sitecustomize", "usercustomize") or bool(getattr(spec, "_initializing", False))


def _forget_bundle_modules():
    # The bootstrap's own checks import from the bundle (its dependency-conflict check uses the bundle's packaging
    # library). Once the bundle is off sys.path, the application must import its own copies, or none. What a teardown
    # kept (see _modules_to_keep) stays.
    names = [
        name
        for name, module in list(sys.modules.items())
        if name not in _kept_modules and not _being_imported(name, module) and _loaded_from_bundle(module)
    ]
    for name in names:
        sys.modules.pop(name, None)


def _new_modules(snapshot):
    """Modules first imported during initialization that belong to our SDK: OpenTelemetry and ADOT by name
    (namespace packages have no file to judge by), and anything else loaded from the bundle (such as its urllib3)."""
    names = []
    for name, module in list(sys.modules.items()):
        if name in snapshot["modules"]:
            continue
        if (
            name.split(".")[0] == "opentelemetry"
            or name == "amazon.opentelemetry"
            or name.startswith("amazon.opentelemetry.")
        ):
            names.append(name)
        elif _loaded_from_bundle(module):
            names.append(name)
    return names


# The modules the teardown kept, which _forget_bundle_modules leaves too.
_kept_modules = set()


def _protobuf_generated(module):
    # Generated protobuf code (a *_pb2 module): its DESCRIPTOR is a FileDescriptor, of whichever protobuf backend.
    try:
        descriptor_class = type(vars(module).get("DESCRIPTOR"))
        return descriptor_class.__name__ == "FileDescriptor" and descriptor_class.__module__.split(".")[0] == "google"
    except Exception:
        return False


def _modules_to_keep(names):
    """Of the modules the teardown would remove, those it keeps: generated protobuf code loaded on the application's
    protobuf, and the packages above it. Our SDK shares the application's protobuf, so its .proto files (those of our
    opentelemetry-proto) are registered in that protobuf's descriptor pool, which cannot forget a file. Removed, they
    would make the application's own copy of the same files (which its own OTLP exporter installs) a duplicate that
    protobuf refuses. Kept, ours are what the application imports, as after an ordinary start. On our own protobuf
    (the bundle's copy, which the teardown removes with its pool), nothing is kept."""
    protobuf = sys.modules.get("google.protobuf")
    if protobuf is None or _loaded_from_bundle(protobuf):
        return set()
    kept = set()
    for name in names:
        if _protobuf_generated(sys.modules.get(name)):
            parts = name.split(".")
            kept.update(".".join(parts[:end]) for end in range(1, len(parts) + 1))
    return kept.intersection(names)


class _PathWithoutBundle:
    """The search path of a namespace package the teardown kept (opentelemetry, above our generated protobuf code)
    without the bundle's directories, recomputed on every lookup like the path it wraps: the application's own modules
    in that namespace come from its own directories."""

    def __init__(self, path):
        self._path = path

    def _entries(self):
        return [entry for entry in self._path if not _inside(entry, BUNDLE_ROOT)]

    def __iter__(self):
        return iter(self._entries())

    def __len__(self):
        return len(self._entries())

    def __getitem__(self, index):
        return self._entries()[index]

    def __contains__(self, item):
        return item in self._entries()

    def __repr__(self):
        return "_PathWithoutBundle(%r)" % (self._entries(),)


def _detach_kept_packages(kept, removed):
    # A kept package must not lead to a removed module: its attribute for one goes (an application's "import
    # opentelemetry.trace" sets it again to its own), and a kept namespace package stops searching the bundle.
    for name in removed:
        parent, _, child = name.rpartition(".")
        package = sys.modules.get(parent) if parent in kept else None
        if package is not None and getattr(package, child, None) is sys.modules.get(name):
            _attempt(delattr, package, child)
    for name in kept:
        package = sys.modules.get(name)
        if package is not None and getattr(package, "__file__", None) is None and hasattr(package, "__path__"):
            _attempt(setattr, package, "__path__", _PathWithoutBundle(package.__path__))


def _uninstrument(objects):
    base = _classes(*_INSTRUMENTOR_CLASSES)
    for instrumentor in objects:
        try:
            instrumented = bool(base) and _is_instance(instrumentor, base)
            instrumented = instrumented and getattr(instrumentor, "_is_instrumented_by_opentelemetry", False)
        except Exception:
            continue
        if instrumented:
            _call(instrumentor, "uninstrument")


def _shutdown_instances(objects, classes):
    for instance in objects:
        if classes and _is_instance(instance, classes):
            _call(instance, "shutdown")


def _inert_after_fork(objects):
    # The SDK restarts the worker of every batch processor and metric reader in a forked child, shut down or not, and
    # a restarted reader exports once more (into an exporter that is shut down, which logs a warning in every
    # worker). Their fork handlers cannot be removed; the thread they start looks its target up on the instance.
    readers = _classes(("opentelemetry.sdk.metrics.export", "MetricReader"))
    processors = _classes(("opentelemetry.sdk._shared_internal", "BatchProcessor"))
    for instance in objects:
        try:
            if readers and _is_instance(instance, readers) and hasattr(instance, "_ticker"):
                _attempt(setattr, instance, "_ticker", lambda: None)
            elif processors and _is_instance(instance, processors) and hasattr(instance, "worker"):
                _attempt(setattr, instance, "worker", lambda: None)
        except Exception:
            continue


def _shutdown_service_events():
    module_name = "amazon.opentelemetry.distro.serviceevents.serviceevents_instrumentation"
    instance = _loaded(module_name, "_serviceevents_instance")
    if instance is not None:
        _call(instance, "shutdown")
        # Its fork handler cannot be unregistered and restarts every collector in a forked worker.
        _attempt(setattr, instance, "collectors", [])


def _shutdown_dynamic_instrumentation(objects):
    # Dynamic Instrumentation polls the agent from its own threads, which no OpenTelemetry shutdown reaches.
    debugger = sys.modules.get("amazon.opentelemetry.distro.debugger.debugger")
    if debugger is not None and hasattr(debugger, "cleanup_debugger"):
        _attempt(debugger.cleanup_debugger)
    # cleanup_debugger stops the configuration pollers but not the status reporters.
    classes = _classes(
        ("amazon.opentelemetry.distro.debugger._status_reporter", "StatusReporter"),
        ("amazon.opentelemetry.distro.debugger._status_reporter", "BackgroundStatusReporter"),
    )
    for instance in objects:
        if classes and _is_instance(instance, classes):
            _call(instance, "stop")


def _disable_fork_reinitialization():
    # The Dynamic Instrumentation fork handler re-initializes the debugger in every forked worker; os.register_at_fork
    # has no way to remove it, so the function it calls is replaced instead.
    debugger = sys.modules.get("amazon.opentelemetry.distro.debugger.debugger")
    if debugger is not None:
        _attempt(setattr, debugger, "initialize_debugger", lambda *args, **kwargs: False)
    import logging

    for name in list(logging.Logger.manager.loggerDict):
        if name == "amazon.opentelemetry" or name.startswith("amazon.opentelemetry."):
            logger = logging.Logger.manager.loggerDict[name]
            if isinstance(logger, logging.Logger):
                logger.disabled = True


def _stop_timers(snapshot, module_names):
    import threading

    class _InertTimer(threading.Timer):
        def start(self):
            pass

    # A poller that is running right now schedules its next Timer when it returns; our modules get one that never
    # starts. Then every Timer started during initialization is cancelled.
    for name in module_names:
        namespace = getattr(sys.modules.get(name), "__dict__", None)
        if namespace is not None and namespace.get("Timer") is threading.Timer:
            namespace["Timer"] = _InertTimer
    for thread in threading.enumerate():
        if thread not in snapshot["threads"] and isinstance(thread, threading.Timer):
            _call(thread, "cancel")


def _join_new_threads(snapshot, budget_seconds=2.0):
    # Everything above stops its threads, but some only notice on their next wake-up. Waiting for them (within a
    # budget, for one stuck in a network call) means the application starts, and forks its workers, single-threaded.
    import threading

    deadline = time.time() + budget_seconds
    for thread in threading.enumerate():
        if thread in snapshot["threads"] or thread is threading.current_thread():
            continue
        remaining = deadline - time.time()
        if remaining <= 0:
            break
        _attempt(thread.join, remaining)


# The teardown undoes what our SDK changed during initialization, and only that: a library of the application's that
# initialization imported (instrumentations import the libraries they instrument) can change the same process-wide
# state when it is imported, and its modules stay imported, so its changes must stay too. A change is ours when what
# it installs is defined in a module the teardown removes or one loaded from the bundle (see _ours).

# Variables the ADOT distro sets during initialization whose names do not start with OTEL_. Every variable it sets must
# be OTEL_* or listed here (tests/test_adot_hooks.py checks the distro's source).
OUR_OTHER_VARIABLES = ("IS_WSGI_MASTER_PROCESS_ALREADY_SEEN", "CREWAI_DISABLE_TELEMETRY")


def _restore_logging(snapshot, module_names):
    import logging

    root = logging.getLogger()
    handlers, level, factory, logger_class = snapshot["logging"] or (
        [],
        logging.WARNING,
        logging.LogRecord,
        logging.Logger,
    )
    for handler in list(root.handlers):
        if handler not in handlers and _ours(handler, module_names):
            root.removeHandler(handler)
            _call(handler, "close")
    # The configurator's level: a library that sets the root level when it is imported is rare enough not to tell.
    root.setLevel(level)
    if logging.getLogRecordFactory() is not factory and _ours(logging.getLogRecordFactory(), module_names):
        logging.setLogRecordFactory(factory)
    if logging.getLoggerClass() is not logger_class and _ours(logging.getLoggerClass(), module_names):
        logging.setLoggerClass(logger_class)


def _ours(hook, module_names):
    """Whether something installed during initialization (an import hook, logging handler, record factory, exception
    or trace hook) belongs to our SDK: defined by a module the teardown removes or loaded from the bundle. A library
    of the application's that initialization imported (six, through botocore) installs its own; its modules stay, so
    what it installed must too."""
    try:
        owner = hook.__module__ if isinstance(hook, type) else getattr(hook, "__module__", None)
        if owner is None:
            owner = type(hook).__module__
    except Exception:
        return False
    return owner in module_names or _loaded_from_bundle(sys.modules.get(owner))


def _restored_hooks(current, before, module_names):
    """The hooks in ``before``, in their order, plus those added since that are not ours."""
    added = [hook for hook in current if not any(hook is old for old in before) and not _ours(hook, module_names)]
    return list(before) + added


def _restored_path(current, before):
    """sys.path without the entries our SDK added: the bundle's, and the working directory the distro puts first.
    Entries other code added stay where they are; any of before that went missing comes back at the end."""
    working_directory = os.getcwd()

    def ours(entry):
        return entry not in before and (_inside(entry, BUNDLE_ROOT) or entry == working_directory)

    path = [entry for entry in current if not ours(entry)]
    return path + [entry for entry in before if entry not in path]


def _restore_hook(current, before, module_names, setter):
    if current is not before and _ours(current, module_names):
        setter(before)


def _restore_interpreter(snapshot, module_names=()):
    import threading

    module_names = set(module_names)
    sys.path[:] = _restored_path(sys.path, snapshot["path"])
    sys.meta_path[:] = _restored_hooks(sys.meta_path, snapshot["meta_path"], module_names)
    sys.path_hooks[:] = _restored_hooks(sys.path_hooks, snapshot["path_hooks"], module_names)
    for entry in list(sys.path_importer_cache):
        if entry not in sys.path or _inside(entry, BUNDLE_ROOT):
            sys.path_importer_cache.pop(entry, None)
    profile, trace, thread_profile, thread_trace = snapshot["profile"]
    _restore_hook(sys.getprofile(), profile, module_names, sys.setprofile)
    _restore_hook(sys.gettrace(), trace, module_names, sys.settrace)
    _restore_hook(threading.getprofile(), thread_profile, module_names, threading.setprofile)
    _restore_hook(threading.gettrace(), thread_trace, module_names, threading.settrace)
    excepthook, thread_excepthook = snapshot["excepthooks"]
    _restore_hook(sys.excepthook, excepthook, module_names, lambda hook: setattr(sys, "excepthook", hook))
    _restore_hook(
        threading.excepthook, thread_excepthook, module_names, lambda hook: setattr(threading, "excepthook", hook)
    )


def _our_variable(name):
    return name.startswith("OTEL_") or name in OUR_OTHER_VARIABLES


def _restore_environ(snapshot):
    """The variables our SDK set or changed during initialization, back to what they were; other variables a library
    set while initialization imported it stay."""
    environ = snapshot["environ"]
    for name in list(os.environ):
        if name not in environ and _our_variable(name):
            del os.environ[name]
    for name, value in environ.items():
        if os.environ.get(name) != value and _our_variable(name):
            os.environ[name] = value


def _remove_modules(names):
    for name in names:
        sys.modules.pop(name, None)


def _teardown(snapshot):
    import gc

    existing = snapshot.get("existing") or set()
    objects = [instance for instance in gc.get_objects() if id(instance) not in existing]
    try:
        # 1. Instrumentation patches, so that the application's libraries are its own again.
        _attempt(_uninstrument, objects)
        # 2. Exporters first, so that nothing the shutdowns below flush leaves the process.
        _attempt(_shutdown_instances, objects, _classes(*_EXPORTER_CLASSES))
        _attempt(_shutdown_service_events)
        _attempt(_shutdown_dynamic_instrumentation, objects)
        # 3. Providers, then any processor or reader no provider owns (Application Signals and ServiceEvents keep
        #    private ones the global getters cannot reach).
        _attempt(_shutdown_instances, objects, _classes(*_PROVIDER_CLASSES))
        _attempt(_shutdown_instances, objects, _classes(*_COMPONENT_CLASSES))
        _attempt(_inert_after_fork, objects)
    finally:
        del objects
    module_names = _new_modules(snapshot)
    # 4. Threads and hooks that outlive a shutdown.
    _attempt(_stop_timers, snapshot, module_names)
    _attempt(_disable_fork_reinitialization)
    _attempt(_join_new_threads, snapshot)
    # 5. Process-wide state, back to what it was before initialization.
    _attempt(_restore_logging, snapshot, set(module_names))
    _attempt(_restore_interpreter, snapshot, module_names)
    _attempt(_restore_environ, snapshot)
    # 6. Our modules, so that the application imports its own copies (or none), except generated protobuf code the
    # application's protobuf cannot forget (see _modules_to_keep). Decided first, then removed. Decided again now: the
    # threads joined above can have imported more of ours while they finished.
    try:
        names = _new_modules(snapshot)
        kept = _modules_to_keep(names)
        removed = [name for name in names if name not in kept]
        _detach_kept_packages(kept, removed)
        _kept_modules.update(kept)
    except Exception:
        removed = _new_modules(snapshot)
    _attempt(_remove_modules, removed)
    try:
        import importlib

        importlib.invalidate_caches()
    except Exception:
        pass
