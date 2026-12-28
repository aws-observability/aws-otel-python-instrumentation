# Auto-instrumentation bootstrap for the operator image

The ADOT Python image the CloudWatch agent operator injects decides, in every Python process it reaches, whether
auto-instrumentation can start. When it cannot (for example on a Python older than the payload supports), it removes
itself from `sys.path` and `PYTHONPATH` and the application starts with its own packages, without telemetry, instead of
crashing on the payload's.

That decision is made by the [OpenTelemetry Packaging](https://github.com/open-telemetry/opentelemetry-packaging)
Python bootstrap (`packaging/common/python/sitecustomize.py`), vendored here unchanged and patched for the ADOT payload,
so that we track upstream instead of maintaining our own.

## Files

| File | Purpose |
|---|---|
| `UPSTREAM` | Upstream commit and SHA-256 of the vendored file, and the Python versions the payload supports |
| `vendor/sitecustomize.py`, `vendor/NOTICE` | The upstream file and its repository's NOTICE, unchanged |
| `patches/*.patch` | ADOT changes to the upstream file, applied in order |
| `adot_sitecustomize.py` | Entry point the operator's `PYTHONPATH` loads; runs the bootstrap |
| `adot_hooks.py` | What patch 0005 calls: the skip record, and the teardown after a failed initialization |
| `build.sh` | Installs all of this into a payload and runs `private_copies.py`; called by the root `Dockerfile`. The installed bootstrap starts with a header naming the upstream commit and the patches applied |
| `private_copies.py` | Gives the SDK private copies of its general libraries and moves the originals to `deps/` ([Layout](#layout)) |
| `tests/` | Tests for `build.sh`, the patched bootstrap, and the entry point |

## Layout

Python loads one module per name in a process, so a library the payload ships and the application also ships could
only be loaded once: either the application ran on our version (every payload package came first, which broke
applications that pin urllib3 1.26), or our SDK ran on the application's (which gave our TLS connections the
application's certifi bundle, and turned the SDK off on an old typing_extensions). `build.sh` separates the payload
`pip install --target` produces, by each distribution's `RECORD`, so that each side runs on its own versions:

- The **OpenTelemetry group** (`opentelemetry-*` and `aws-opentelemetry-distro`) stays at the payload root, which the
  operator puts on `PYTHONPATH` ahead of the application's site-packages. The SDK needs the API version it was built
  with, and the API promises backward compatibility, so the application's own OpenTelemetry code runs on ours.
- **General libraries** (urllib3, requests, certifi, wrapt, typing_extensions, ...) get a private copy in
  `<payload>/_adot_private/` (`private_copies.py`). Every Python file at the payload root, the bootstrap, and the copies
  themselves import `_adot_private.<name>` instead of `<name>`, so our SDK always runs on the versions it was built and
  tested with. Where an instrumentation imports the library it instruments (the requests instrumentation's
  `import requests`), the import stays public: it must patch the application's copy. The copies have no `.dist-info`,
  so `importlib.metadata` and the instrumentations' version checks see only the application's distributions.
- The **original distributions** move, unmodified, to `<payload>/deps/`, which the bootstrap puts at the end of
  `sys.path`, behind the application's site-packages (patch 0006). An application that ships a library keeps its own
  version; one that imports a library it never installed gets ours, as it always has. Their `.dist-info` carry the
  private copies' versions too.
- **psutil, protobuf and googleapis-common-protos** are only in `deps/`: our SDK uses the application's copy when it has
  one, and ours otherwise. Their compiled modules cannot be copied under another name (below), and our SDK works on
  every version an application can run that the dependency check lets through:
  - psutil: only the system metrics instrumentation uses it, which checks the version it supports and otherwise turns
    itself off.
  - protobuf, and googleapis-common-protos in the same `google` namespace: our SDK exports correctly, on the compiled
    backend, on protobuf 4.21 and later (5 and later on Python 3.14). `all-dependencies.txt` lists that minimum, so an
    older protobuf is skipped with reason `dependency_conflict`. protobuf 3.x is unsupported upstream; 3.19 and older
    lack what OpenTelemetry's generated code imports, and 3.20 has no compiled backend on Python 3.11 and later.
    protobuf 4.x does not run on Python 3.14, for the application either.

A top-level entry both an OpenTelemetry and a general distribution install fails the build.

The import rewrite sees only import statements. `private_copies.py` also carries hand fixes for code that names these
libraries in strings (certifi finding `cacert.pem`, requests aliasing `requests.packages`, the distro's check for
Dynamic Instrumentation's `bytecode`), and checks the result: a hand fix that no longer
applies exactly, an import or string module reference left naming a general library, or a compiled module it cannot
handle fails the build, so that a dependency update cannot change behavior silently.

Compiled modules name their package in C, so they cannot simply be copied under another name. Those with a pure-Python
version next to them (wrapt, charset_normalizer, PyYAML) are dropped from the private copies; pure Python is what these
libraries already run on every Python the payload's binaries were not built for. A library whose compiled module has
no pure-Python version is shared with the application instead (`SHARED_WITH_APPLICATION`); any other compiled module
fails the build.

`deps/` is placed at the end of `sys.path` once, at startup. A directory the application adds after that
(`site.addsitedir`, `sys.path.append`) comes after it, so for that directory our copies in `deps/` still come first, as
every payload package did before.

## How it runs

The operator sets `PYTHONPATH=<payload>/opentelemetry/instrumentation/auto_instrumentation:<customer entries>:<payload>`.

1. Python imports `<payload>/opentelemetry/instrumentation/auto_instrumentation/sitecustomize.py`, which is
   `adot_sitecustomize.py`. It replaces upstream's, which only calls `initialize()`, and keeps ours ahead of any
   `sitecustomize` the customer has on `PYTHONPATH`.
2. It runs `<payload>/_otel_packaging_sitecustomize.py`, the patched upstream bootstrap. The file is not named
   `sitecustomize.py`: upstream `initialize()` stops child processes it starts from re-running auto-instrumentation by
   removing the `auto_instrumentation` directory from `PYTHONPATH`, which only works if no other `sitecustomize.py` is
   on it. The shim executes it under the module name `_otel_packaging_sitecustomize`, so upstream code must not rely
   on running as `__main__`: an `if __name__ == "__main__":` block would not run. The upstream file has none today, and
   the tests check that the bootstrap's top-level code runs (it initializes on a supported Python).
3. The bootstrap checks the Python version, the OTLP protocol, and the payload's OpenTelemetry distributions
   (`<payload>/cp3<minor>/all-dependencies.txt`), puts `<payload>/deps` at the end of `sys.path` (patch 0006), pins the
   `opentelemetry` namespace, then calls `initialize(swallow_exceptions=False)`, which loads the ADOT
   distro. On a failed check or an initialization error it removes the payload from `sys.path` and `PYTHONPATH` and
   clears `PYTHON_AUTO_INSTRUMENTATION_AGENT_PATH_PREFIX`. Through patch 0005 it then calls `<payload>/_adot_hooks.py`
   (`adot_hooks.py`), which:
   - after an initialization error, first undoes everything initialization started (see [Teardown](#teardown));
   - removes the variables the operator set for our SDK, and forgets every module loaded from the payload;
   - writes the [skip record](#skip-record) and one line to stderr.
4. When the bootstrap deactivates, `adot_sitecustomize.py` also removes every other payload directory from `sys.path` and
   `PYTHONPATH`: its own, which only the operator adds, and `cp3<minor>`, which the bootstrap inserts.

`all-dependencies.txt` lists only the payload's OpenTelemetry distributions. The SDK pins the exact API version it was
built with, so these must be the payload's copies; a different version earlier on `sys.path` (for example from the
customer's `PYTHONPATH`) deactivates auto-instrumentation instead of letting it start half-broken. General libraries
are not listed: the SDK uses its private copies, so the application's versions do not change which applications are
instrumented. The exception is protobuf, which the SDK shares with the application: the oldest version it runs on is
listed (`protobuf>=4.21`, and `protobuf>=5` on Python 3.14), so that an older one is skipped with a reason that names it
(`dependency conflicts: protobuf (requires >=4.21, found 3.20.3)`) instead of failing initialization.

## Patches

| Patch | Change | Why |
|---|---|---|
| `0001` | The double-instrumentation check never deactivates; it reports at debug level (`OTEL_INJECTOR_LOG_LEVEL=debug`) | Applications commonly depend on OpenTelemetry packages without instrumenting themselves; Apache Airflow depends on `opentelemetry-exporter-otlp` |
| `0002` | The payload goes back to its position on `sys.path` instead of the end | The OpenTelemetry group must stay ahead of the application's `site-packages`: an application that brings `opentelemetry-api` (fastapi, anthropic, google-cloud libraries do) would otherwise give our SDK an API version it does not support. General libraries are private copies, with the originals behind them through patch 0006 |
| `0003` | `OTEL_{TRACES,METRICS,LOGS}_EXPORTER` are not set | Upstream selects its own vendored exporters, which the ADOT payload does not contain; the ADOT distro sets its own defaults |
| `0004` | The skip warning names the program (`argv[0]`), not the whole command line | Arguments can carry secrets (`--db-password …`), and the warning goes to stderr, from where it is usually collected into the application's logs |
| `0005` | Every skip names a reason code and goes through `_adot_hooks.py`; initialization is bracketed by hooks | The skip record and teardown below |
| `0006` | `<site>/deps`, the original general libraries, goes at the end of `sys.path`; the `opentelemetry` namespace's `__path__` keeps the directories it has before initialization first, and searches the ones added to `sys.path` later after them | [Layout](#layout). A namespace package's path is recomputed when `sys.path` changes, so an application that moves its own site-packages forward after startup would get the OpenTelemetry modules not imported yet from its own copies. Directories added later are still searched: Python adds the script's directory only after `sitecustomize` ran, and an application can ship `opentelemetry` packages there |

Each patch is a candidate for an upstream option; drop it here once upstream has one.

## Skip record

Every Python process the operator reaches records its decision in `<payload>/.results/<container name>`, one line per
process, appended in a single `O_APPEND` write so that processes starting together lose no line. Once the file passes
about 100 lines it is trimmed, under a lock, to the newest line per program and layer (at most 50), so that a frequent
short-lived process such as an exec probe cannot push the main process's decision out. The record is best effort and
never blocks startup: the file is opened without blocking and only if it is a regular file (a FIFO would block the
open), and a lock another process keeps for more than 0.1 seconds makes this process skip its line. The OTel Injector writes the
same lines with `layer=injector` and follows the same rules; a reader takes the last line for a pid as the final
decision. `.results` is created writable by every user (mode 1777), because every injected container shares the
emptyDir and can run as a different user. Writing is best effort: a record that cannot be written changes nothing.

```
time=2026-11-24T21:59:44Z layer=sdk pid=1 program=/app/app.py language=python decision=skip source=startup_check reason=python_version_unsupported detail="unsupported Python version: 3.9.25 ..." env_removed=OTEL_PYTHON_DISTRO version=0.24.0
```

`program` is the program path, never the arguments. `source` is what decided: `startup_check` (every check in the
table below) or `crash_loop_guard` (see Crash-loop guard). A skip also prints one line to stderr, one per Python
process that skips (its child processes no longer load the bootstrap):

```
[aws-instrumentation] SDK skipped by startup check: reason=<code> detail="<short>"
[aws-instrumentation] SDK skipped by crash-loop guard: reason=repeated_failures detail="<short>"
[aws-instrumentation] SDK restored by crash-loop guard: reason=repeated_failures detail="<short>"
```

The prefix up to `by <source>` is stable, so that alarms and queries can match on it; reason codes may be added, never
renamed or removed.

| Reason | When |
|---|---|
| `python_version_unsupported` | Python is not one of `SUPPORTED_PYTHON_MINORS` |
| `config_file_invalid` | `otel-config-check` rejects `OTEL_CONFIG_FILE` (only where the validator ships, next to the payload) |
| `otlp_protocol_unsupported` | An OTLP protocol variable is neither `grpc` nor `http/protobuf` |
| `payload_incomplete` | `cp3<minor>/all-dependencies.txt` is missing or unreadable |
| `dependency_conflict` | One of the payload's OpenTelemetry distributions is shadowed by a different version |
| `init_failed` | Initialization raised; the teardown ran first |
| `bootstrap_error` | The bootstrap could not run, or failed in a way its checks do not handle |

The container name comes from `k8s.container.name` in `OTEL_RESOURCE_ATTRIBUTES` (the operator sets it), else from the
kubelet's `/dev/termination-log` mount in `/proc/self/mountinfo`, else `cmdline-<FNV-1a of /proc/1/cmdline>`.

On a skip, the variables the operator set for our SDK are removed, so that the application's own OpenTelemetry does
not pick them up (an unknown distro, configurator, sampler or propagator breaks it). When the operator lists them in
`AWS_OPERATOR_DEFAULT_ENV` (and the `OTEL_RESOURCE_ATTRIBUTES` keys it added in `AWS_OPERATOR_RESOURCE_ATTRIBUTE_KEYS`),
exactly those go. Without the list, only values nothing but the ADOT distro can use: `OTEL_PYTHON_DISTRO=aws_distro`,
`OTEL_PYTHON_CONFIGURATOR=aws_configurator`, `OTEL_TRACES_SAMPLER=xray` with its CloudWatch agent argument, and
`OTEL_PROPAGATORS` set to the operator's default list, unless the application can load every propagator in it (then
the value may be the customer's, and works). Everything else may be the customer's and stays.

## Crash-loop guard

When the SDK breaks an application, it breaks it on every start, and Kubernetes restarts the container in place, so it
crash-loops until someone steps in. Opt-in with `OTEL_AWS_INSTRUMENTATION_GUARD_ENABLED=true`, the guard in
`adot_hooks.py` stops loading the SDK in a container whose runs keep ending soon after the SDK starts. The bootstrap
asks it after every startup check passed, right before the SDK starts.

It needs Kubernetes and stays off elsewhere: the run id comes from the kubelet's `/dev/termination-log` mount (a new
random id for every start of the container), and the state lives in the pod's emptyDir, which survives container
restarts and is cleared when the pod is replaced. Per container, `.guard/<container>` (the name in that
mount, which customers cannot change, unlike `k8s.container.name`) holds the latest run's state, written to a temporary
file and renamed over it. Right before the SDK starts, the run is marked as attempted; a timer
marks it healthy 100 seconds later (`.guard/<container>.<run>.healthy`) in any of its processes still alive. A failure
is a run that was attempted but never healthy: it ended while the SDK was starting or soon after, whatever the cause.

| Mode | Previous run | Decision |
|---|---|---|
| inject | healthy | inject; the count resets |
| inject | the 1st failure | inject |
| inject | the 2nd failure in a row | skip (`SDK skipped by crash-loop guard`) |
| skip | healthy | keep skipping for the rest of the pod's life |
| skip | ended early without the SDK | restore (`SDK restored by crash-loop guard`); the guard stays off in this pod |

A new pod starts without history and tries the SDK again. A run whose SDK raised while starting (the teardown undid it)
is not counted. The first process of a run decides (it creates `.guard/<container>.<run>.run` atomically); later
processes follow it, and load the SDK as usual if its decision does not appear within 0.2 seconds. Any error turns the
guard off for the process and the SDK loads as before. 100 seconds is the slowest kill by a default liveness probe
(30 s initial delay, 3 failures 10 s apart, 30 s grace period) plus 10 seconds; a container killed later is not
counted.

## Teardown

`initialize()` can raise after it patched libraries, started threads and installed providers, which keeps running
without telemetry the operator can see. Before deactivating, `adot_hooks.py` returns the process to the state recorded
right before initialization, each step on its own:

1. `uninstrument()` on every instrumented instrumentor.
2. Shuts down every exporter first, so that nothing the following shutdowns flush leaves the process; then
   ServiceEvents, Dynamic Instrumentation, and every provider, processor and reader (found with `gc`, because
   Application Signals and ServiceEvents keep private ones). Objects that existed before initialization are left
   alone: something that ran before the bootstrap (a `.pth` file) created them, not our SDK.
3. Cancels the timers started during initialization (the X-Ray sampler's pollers) and keeps the forked workers of a
   pre-fork server from restarting what was shut down: `os.register_at_fork` handlers cannot be removed.
4. Waits up to 2 seconds for the threads initialization started to exit.
5. Undoes what our SDK changed in process-wide state, and only that: a library of the application's that
   initialization imported (instrumentations import the libraries they instrument) can change the same state when it
   is imported, and stays imported, so its changes stay too. Restored are the root logger's level, and the root
   handlers, record factory, logger class, profiling, trace and exception hooks, and `sys.meta_path` /
   `sys.path_hooks` import hooks (ServiceEvents adds one) that are defined in a module the teardown removes or one
   loaded from the payload; six's import hook for `six.moves`, registered when botocore imports six, stays. From
   `sys.path` it removes the payload's entries and the working directory the distro adds; from the environment, the
   `OTEL_*` variables and `OUR_OTHER_VARIABLES` it set or changed (a test checks that every variable the distro sets
   is one of these).
6. Removes the `opentelemetry.*` and ADOT modules first imported during initialization, including the application's
   own copies, and every other module loaded from the payload, so that the application imports its own versions.

## Updating upstream

The vendored file is pinned to one upstream commit (`UPSTREAM_COMMIT`), and the build never downloads anything:
upstream changes have no effect until this directory is updated. We upgrade only for a concrete reason, such as a
security fix or a bug that affects us, never routinely.

An upgrade is one pull request that:

1. Replaces `vendor/sitecustomize.py` and `vendor/NOTICE` with upstream's files at the new commit.
2. Updates `UPSTREAM_COMMIT` and `UPSTREAM_SHA256` in `UPSTREAM`, and the commit in `THIRD-PARTY-LICENSES`.
   Changing only the commit fails the build: `build.sh` checks the vendored file against `UPSTREAM_SHA256`.
3. Re-applies `patches/` by running `build.sh`. Refresh a patch that no longer applies, and drop one that upstream
   has absorbed.
4. Runs the tests.

The reviewer reads the diff of `vendor/sitecustomize.py`, which is exactly upstream's changes between the two
commits, and confirms none of them adds behavior we do not support.

## Tests

```sh
tox -e 3.11-otel-packaging-python
```

`RUN_DOCKER_TESTS=1` also runs the old-interpreter tests, which start `python:2.7-slim` to `python:3.9-slim` containers.

`ADOT_IMAGE=<image>` also runs the built-image tests: they copy `/autoinstrumentation` out of an operator image and
start it with the operator's `PYTHONPATH` and `OTEL_*` variables on `python:3.11-slim` (auto-instrumentation starts) and
`python:3.9-slim` (it is skipped). The PR build runs them against the image it builds.

The teardown tests build the payload the image ships (`pip install --target` of `aws-opentelemetry-distro`, then
`build.sh`) once per session, so they need PyPI.

Run the tests on a Python the payload supports (`SUPPORTED_PYTHON_MINORS` in `UPSTREAM`). On any other version the
bootstrap skips auto-instrumentation by design, so the tests fail on purpose rather than pass for the wrong reason.
