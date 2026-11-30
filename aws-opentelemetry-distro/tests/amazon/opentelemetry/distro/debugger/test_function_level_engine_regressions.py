# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# pylint: disable=too-many-lines,protected-access

"""
End-to-end regression tests for function-level instrumentation through the real
InstrumentationManager and the real engine for the running Python
(BytecodeInjectionEngine on 3.10/3.11, SysMonitoringEngine on 3.12+).

Targets are defined at module level in this file and configured with this module's
name, exactly as a user configuration would reference them.
"""

import asyncio
import functools
import gc
import inspect
import os
import sys
import threading
import time
import traceback
import types
import unittest
import weakref
from unittest import mock

from amazon.opentelemetry.distro.debugger import instrumentation_manager as im_module
from amazon.opentelemetry.distro.debugger._capture_rate_limiter import CaptureRateLimiter
from amazon.opentelemetry.distro.debugger._data_models import BreakpointConfiguration, CaptureConfig
from amazon.opentelemetry.distro.debugger._function_wrapper import set_snapshot_emitter
from amazon.opentelemetry.distro.debugger._snapshot_models import CapturedContext
from amazon.opentelemetry.distro.debugger._snapshot_serializer import SnapshotSerializer
from amazon.opentelemetry.distro.debugger.instrumentation_engine._invocation_state import InvocationStateStore

try:  # optional framework dependency
    import flask
except ImportError:  # pragma: no cover
    flask = None

MODULE = __name__
_SUPPORTED = sys.version_info >= (3, 10)


# --------------------------------------------------------------------------- targets


def plain_target(a, b=2):
    c = a + b
    a = "mutated"  # noqa: F841  (argument reassigned after entry)
    return c


def raiser_target(x):
    raise ValueError(f"bad {x}")


def uses_locals_target(a, b):
    return dict(**locals())


def kw_from_locals_target(a, b):
    return _sink(**locals())


def _sink(a, b):
    return a + b


def closure_target(a):
    captured = a * 2

    def inner():
        return captured + 1

    return inner()


def signature_target(pos, /, std, *args, kwonly, **kwargs):
    local_only = 1  # noqa: F841
    return (pos, std, args, kwonly, sorted(kwargs))


def multi_line_target(x):
    y = x + 1
    z = y * 2
    return z


MULTI_LINE_BP_LINE = inspect.getsourcelines(multi_line_target)[1] + 2  # "z = y * 2"


def recursive_target(n):
    time.sleep(0.02)
    if n > 1:
        return recursive_target(n - 1) + 1
    return 0


def slow_target(x, started, go):
    started.set()
    go.wait(5)
    return x


def gen_target(n):
    for i in range(n):
        yield i
    return "done"


class _Resource:
    """Weak-referenceable stand-in for a connection / cursor held by a generator."""


_RESOURCE_REFS = []


def stream_target(n):
    resource = _Resource()
    handle = open(os.devnull, "rb")  # pylint: disable=consider-using-with
    _RESOURCE_REFS.append((weakref.ref(resource), weakref.ref(handle)))
    for i in range(n):
        yield i, handle.read(0)


async def acoro_target(x, delay):
    await asyncio.sleep(delay)
    return x


def _deco(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        return fn(*args, **kwargs)

    return wrapper


@_deco
def decorated_one(x):
    return x * 10


@_deco
def decorated_two(x):
    return x * 20


@_deco
def slow_decorated(x, started, go):
    started.set()
    go.wait(5)
    return x


@_deco
async def acoro_decorated(x, delay):
    await asyncio.sleep(delay)
    return x


_HIDDEN_REGISTRY = {}


def _hiding_deco(fn):
    """A decorator that does not expose the wrapped function (no __wrapped__, not in
    the wrapper's closure): the real function cannot be resolved from the symbol."""
    _HIDDEN_REGISTRY[fn.__name__] = fn
    name = fn.__name__

    def wrapper(*args, **kwargs):
        return _HIDDEN_REGISTRY[name](*args, **kwargs)

    wrapper.__name__ = name
    wrapper.__qualname__ = fn.__qualname__
    return wrapper


@_hiding_deco
def hidden_one(x):
    return x + 100


@_hiding_deco
def hidden_two(x):
    return x + 200


class Base:
    def inherited(self, x):
        return ("base", x)


class Sub(Base):
    @staticmethod
    def st(x):
        return x + 1

    @classmethod
    def cm(cls, x):
        return (cls.__name__, x)

    def inst(self, x):
        return ("inst", x)


# --------------------------------------------------------------------------- helpers


class _FakeEmitter:
    """Collects snapshots for this module's targets only (other test modules may leave
    unrelated instrumentation behind that emits through the global emitter)."""

    def __init__(self, sink):
        self._sink = sink

    def emit_snapshot(self, snapshot, config=None):  # pylint: disable=unused-argument
        if snapshot.instrumentation.location.code_unit.startswith(MODULE):
            self._sink.append(snapshot)

    def initialize(self):
        return True

    def shutdown(self):
        return None


def _cfg(fn, line=0, cid=None, itype=None, capture_return=True, capture_arguments=None):
    return BreakpointConfiguration(
        module=MODULE,
        function_name=fn,
        line_number=line,
        capture_config=CaptureConfig(
            capture_return=capture_return,
            capture_arguments=[] if capture_arguments is None else capture_arguments,
            capture_locals=[] if line else None,
        ),
        config_id=cid or f"{fn}:{line}",
        instrumentation_type=itype or ("BREAKPOINT" if line else "PROBE"),
        max_hits=100000,
    )


def _value(captured):
    if captured is None:
        return None
    if getattr(captured, "value", None) is not None:
        return captured.value
    if getattr(captured, "elements", None) is not None:
        return [_value(e) for e in captured.elements]
    if getattr(captured, "entries", None) is not None:
        return {_value(e["key"]): _value(e["value"]) for e in captured.entries}
    return f"<{getattr(captured, 'type', '?')}>"


def _args(snapshot):
    entry = snapshot.captures.entry if snapshot.captures else None
    if entry is None or entry.arguments is None:
        return {}
    return {k: _value(v) for k, v in entry.arguments.items()}


def _function_level(snaps):
    return [s for s in snaps if s.instrumentation.location.line_number == 0]


def _line_level(snaps):
    return [s for s in snaps if s.instrumentation.location.line_number != 0]


@unittest.skipUnless(_SUPPORTED, "function-level engines require Python 3.10+")
class _ManagerTestBase(unittest.TestCase):
    """Real manager + real engine; snapshots collected in memory; rate limiter open."""

    def setUp(self):
        if sys.version_info >= (3, 12):
            try:
                if sys.monitoring.get_tool(sys.monitoring.DEBUGGER_ID) is not None:
                    sys.monitoring.free_tool_id(sys.monitoring.DEBUGGER_ID)
            except Exception:  # pylint: disable=broad-exception-caught
                pass
        self.snaps = []
        sink = self.snaps
        with mock.patch.object(im_module, "SnapshotOtlpEmitter", lambda resource=None: _FakeEmitter(sink)):
            self.manager = im_module.InstrumentationManager(service="svc", environment="env")
        self.assertIsNotNone(self.manager._engine, "real engine expected for this Python version")
        self._rate_patch = mock.patch.object(CaptureRateLimiter, "try_acquire", return_value=True)
        self._rate_patch.start()

    def tearDown(self):
        try:
            self.manager.apply_configuration([])
        finally:
            self._rate_patch.stop()
            self.manager._engine.cleanup()
            set_snapshot_emitter(None)
            if sys.version_info >= (3, 12):
                try:
                    if sys.monitoring.get_tool(sys.monitoring.DEBUGGER_ID) is not None:
                        sys.monitoring.free_tool_id(sys.monitoring.DEBUGGER_ID)
                except Exception:  # pylint: disable=broad-exception-caught
                    pass

    def apply(self, *configs):
        result = self.manager.apply_configuration(list(configs))
        self.assertEqual(result["failed"], 0, result)
        return result

    def engine_path(self, function_name):
        bp_set = self.manager._active_functions.get(f"{MODULE}.{function_name}")
        return bp_set is not None and bool(getattr(bp_set, "engine_function_level", False))


# --------------------------------------------------------------------------- F1


class TestDescriptorsPreservedOnRemoval(_ManagerTestBase):
    """F1: removing a function-level probe must not replace a staticmethod /
    classmethod descriptor with the raw function (nothing was setattr'd on the
    engine path)."""

    def _probe_and_remove(self, name):
        before = Sub.__dict__[name]
        self.apply(_cfg(f"Sub.{name}"))
        self.apply()
        self.assertIs(Sub.__dict__[name], before)

    def test_staticmethod_descriptor_preserved(self):
        self._probe_and_remove("st")
        self.assertIsInstance(Sub.__dict__["st"], staticmethod)
        self.assertEqual(Sub().st(1), 2)
        self.assertEqual(Sub.st(1), 2)

    def test_classmethod_descriptor_preserved(self):
        self._probe_and_remove("cm")
        self.assertIsInstance(Sub.__dict__["cm"], classmethod)
        self.assertEqual(Sub.cm(1), ("Sub", 1))
        self.assertEqual(Sub().cm(1), ("Sub", 1))

    def test_instance_method_preserved(self):
        self._probe_and_remove("inst")
        self.assertEqual(Sub().inst(3), ("inst", 3))

    def test_probe_fires_while_armed_on_descriptors(self):
        self.apply(_cfg("Sub.st", cid="st"), _cfg("Sub.cm", cid="cm"))
        self.assertEqual(Sub().st(1), 2)
        self.assertEqual(Sub.cm(1), ("Sub", 1))
        self.assertEqual(len(_function_level(self.snaps)), 2)

    def test_inherited_method_is_not_shadowed_on_subclass(self):
        self.assertNotIn("inherited", Sub.__dict__)
        self.manager.apply_configuration([_cfg("Sub.inherited")])
        self.manager.apply_configuration([])
        self.assertNotIn("inherited", Sub.__dict__)
        self.assertIs(Sub.inherited, Base.__dict__["inherited"])
        self.assertEqual(Sub().inherited(1), ("base", 1))

    def test_rollback_on_engine_path_disarms_without_setattr(self):
        before = Sub.__dict__["st"]
        with mock.patch.object(im_module, "BreakpointState", side_effect=RuntimeError("boom")):
            result = self.manager.apply_configuration([_cfg("Sub.st")])
        self.assertEqual(result["failed"], 1)
        self.assertIs(Sub.__dict__["st"], before)
        self.assertEqual(Sub().st(1), 2)
        self.assertEqual(self.snaps, [])


# --------------------------------------------------------------------------- F2


class TestNoInjectedLocals(_ManagerTestBase):
    """F2: the probe must not add names visible through locals()."""

    def test_locals_shows_only_user_names(self):
        self.apply(_cfg("uses_locals_target"))
        self.assertEqual(uses_locals_target(1, 2), {"a": 1, "b": 2})
        self.assertEqual(len(_function_level(self.snaps)), 1)

    def test_star_star_locals_call_works(self):
        self.apply(_cfg("kw_from_locals_target"))
        self.assertEqual(kw_from_locals_target(1, 2), 3)
        snaps = _function_level(self.snaps)
        self.assertEqual(len(snaps), 1)
        self.assertIsNone(snaps[0].captures.return_context.throwable)

    def test_code_layout_unchanged(self):
        varnames, nlocals = plain_target.__code__.co_varnames, plain_target.__code__.co_nlocals
        self.apply(_cfg("plain_target"))
        self.assertEqual(plain_target.__code__.co_varnames, varnames)
        self.assertEqual(plain_target.__code__.co_nlocals, nlocals)

    def test_recursion_durations_are_per_frame(self):
        self.apply(_cfg("recursive_target"))
        recursive_target(3)
        durations = [s.duration for s in _function_level(self.snaps)]
        self.assertEqual(len(durations), 3)
        # Emitted innermost first; each outer frame includes the inner ones (~20ms each).
        self.assertGreaterEqual(durations[0], 15)
        self.assertGreaterEqual(durations[1], durations[0] + 15)
        self.assertGreaterEqual(durations[2], durations[1] + 15)

    def test_generator_and_coroutine_one_snapshot_each(self):
        self.apply(_cfg("gen_target", cid="g"), _cfg("acoro_target", cid="c"))
        self.assertEqual(list(gen_target(3)), [0, 1, 2])
        self.assertEqual(asyncio.run(acoro_target("x", 0.01)), "x")
        names = [s.instrumentation.location.method_name for s in _function_level(self.snaps)]
        self.assertEqual(sorted(names), ["acoro_target", "gen_target"])


# --------------------------------------------------------------------------- F3


class TestInFlightCallsSurviveRemoval(_ManagerTestBase):
    """F3: a call executing instrumented code when the probe is removed (or
    updated) must complete normally, and no hook names leak into module globals."""

    def _inflight_sync(self, fn, then):
        started, go, result = threading.Event(), threading.Event(), {}

        def worker():
            try:
                result["v"] = fn(42, started, go)
            except BaseException as exc:  # pylint: disable=broad-exception-caught
                result["v"] = exc

        thread = threading.Thread(target=worker)
        thread.start()
        self.assertTrue(started.wait(5))
        then()
        go.set()
        thread.join(5)
        return result["v"]

    def test_plain_sync_call_survives_removal(self):
        self.apply(_cfg("slow_target"))
        self.assertEqual(self._inflight_sync(slow_target, self.apply), 42)

    def test_decorated_sync_call_survives_removal(self):
        self.apply(_cfg("slow_decorated"))
        self.assertEqual(self._inflight_sync(slow_decorated, self.apply), 42)

    def test_inflight_call_survives_config_update(self):
        self.apply(_cfg("slow_target", cid="v1"))
        updated = _cfg("slow_target", cid="v2", capture_return=False)
        self.assertEqual(self._inflight_sync(slow_target, lambda: self.apply(updated)), 42)
        self.assertEqual(slow_target(7, threading.Event(), _set_event()), 7)
        self.assertTrue(_function_level(self.snaps))

    def test_decorated_coroutine_survives_removal(self):
        async def main():
            self.apply(_cfg("acoro_decorated"))
            task = asyncio.ensure_future(acoro_decorated("x", 0.1))
            await asyncio.sleep(0.02)
            self.apply()
            return await task

        self.assertEqual(asyncio.run(main()), "x")

    def test_suspended_generator_survives_removal(self):
        self.apply(_cfg("gen_target"))
        generator = gen_target(3)
        self.assertEqual(next(generator), 0)
        self.apply()
        self.assertEqual(list(generator), [1, 2])

    def test_no_hook_globals_in_module(self):
        names = ("_function_event_handler", "_breakpoint_locals", "_breakpoint_handler")
        self.apply(_cfg("plain_target"), _cfg("decorated_one", cid="d"))
        plain_target(1)
        decorated_one(1)
        self.assertEqual([n for n in names if n in globals()], [])
        self.apply()
        self.assertEqual([n for n in names if n in globals()], [])


def _set_event():
    event = threading.Event()
    event.set()
    return event


# --------------------------------------------------------------------------- F4


def _caller_handles(fn, *args):
    try:
        fn(*args)
    except ValueError:
        pass
    return sys.exc_info()


class TestExceptionStateNotLeaked(_ManagerTestBase):
    """F4: an exception escaping a probed function must leave the thread's
    exception state exactly as without instrumentation."""

    def test_exc_info_clean_after_caller_handles(self):
        self.apply(_cfg("raiser_target"))
        self.assertEqual(_caller_handles(raiser_target, 1), (None, None, None))

    def test_unrelated_later_exception_has_no_context(self):
        self.apply(_cfg("raiser_target"))
        _caller_handles(raiser_target, 1)
        try:
            raise KeyError("unrelated")
        except KeyError as exc:
            self.assertIsNone(exc.__context__)

    def test_traceback_identical_to_uninstrumented(self):
        def tb_of():
            try:
                raiser_target(1)
            except ValueError as exc:
                return [(f.name, f.lineno, f.line) for f in traceback.extract_tb(exc.__traceback__)]
            return None

        baseline = tb_of()
        self.apply(_cfg("raiser_target"))
        self.assertEqual(tb_of(), baseline)

    def test_throwable_captured(self):
        self.apply(_cfg("raiser_target"))
        _caller_handles(raiser_target, 7)
        snaps = _function_level(self.snaps)
        self.assertEqual(len(snaps), 1)
        throwable = snaps[0].captures.return_context.throwable
        self.assertEqual((throwable.type, throwable.message), ("ValueError", "bad 7"))


# --------------------------------------------------------------------------- F5


class TestSharedDecoratorCode(_ManagerTestBase):
    """F5: probing one decorated function must instrument that function, never the
    decorator's wrapper code shared with other functions."""

    def test_other_function_with_same_decorator_emits_nothing(self):
        self.apply(_cfg("decorated_one"))
        self.assertEqual(decorated_two(1), 20)
        self.assertEqual(self.snaps, [])
        self.assertEqual(decorated_one(1), 10)
        snaps = _function_level(self.snaps)
        self.assertEqual(len(snaps), 1)
        self.assertEqual(snaps[0].instrumentation.location.method_name, "decorated_one")
        self.assertEqual(_args(snaps[0]), {"x": "1"})

    def test_unresolvable_wrapper_falls_back_to_setattr_wrapper(self):
        self.apply(_cfg("hidden_one"))
        self.assertFalse(self.engine_path("hidden_one"))
        self.assertEqual(hidden_two(1), 201)
        self.assertEqual(self.snaps, [])
        self.assertEqual(hidden_one(1), 101)
        self.assertEqual(len(_function_level(self.snaps)), 1)
        self.apply()
        self.assertEqual(hidden_one(1), 101)


@unittest.skipIf(flask is None, "flask not installed")
class TestFlaskDecoratedView(_ManagerTestBase):
    """F5: Flask keeps its own reference to the decorated view; only the probed view
    must emit, with its real argument names."""

    def test_flask_decorated_views(self):
        app = flask.Flask("di_regression_app")
        app.add_url_rule("/orders/<int:oid>", view_func=flask_get_order)
        app.add_url_rule("/users/<int:uid>", view_func=flask_get_user)
        self.apply(_cfg("flask_get_order"))
        client = app.test_client()
        self.assertEqual(client.get("/users/9").status_code, 200)
        self.assertEqual(self.snaps, [])
        self.assertEqual(client.get("/orders/5").status_code, 200)
        snaps = _function_level(self.snaps)
        self.assertEqual(len(snaps), 1)
        self.assertEqual(snaps[0].instrumentation.location.method_name, "flask_get_order")
        self.assertEqual(_args(snaps[0]), {"oid": "5"})


@_deco
def flask_get_order(oid):
    return {"order": oid}


@_deco
def flask_get_user(uid):
    return {"user": uid}


# --------------------------------------------------------------------------- F6


class TestFunctionLevelAndLineBreakpoint(_ManagerTestBase):
    """F6: a function-level probe and a line breakpoint on the same function must
    both fire, and removing either must keep the other."""

    def _both(self):
        return (
            _cfg("multi_line_target", cid="fn"),
            _cfg("multi_line_target", line=MULTI_LINE_BP_LINE, cid="line"),
        )

    def test_both_fire(self):
        self.apply(*self._both())
        self.assertEqual(multi_line_target(1), 4)
        self.assertEqual(len(_function_level(self.snaps)), 1)
        self.assertEqual(len(_line_level(self.snaps)), 1)
        self.assertEqual(_line_level(self.snaps)[0].instrumentation.location.line_number, MULTI_LINE_BP_LINE)

    def test_remove_line_keeps_function_level(self):
        self.apply(*self._both())
        self.apply(self._both()[0])
        self.assertEqual(multi_line_target(1), 4)
        self.assertEqual(len(_function_level(self.snaps)), 1)
        self.assertEqual(_line_level(self.snaps), [])

    def test_remove_function_level_keeps_line(self):
        self.apply(*self._both())
        self.apply(self._both()[1])
        self.assertEqual(multi_line_target(1), 4)
        self.assertEqual(_function_level(self.snaps), [])
        self.assertEqual(len(_line_level(self.snaps)), 1)

    def test_remove_all_restores_original(self):
        original_code = multi_line_target.__code__
        self.apply(*self._both())
        self.apply()
        self.assertIs(multi_line_target.__code__, original_code)
        if sys.version_info >= (3, 12):
            self.assertEqual(sys.monitoring.get_local_events(sys.monitoring.DEBUGGER_ID, original_code), 0)
        self.assertEqual(multi_line_target(1), 4)
        self.assertEqual(self.snaps, [])

    def test_line_numbers_correct_with_both(self):
        def tb_of():
            try:
                multi_line_target(None)
            except TypeError as exc:
                return [(f.name, f.lineno) for f in traceback.extract_tb(exc.__traceback__)]
            return None

        baseline = tb_of()
        self.apply(*self._both())
        self.assertEqual(tb_of(), baseline)


# --------------------------------------------------------------------------- F7


class TestArgumentCapture(_ManagerTestBase):
    """F7: arguments are captured at entry and only parameters are reported."""

    def test_reassigned_argument_reports_entry_value(self):
        self.apply(_cfg("plain_target"))
        self.assertEqual(plain_target(1), 3)
        self.assertEqual(_args(_function_level(self.snaps)[0]), {"a": "1", "b": "2"})

    def test_non_argument_locals_and_cells_absent(self):
        self.apply(_cfg("closure_target"))
        self.assertEqual(closure_target(2), 5)
        self.assertEqual(_args(_function_level(self.snaps)[0]), {"a": "2"})

    def test_varargs_kwargs_kwonly_captured(self):
        self.apply(_cfg("signature_target"))
        signature_target(1, 2, 3, 4, kwonly=5, extra=6)
        args = _args(_function_level(self.snaps)[0])
        self.assertEqual(set(args), {"pos", "std", "args", "kwonly", "kwargs"})
        self.assertEqual(args["kwonly"], "5")
        self.assertEqual(args["args"], ["3", "4"])

    def test_rate_limited_call_does_not_serialize(self):
        self.apply(_cfg("plain_target"))
        with mock.patch.object(CaptureRateLimiter, "try_acquire", return_value=False), mock.patch.object(
            SnapshotSerializer, "serialize_variables", wraps=SnapshotSerializer.serialize_variables, autospec=True
        ) as serialize_variables:
            self.assertEqual(plain_target(1), 3)
        serialize_variables.assert_not_called()
        self.assertEqual(self.snaps, [])


# --------------------------------------------------------------------------- F9


class TestPerInvocationState(_ManagerTestBase):
    """F9 (and F2 boundedness): per-invocation state is keyed by frame."""

    def test_concurrent_coroutines_get_their_own_duration(self):
        self.apply(_cfg("acoro_target"))

        async def main():
            first = asyncio.ensure_future(acoro_target("A", 0.3))
            await asyncio.sleep(0.2)
            second = asyncio.ensure_future(acoro_target("B", 0.5))
            await asyncio.gather(first, second)

        asyncio.run(main())
        durations = {_value(s.captures.return_context.return_value): s.duration for s in _function_level(self.snaps)}
        self.assertAlmostEqual(durations["A"], 300, delta=50)
        self.assertAlmostEqual(durations["B"], 500, delta=50)

    def test_generator_finished_on_other_thread_leaves_no_state(self):
        self.apply(_cfg("gen_target"))
        generators = []

        def starter():
            for _ in range(50):
                generator = gen_target(2)
                next(generator)
                generators.append(generator)

        thread = threading.Thread(target=starter)
        thread.start()
        thread.join(5)
        for generator in generators:
            self.assertEqual(list(generator), [1])
        self.assertEqual(len(_function_level(self.snaps)), 50)
        self.assertEqual(len(self.manager._engine._invocations), 0)

    def test_disarm_discards_in_flight_state(self):
        self.apply(_cfg("gen_target"))
        generators = [gen_target(3) for _ in range(5)]
        for generator in generators:
            next(generator)
        self.assertEqual(len(self.manager._engine._invocations), 5)
        self.apply()
        self.assertEqual(len(self.manager._engine._invocations), 0)
        for generator in generators:
            self.assertEqual(list(generator), [1, 2])


class TestNoFrameRetention(_ManagerTestBase):
    """Per-invocation state must never keep a frame (and so its locals) alive."""

    def setUp(self):
        super().setUp()
        _RESOURCE_REFS.clear()

    def test_abandoned_generator_releases_its_resources_while_armed(self):
        self.apply(_cfg("stream_target"))
        for _ in range(5):
            generator = stream_target(3)
            next(generator)
            del generator  # client disconnected mid-stream
        gc.collect()
        self.assertEqual(len(_RESOURCE_REFS), 5)
        for resource_ref, handle_ref in _RESOURCE_REFS:
            self.assertIsNone(resource_ref(), "generator local kept alive while the probe is armed")
            self.assertIsNone(handle_ref(), "open file kept alive while the probe is armed")
        self.assertTrue(self.engine_path("stream_target"))

    def test_stale_entry_never_attributed_to_rate_limited_call_at_same_id(self):
        """A stale entry sitting at a frame's id must not be popped by a later
        invocation that was rate-limited at entry (it records nothing itself)."""
        self.apply(_cfg("plain_target"))
        engine = self.manager._engine

        def stale_then_rate_limit(_key):
            frame = sys._getframe(0)
            while frame is not None and frame.f_code.co_name != "plain_target":
                frame = frame.f_back
            stale = CapturedContext(arguments={"stale": None})
            engine._invocations.record(frame, "stale-owner", f"{MODULE}.plain_target", 1, stale)
            del frame
            return False  # this invocation is rate-limited

        with mock.patch.object(engine, "_hit_count_callback", stale_then_rate_limit):
            self.assertEqual(plain_target(1), 3)
        self.assertEqual(self.snaps, [])
        self.assertEqual(len(engine._invocations), 0)

    def test_stale_entries_from_closed_generators_are_bounded_and_hold_no_user_objects(self):
        """Python 3.13+ closes a suspended generator without running its frame, so no
        exit event is seen and an entry is left behind; it must hold no frame or user
        object, and the cap must bound how many accumulate."""
        engine = self.manager._engine
        engine._invocations = InvocationStateStore(max_entries=8)
        self.apply(_cfg("stream_target"))
        for _ in range(50):
            generator = stream_target(3)
            next(generator)
            generator.close()
            del generator
        gc.collect()
        store = engine._invocations
        self.assertLessEqual(len(store), 8)
        if sys.version_info < (3, 13):
            self.assertEqual(len(store), 0)
        for state in list(store._entries.values()):
            for referent in gc.get_referents(state):
                self.assertNotIsInstance(referent, (types.FrameType, _Resource, dict))
        for resource_ref, handle_ref in _RESOURCE_REFS:
            self.assertIsNone(resource_ref())
            self.assertIsNone(handle_ref())
        self.apply()
        self.assertEqual(len(store), 0)


if __name__ == "__main__":
    unittest.main()
