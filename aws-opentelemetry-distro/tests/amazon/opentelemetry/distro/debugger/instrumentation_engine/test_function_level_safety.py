# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# pylint: disable=protected-access

"""Engine-level safety tests for function-level instrumentation: per-invocation state,
target resolution, the bytecode rewrite shape (3.10/3.11) and sys.monitoring event
management (3.12+)."""

import asyncio
import functools
import gc
import sys
import threading
import time
import types
import unittest
from unittest import mock

from amazon.opentelemetry.distro.debugger._data_models import CaptureConfig
from amazon.opentelemetry.distro.debugger._function_wrapper import set_snapshot_emitter
from amazon.opentelemetry.distro.debugger.instrumentation_engine._invocation_state import (
    InvocationStateStore,
    argument_names,
    read_arguments,
)
from amazon.opentelemetry.distro.debugger.instrumentation_engine._undecorate import resolve_function_level_target

_IS_BIE = (3, 10) <= sys.version_info < (3, 12)
_IS_SME = sys.version_info >= (3, 12)

if _IS_BIE:
    from amazon.opentelemetry.distro.debugger.instrumentation_engine._bytecode_injection_engine import (
        BytecodeInjectionEngine,
    )
if _IS_SME:
    from amazon.opentelemetry.distro.debugger.instrumentation_engine._sys_monitoring_engine import SysMonitoringEngine


def _frame():
    return sys._getframe(0)


class TestInvocationStateStore(unittest.TestCase):
    def test_record_pop_roundtrip(self):
        store = InvocationStateStore()
        frame = _frame()
        state = store.record(frame, "owner", "m.f", 123, None)
        self.assertEqual(len(store), 1)
        self.assertIs(store.pop(frame), state)
        self.assertIsNone(store.pop(frame))
        self.assertEqual(len(store), 0)

    def test_record_replaces_entry_for_same_frame(self):
        store = InvocationStateStore()
        frame = _frame()
        store.record(frame, "o", "m.f", 1)
        store.record(frame, "o", "m.f", 2)
        self.assertEqual(len(store), 1)
        self.assertEqual(store.pop(frame).start_ns, 2)

    def test_discard(self):
        store = InvocationStateStore()
        frame = _frame()
        store.record(frame, "o", "m.f", 1)
        store.discard(frame)
        self.assertEqual(len(store), 0)
        store.discard(frame)  # absent: no error

    def test_pop_rejects_entry_recorded_for_other_code(self):
        """An entry at the same id but for a different code object is stale: dropped."""
        store = InvocationStateStore()
        frame = _frame()
        store.record(frame, "o", "m.f", 1)
        store._entries[id(frame)].code_id = id(_frame_in_new_call.__code__)
        self.assertIsNone(store.pop(frame))
        self.assertEqual(len(store), 0)

    def test_entry_holds_no_reference_to_frame_or_user_objects(self):
        store = InvocationStateStore()
        marker = object()

        def user_function(payload):
            frame = sys._getframe(0)
            store.record(frame, "o", "m.f", 1, entry_context="serialized")
            return frame

        frame = user_function(marker)
        state = store._entries[id(frame)]
        referents = gc.get_referents(state)
        self.assertFalse(any(isinstance(obj, types.FrameType) for obj in referents))
        self.assertNotIn(marker, referents)
        self.assertFalse(any(isinstance(obj, dict) for obj in referents))

    def test_discard_owner_only_removes_that_owner(self):
        store = InvocationStateStore()
        frames = [_frame_in_new_call() for _ in range(4)]
        for index, frame in enumerate(frames):
            store.record(frame, "a" if index % 2 else "b", "m.f", index)
        self.assertEqual(store.discard_owner("a"), 2)
        self.assertEqual(len(store), 2)
        self.assertIsNone(store.pop(frames[1]))
        self.assertIsNotNone(store.pop(frames[0]))

    def test_cap_evicts_oldest(self):
        store = InvocationStateStore(max_entries=3)
        frames = [_frame_in_new_call() for _ in range(5)]
        for index, frame in enumerate(frames):
            store.record(frame, "o", "m.f", index)
        self.assertEqual(len(store), 3)
        self.assertIsNone(store.pop(frames[0]))
        self.assertIsNone(store.pop(frames[1]))
        self.assertEqual(store.pop(frames[4]).start_ns, 4)

    def test_clear(self):
        store = InvocationStateStore()
        store.record(_frame(), "o", "m.f", 1)
        store.clear()
        self.assertEqual(len(store), 0)

    @unittest.skipUnless(sys.version_info >= (3, 14), "frame.f_generator requires Python 3.14+")
    def test_generator_entry_must_belong_to_owning_generator(self):
        """3.14+: an entry recorded for one generator is never popped for another
        generator's frame at the same id (address reuse)."""
        store = InvocationStateStore()
        seen = {}

        def gen():
            frame = sys._getframe(0)
            seen["frame"] = frame
            yield
            seen["popped"] = store.pop(frame)
            yield

        other = gen()
        next(other)
        other_frame = seen["frame"]
        store.record(other_frame, "o", "m.gen", 1)
        state = store._entries.pop(id(other_frame))
        target = gen()
        next(target)
        store._entries[id(seen["frame"])] = state  # same code; stale entry of `other` at target's id
        next(target)
        self.assertIsNone(seen["popped"])


class TestFrameIdStability(unittest.TestCase):
    """Evidence for id()-keying: a frame object is kept alive by the interpreter for the
    whole invocation, so id(frame) at entry equals id(frame) at exit even when nothing
    else references the frame, including across generator / coroutine suspension."""

    def test_plain_function(self):
        def probed():
            first = TestFrameIdStability._caller_frame_id()
            _churn()
            return first == TestFrameIdStability._caller_frame_id()

        self.assertTrue(all(probed() for _ in range(20)))

    def test_generator_across_suspension(self):
        def probed():
            first = TestFrameIdStability._caller_frame_id()
            yield
            yield first == TestFrameIdStability._caller_frame_id()

        for _ in range(20):
            generator = probed()
            next(generator)
            _churn()
            self.assertTrue(next(generator))

    def test_coroutine_across_await(self):
        async def probed():
            first = TestFrameIdStability._caller_frame_id()
            await asyncio.sleep(0)
            _churn()
            await asyncio.sleep(0)
            return first == TestFrameIdStability._caller_frame_id()

        self.assertTrue(all(asyncio.run(probed()) for _ in range(5)))

    @staticmethod
    def _caller_frame_id():
        return id(sys._getframe(1))


def _churn():
    junk = [[index] * 8 for index in range(20000)]
    gc.collect()
    del junk


def _frame_in_new_call():
    """A distinct frame object per call (kept alive by the caller)."""
    return sys._getframe(0)


class TestArgumentNames(unittest.TestCase):
    def test_signature_kinds(self):
        def func(pos, /, std, *args, kwonly, **kwargs):
            local = 1  # noqa: F841
            return pos

        self.assertEqual(argument_names(func.__code__), ("pos", "std", "kwonly", "args", "kwargs"))

    def test_closure_cells_and_locals_excluded(self):
        def func(a):
            cell = a

            def inner():
                return cell

            return inner

        self.assertEqual(argument_names(func.__code__), ("a",))

    def test_read_arguments_from_frame(self):
        captured = {}

        def func(a, b=2, *rest, **kw):
            c = 3  # noqa: F841
            captured.update(read_arguments(sys._getframe(0)))

        func(1, 5, 6, k=7)
        self.assertEqual(captured, {"a": 1, "b": 5, "rest": (6,), "kw": {"k": 7}})


def _deco(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        return fn(*args, **kwargs)

    return wrapper


@_deco
def _decorated(x):
    return x


class TestResolveFunctionLevelTarget(unittest.TestCase):
    def test_plain_function_resolves_to_itself(self):
        def target(x):
            return x

        self.assertIs(resolve_function_level_target(target, "target"), target)

    def test_wraps_decorator_resolves_inner(self):
        resolved = resolve_function_level_target(_decorated, "_decorated", __name__)
        self.assertIsNotNone(resolved)
        self.assertIsNot(resolved, _decorated)
        self.assertEqual(resolved.__code__.co_name, "_decorated")

    def test_unresolvable_wrapper_refused(self):
        registry = {}

        def hide(fn):
            registry["f"] = fn

            def wrapper(*args):
                return registry["f"](*args)

            return wrapper

        @hide
        def target(x):
            return x

        self.assertIsNone(resolve_function_level_target(target, "target"))

    def test_name_mismatch_refused(self):
        target = lambda x: x  # noqa: E731
        self.assertIsNone(resolve_function_level_target(target, "target"))

    def test_non_function_refused(self):
        self.assertIsNone(resolve_function_level_target(functools.partial(print), "print"))


class _EngineTestBase(unittest.TestCase):
    def setUp(self):
        self.snapshots = []
        sink = self.snapshots

        class _FakeEmitter:
            def emit_snapshot(self, snap):  # pylint: disable=no-self-use
                sink.append(snap)

        set_snapshot_emitter(_FakeEmitter())
        self.engine = self._make_engine()
        self.engine.initialize(hit_count_callback=lambda key: True)

    def tearDown(self):
        self.engine.cleanup()
        set_snapshot_emitter(None)

    def _make_engine(self):
        raise NotImplementedError

    def arm(self, func, key="m.f", capture=None):
        return self.engine.enable_function_level_instrumentation(
            code=func.__code__,
            func=func,
            function_key=key,
            module_name="m",
            qualified_name=key.rsplit(".", 1)[-1],
            capture_config=capture or CaptureConfig(capture_arguments=[], capture_return=True),
            location_hash="h",
            instrumentation_type="PROBE",
        )


@unittest.skipUnless(_IS_BIE, "BytecodeInjectionEngine runs on Python 3.10/3.11")
class TestBytecodeRewriteShape(_EngineTestBase):
    def _make_engine(self):
        return BytecodeInjectionEngine()

    def test_rewrite_adds_no_locals_and_no_globals(self):
        def f(a, b):
            c = a + b
            return c

        before_globals = set(f.__globals__)
        varnames, nlocals = f.__code__.co_varnames, f.__code__.co_nlocals
        self.assertTrue(self.arm(f, "m.f"))
        self.assertEqual(f.__code__.co_varnames, varnames)
        self.assertEqual(f.__code__.co_nlocals, nlocals)
        self.assertEqual(set(f.__globals__) - before_globals, set())
        self.assertEqual(f(1, 2), 3)
        self.assertEqual(len(self.snapshots), 1)

    def test_hooks_embedded_as_constants(self):
        def f(a):
            return a

        self.assertTrue(self.arm(f, "m.f"))
        consts = f.__code__.co_consts
        self.assertTrue(any(c == self.engine._function_entry_hook for c in consts))
        self.assertTrue(any(c == self.engine._function_exit_hook for c in consts))
        self.assertTrue(any(c == self.engine._function_unwind_hook for c in consts))
        self.assertNotIn("_function_event_handler", f.__code__.co_names)

    def test_disable_restores_original_code_object(self):
        def f(a):
            return a

        original = f.__code__
        self.assertTrue(self.arm(f, "m.f"))
        self.engine.disable_function_level_instrumentation(code=original, func=f)
        self.assertIs(f.__code__, original)
        self.assertEqual(self.engine._injection_states, {})

    def test_stale_code_hooks_are_noops_after_disarm(self):
        def f(a):
            return a

        self.assertTrue(self.arm(f, "m.f"))
        stale = f.__code__
        self.engine.disable_function_level_instrumentation(code=f.__code__, func=f)
        f.__code__ = stale  # simulate a frame still running the rewritten code
        self.assertEqual(f(5), 5)
        self.assertEqual(self.snapshots, [])
        self.assertEqual(len(self.engine._invocations), 0)

    def test_composition_is_order_independent(self):
        def f(x):
            y = x + 1
            z = y * 2
            return z

        line = f.__code__.co_firstlineno + 2
        original = f.__code__
        cfg = {line: CaptureConfig(capture_locals=[])}
        self.engine.enable_breakpoints_for_function(original, f, {line}, "m.f", {line: "l"}, cfg)
        self.assertTrue(self.arm(f, "m.f"))
        self.assertEqual(f(1), 4)
        self.assertEqual(sorted(s.instrumentation.location.line_number for s in self.snapshots), [0, line])

        self.snapshots.clear()
        self.engine.disable_breakpoints_for_function(original, f)
        self.assertEqual(f(1), 4)
        self.assertEqual([s.instrumentation.location.line_number for s in self.snapshots], [0])

        self.snapshots.clear()
        self.engine.enable_breakpoints_for_function(original, f, {line}, "m.f", {line: "l"}, cfg)
        self.engine.disable_function_level_instrumentation(original, f)
        self.assertEqual(f(1), 4)
        self.assertEqual([s.instrumentation.location.line_number for s in self.snapshots], [line])

        self.engine.disable_breakpoints_for_function(original, f)
        self.assertIs(f.__code__, original)
        self.assertNotIn("_breakpoint_handler", f.__globals__)

    def test_exception_state_untouched(self):
        def raiser():
            raise ValueError("x")

        self.assertTrue(self.arm(raiser, "m.raiser"))

        def caller():
            try:
                raiser()
            except ValueError:
                pass
            return sys.exc_info()

        self.assertEqual(caller(), (None, None, None))
        self.assertEqual(self.snapshots[0].captures.return_context.throwable.type, "ValueError")

    def test_generator_closed_early_leaves_no_state(self):
        def gen():
            yield 1
            yield 2

        self.assertTrue(self.arm(gen, "m.gen"))
        for _ in range(20):
            generator = gen()
            next(generator)
            generator.close()
        self.assertEqual(len(self.engine._invocations), 0)


@unittest.skipUnless(_IS_SME, "SysMonitoringEngine runs on Python 3.12+")
class TestSysMonitoringFunctionLevelEvents(_EngineTestBase):
    def setUp(self):
        try:
            if sys.monitoring.get_tool(sys.monitoring.DEBUGGER_ID) is not None:
                sys.monitoring.free_tool_id(sys.monitoring.DEBUGGER_ID)
        except Exception:  # pylint: disable=broad-exception-caught
            pass
        super().setUp()

    def _make_engine(self):
        return SysMonitoringEngine()

    def _global_unwind(self):
        return sys.monitoring.get_events(self.engine.tool_id) & sys.monitoring.events.PY_UNWIND

    def _local(self, code):
        return sys.monitoring.get_local_events(self.engine.tool_id, code)

    def test_global_unwind_only_while_function_level_armed(self):
        def f1(x):
            return x

        def f2(x):
            return x

        self.assertEqual(self._global_unwind(), 0)
        self.assertTrue(self.arm(f1, "m.f1"))
        self.assertTrue(self._global_unwind())
        self.assertTrue(self.arm(f2, "m.f2"))
        self.engine.disable_function_level_instrumentation(f1.__code__, f1)
        self.assertTrue(self._global_unwind())
        self.engine.disable_function_level_instrumentation(f2.__code__, f2)
        self.assertEqual(self._global_unwind(), 0)

    def test_call_racing_with_enable_does_not_kill_probe(self):
        def sleepy(ms):
            time.sleep(ms / 1000)
            return ms

        real_set_local_events = sys.monitoring.set_local_events
        fired = []

        def racing_set_local_events(tool, code, events):
            real_set_local_events(tool, code, events)
            if code is sleepy.__code__ and events and not fired:
                fired.append(True)
                sleepy(1)  # a request lands right after the events are armed

        with mock.patch.object(sys.monitoring, "set_local_events", racing_set_local_events):
            self.assertTrue(self.arm(sleepy, "m.sleepy"))
        self.assertTrue(fired)
        self.snapshots.clear()
        for _ in range(3):
            sleepy(20)
        self.assertEqual(len(self.snapshots), 3)
        for snap in self.snapshots:
            self.assertGreaterEqual(snap.duration, 15)

    def test_handlers_never_return_disable_for_unknown_code(self):
        def unknown():
            return 1

        code = unknown.__code__
        self.assertIsNone(self.engine._function_start_event_handler(code, 0))
        self.assertIsNone(self.engine._function_return_event_handler(code, 0, 1))

    def test_stale_function_events_are_cleared_lazily(self):
        """Events left on a code object without engine state (e.g. inherited across fork)
        must not keep invoking the callback forever; LINE is preserved."""

        def stale(x):
            return x + 1

        events = sys.monitoring.events
        sys.monitoring.set_local_events(
            self.engine.tool_id, stale.__code__, events.PY_START | events.PY_RETURN | events.LINE
        )
        self.assertEqual(stale(1), 2)
        self.assertEqual(self._local(stale.__code__), events.LINE)
        self.assertEqual(self.snapshots, [])
        sys.monitoring.set_local_events(self.engine.tool_id, stale.__code__, 0)

    def test_decorated_enable_disable_targets_resolved_code(self):
        wrapper_code = _decorated.__code__
        inner = _decorated.__wrapped__
        self.assertTrue(self.arm(_decorated, f"{__name__}._decorated"))
        self.assertEqual(self._local(wrapper_code), 0)
        armed = sys.monitoring.events.PY_START | sys.monitoring.events.PY_RETURN
        self.assertEqual(self._local(inner.__code__) & armed, armed)
        self.engine.disable_function_level_instrumentation(wrapper_code, _decorated)
        self.assertEqual(self._local(inner.__code__), 0)
        self.assertEqual(self._global_unwind(), 0)
        self.assertEqual(self.engine._function_level_targets, {})

    def test_line_breakpoints_preserve_function_level_events(self):
        def f(x):
            y = x + 1
            return y

        line = f.__code__.co_firstlineno + 1
        armed = sys.monitoring.events.PY_START | sys.monitoring.events.PY_RETURN
        self.assertTrue(self.arm(f, "m.f"))
        cfg = {line: CaptureConfig(capture_locals=[])}
        self.engine.enable_breakpoints_for_function(f.__code__, f, {line}, "m.f", {line: "l"}, cfg)
        self.engine.enable_breakpoints_for_function(f.__code__, f, {line}, "m.f", {line: "l"}, cfg)
        self.assertEqual(self._local(f.__code__) & armed, armed)
        self.engine.disable_breakpoints_for_function(f.__code__, f)
        self.assertEqual(self._local(f.__code__), armed)
        self.snapshots.clear()
        f(1)
        self.assertEqual([s.instrumentation.location.line_number for s in self.snapshots], [0])

    def test_disarm_discards_state_of_frames_that_never_return(self):
        def gen():
            yield 1
            yield 2

        self.assertTrue(self.arm(gen, "m.gen"))
        generators = [gen() for _ in range(5)]
        for generator in generators:
            next(generator)
        self.assertEqual(len(self.engine._invocations), 5)
        self.engine.disable_function_level_instrumentation(gen.__code__, gen)
        self.assertEqual(len(self.engine._invocations), 0)

    def test_generator_finished_on_other_thread(self):
        def gen():
            yield 1

        self.assertTrue(self.arm(gen, "m.gen"))
        generators = []

        def starter():
            for _ in range(10):
                generator = gen()
                next(generator)
                generators.append(generator)

        thread = threading.Thread(target=starter)
        thread.start()
        thread.join(5)
        for generator in generators:
            list(generator)
        self.assertEqual(len(self.snapshots), 10)
        self.assertEqual(len(self.engine._invocations), 0)


if __name__ == "__main__":
    unittest.main()
