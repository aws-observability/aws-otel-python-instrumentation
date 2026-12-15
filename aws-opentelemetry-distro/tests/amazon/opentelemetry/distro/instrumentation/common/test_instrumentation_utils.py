# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import math
import subprocess
import sys
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from textwrap import dedent
from threading import Event
from unittest import TestCase
from unittest.mock import Mock

from amazon.opentelemetry.distro.instrumentation.common.instrumentation_utils import (
    DictWithLock,
    content_to_parts,
    first_not_none,
    get_value,
    serialize_to_json_string,
    skip_instrumentation_if_suppressed,
    to_tool_attribute_value,
    try_detach,
    try_unwrap,
    try_wrap,
)
from opentelemetry import context
from opentelemetry.context import _SUPPRESS_INSTRUMENTATION_KEY
from opentelemetry.trace import set_span_in_context


class TestInstrumentationUtils(TestCase):
    def test_dict_with_lock_update_if_present_does_not_create_missing_entry(self):
        state = DictWithLock()
        updater = Mock()

        self.assertFalse(state.update_if_present("missing", updater))

        updater.assert_not_called()
        self.assertEqual(len(state), 0)

    def test_dict_with_lock_update_if_present_updates_existing_value(self):
        state = DictWithLock()
        state.put("parent", set())

        self.assertTrue(state.update_if_present("parent", lambda operations: operations.add("chat")))

        self.assertEqual(state.pop("parent"), {"chat"})

    def test_dict_with_lock_update_if_present_blocks_parent_cleanup(self):
        state = DictWithLock()
        state.put("parent", set())
        updater_started = Event()
        release_updater = Event()

        def update(operations):
            updater_started.set()
            if not release_updater.wait(timeout=5):
                raise TimeoutError("Updater was not released")
            operations.add("chat")

        with ThreadPoolExecutor(max_workers=2) as pool:
            update_result = pool.submit(state.update_if_present, "parent", update)
            try:
                self.assertTrue(updater_started.wait(timeout=5))
                # Check the lock from another thread while the updater is paused.
                acquired = state._lock.acquire(blocking=False)  # pylint: disable=protected-access
                if acquired:
                    state._lock.release()  # pylint: disable=protected-access
                self.assertFalse(acquired)
                cleanup_result = pool.submit(state.pop, "parent")
                self.assertFalse(cleanup_result.done())
            finally:
                release_updater.set()

            self.assertTrue(update_result.result(timeout=5))
            self.assertEqual(cleanup_result.result(timeout=5), {"chat"})
        self.assertEqual(len(state), 0)

    def test_dict_with_lock_get_dict_returns_independent_values(self):
        state = DictWithLock()
        state.put("parent", {"chat"})

        snapshot = state.get_dict(frozenset)
        state.update_if_present("parent", lambda operations: operations.add("embeddings"))
        state.clear()

        self.assertEqual(snapshot, {"parent": frozenset({"chat"})})
        self.assertEqual(len(state), 0)

    def test_dict_with_lock_get_dict_handles_weak_reference_cleanup(self):
        # Run GC in a subprocess so a lock regression cannot hang the test suite.
        script = dedent(
            """
            import gc
            import weakref
            from unittest.mock import Mock
            from amazon.opentelemetry.distro.instrumentation.common.instrumentation_utils import DictWithLock

            gc.disable()
            def collect_and_map(span_ref):
                gc.collect()
                return span_ref() is None

            for get_snapshot in (False, True):
                state = DictWithLock()
                value = Mock()
                value.cycle = value
                value_ref = weakref.ref(value, lambda _: state.pop("span"))
                state.put("span", value_ref)
                del value

                if get_snapshot:
                    assert state.get_dict(collect_and_map) == {"span": True}
                else:
                    assert state.update_if_present("span", collect_and_map)
                assert value_ref() is None
                assert len(state) == 0
            """
        )
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=10, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_first_not_none_and_get_value(self):
        object_source = Mock()
        object_source.temperature = 0.0

        self.assertIs(first_not_none(None, False, True), False)
        self.assertEqual(get_value(object_source, "temperature"), 0.0)
        self.assertIs(get_value({"stream": False}, "stream"), False)

    def test_content_to_parts_openai_text_blocks(self):
        self.assertEqual(
            content_to_parts(
                [
                    {"type": "input_text", "text": "input"},
                    {"type": "output_text", "text": "output"},
                    {"type": "summary_text", "text": "summary"},
                ]
            ),
            [
                {"type": "text", "content": "input"},
                {"type": "text", "content": "output"},
                {"type": "text", "content": "summary"},
            ],
        )

    def test_serialize_basic_types(self):
        self.assertEqual(serialize_to_json_string({"key": "value"}), '{"key": "value"}')
        self.assertEqual(serialize_to_json_string([1, 2, 3]), "[1, 2, 3]")
        self.assertEqual(serialize_to_json_string("hello"), '"hello"')

    def test_serialize_depth_truncation(self):
        deep = {"a": {"b": {"c": "val"}}}
        result = serialize_to_json_string(deep, max_depth=2)
        self.assertIn("...", result)

    def test_serialize_unlimited_depth(self):
        deep = {"a": {"b": {"c": {"d": "value"}}}}
        self.assertEqual(json.loads(serialize_to_json_string(deep, max_depth=sys.maxsize)), deep)
        self.assertIn("...", serialize_to_json_string(deep, max_depth=2))

    def test_serialize_unlimited_depth_stops_on_self_reference(self):
        cyclic = {"name": "tool"}
        cyclic["self"] = cyclic
        self.assertEqual(serialize_to_json_string(cyclic, max_depth=sys.maxsize), '"..."')

    def test_serialize_nested_structures(self):
        data = {"items": [{"name": "test", "nested": {"deep": True}}]}
        result = serialize_to_json_string(data, max_depth=5)
        self.assertIn("test", result)

    def test_try_wrap_and_unwrap(self):
        call_count = [0]

        def wrapper(wrapped_fn, instance, args, kwargs):
            call_count[0] += 1
            return wrapped_fn(*args, **kwargs)

        self.assertTrue(try_wrap("json", "dumps", wrapper))
        json.dumps({"test": True})
        self.assertEqual(call_count[0], 1)
        try_unwrap(json, "dumps")

    def test_try_wrap_nonexistent_module(self):
        self.assertFalse(try_wrap("nonexistent_module_xyz_123", "func", lambda *a, **k: None))

    def test_try_wrap_with_should_wrap_false(self):
        self.assertFalse(try_wrap("json", "dumps", lambda *a, **k: None, should_wrap=lambda: False))

    def test_serialize_non_finite_floats_as_strings(self):
        data = {"inf": float("inf"), "neg": [float("-inf")], "nested": {"nan": (1.5, float("nan"))}}
        result = serialize_to_json_string(data)
        self.assertEqual(
            json.loads(result, parse_constant=self._reject_json_constant),
            {"inf": "Infinity", "neg": ["-Infinity"], "nested": {"nan": [1.5, "NaN"]}},
        )
        self.assertEqual(serialize_to_json_string(float("inf")), '"Infinity"')
        self.assertEqual(serialize_to_json_string(float("nan")), '"NaN"')

    @staticmethod
    def _reject_json_constant(constant: str) -> None:
        raise ValueError(f"{constant} is not valid JSON")

    def test_serialize_non_serializable(self):
        obj = object()
        result = serialize_to_json_string(obj)
        self.assertEqual(result, str(obj))

    def test_serialize_bytes_base64_encoded(self):
        raw = b"\x89PNG\r\n"
        expected = b64encode(raw).decode()
        self.assertEqual(serialize_to_json_string(raw), json.dumps(expected))

    def test_serialize_bytes_nested_in_structure(self):
        raw = b"\x89PNG"
        result = serialize_to_json_string({"parts": [{"type": "blob", "content": raw}]})
        self.assertIn(b64encode(raw).decode(), result)
        self.assertIn('"content"', result)

    def test_to_tool_attribute_value_dict_with_bytes_base64_encoded(self):
        raw = b"\x89PNG\r\n"
        result = to_tool_attribute_value({"parts": [{"type": "blob", "content": raw}]})
        self.assertEqual(json.loads(result), {"parts": [{"type": "blob", "content": b64encode(raw).decode()}]})

    def test_to_tool_attribute_value_primitives_kept_native(self):
        self.assertEqual(to_tool_attribute_value("Hello, World!"), "Hello, World!")
        self.assertEqual(to_tool_attribute_value(42), 42)
        self.assertEqual(to_tool_attribute_value(3.14), 3.14)
        self.assertEqual(to_tool_attribute_value(True), True)
        self.assertEqual(to_tool_attribute_value(b"raw"), b"raw")

    def test_to_tool_attribute_value_non_finite_floats_as_strings(self):
        result = to_tool_attribute_value({"score": float("nan"), "bounds": (float("-inf"), 1.5, float("inf"))})
        self.assertEqual(
            json.loads(result, parse_constant=self._reject_json_constant),
            {"score": "NaN", "bounds": ["-Infinity", 1.5, "Infinity"]},
        )
        # A bare float is a valid attribute value as it is
        self.assertTrue(math.isinf(to_tool_attribute_value(float("inf"))))

    def test_to_tool_attribute_value_self_reference(self):
        cyclic = {}
        cyclic["self"] = cyclic
        self.assertEqual(to_tool_attribute_value(cyclic), str(cyclic))

    def test_to_tool_attribute_value_none(self):
        self.assertIsNone(to_tool_attribute_value(None))

    def test_to_tool_attribute_value_dict_and_list_json_encoded(self):
        self.assertEqual(to_tool_attribute_value({"city": "Paris"}), '{"city":"Paris"}')
        self.assertEqual(to_tool_attribute_value([1, 2, 3]), "[1,2,3]")

    def test_to_tool_attribute_value_unserializable_falls_back_to_str(self):
        obj = object()
        self.assertEqual(to_tool_attribute_value(obj), str(obj))
        value = {"unsupported": obj}
        self.assertEqual(to_tool_attribute_value(value), str(value))

    def test_try_unwrap_not_wrapped(self):
        try_unwrap(json, "dumps")

    def test_try_unwrap_exception(self):
        try_unwrap("invalid", "x")

    def test_try_detach_invalid_token(self):
        token = context.attach(set_span_in_context(None))
        context.detach(token)
        try_detach(token)

    def test_skip_instrumentation_if_suppressed_allows_when_not_suppressed(self):
        call_count = [0]

        @skip_instrumentation_if_suppressed
        def my_callback(self):
            call_count[0] += 1

        my_callback(None)
        self.assertEqual(call_count[0], 1)

    def test_skip_instrumentation_if_suppressed_blocks_when_suppressed(self):
        call_count = [0]

        @skip_instrumentation_if_suppressed
        def my_callback(self):
            call_count[0] += 1

        token = context.attach(context.set_value(_SUPPRESS_INSTRUMENTATION_KEY, True))
        try:
            result = my_callback(None)
            self.assertIsNone(result)
            self.assertEqual(call_count[0], 0)
        finally:
            context.detach(token)
