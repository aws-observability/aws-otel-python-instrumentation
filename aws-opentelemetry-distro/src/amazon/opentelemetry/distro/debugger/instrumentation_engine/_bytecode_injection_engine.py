# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# pylint: disable=too-many-lines

"""
Bytecode injection engine for live debugger.

This module handles the injection of breakpoint calls into Python functions
using bytecode injection for Python 3.10-3.11.
"""

import asyncio
import inspect
import logging
import sys
import threading
import time
import traceback
from dataclasses import dataclass, field
from types import CodeType, FunctionType
from typing import Any, Dict, List, Optional, Set, Tuple

from amazon.opentelemetry.distro._utils import IS_BYTECODE_INSTALLED
from amazon.opentelemetry.distro.debugger._data_models import (
    DEFAULT_MAX_COLLECTION_WIDTH,
    DEFAULT_MAX_FIELDS_PER_OBJECT,
    DEFAULT_MAX_OBJECT_DEPTH,
    DEFAULT_MAX_STRING_LENGTH,
    CaptureConfig,
)
from amazon.opentelemetry.distro.debugger._function_wrapper import get_snapshot_emitter
from amazon.opentelemetry.distro.debugger._snapshot_models import (
    CapturedContext,
    CapturedThrowable,
    Captures,
    InstrumentationDetails,
    InstrumentationLocation,
    Snapshot,
    StackFrame,
    ThreadInfo,
    TraceContext,
)
from amazon.opentelemetry.distro.debugger._snapshot_serializer import SnapshotSerializer
from amazon.opentelemetry.distro.debugger._stack_utils import capture_stack_frames
from amazon.opentelemetry.distro.debugger.instrumentation_engine._instrumentation_engine import InstrumentationEngine
from amazon.opentelemetry.distro.debugger.instrumentation_engine._invocation_state import (
    InvocationState,
    InvocationStateStore,
    read_arguments,
)
from amazon.opentelemetry.distro.debugger.instrumentation_engine._undecorate import resolve_function_level_target
from opentelemetry import trace as otel_trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.semconv._incubating.attributes.deployment_attributes import DEPLOYMENT_ENVIRONMENT_NAME
from opentelemetry.semconv.resource import ResourceAttributes

logger = logging.getLogger(__name__)

# Global name for the breakpoint handler function injected into function globals
# (line-level breakpoints only).
_HANDLER_NAME = "_breakpoint_handler"
# Global name for the locals() builtin injected into function globals
# (line-level breakpoints only).
_LOCALS_NAME = "_breakpoint_locals"

# Attribute stamped on the symbol the manager hands us at enable time, pointing
# at the real (undecorated) function object whose state we keyed. disable reads
# it back to recover that exact object, so teardown is an identity lookup rather
# than a heuristic search over unrelated functions that share a module.
_RESOLVED_TARGET_ATTR = "__di_resolved_target__"

# Generator/coroutine teardown (close/GC, task cancel) — not reported as a throwable.
_LIFECYCLE_TEARDOWN_EXCEPTIONS = (GeneratorExit, asyncio.CancelledError)

# Import bytecode classes if available
if IS_BYTECODE_INSTALLED:
    from bytecode import Bytecode, Instr, Label, TryBegin, TryEnd
else:
    Bytecode = None  # type: ignore[misc, assignment]
    Instr = None  # type: ignore[misc, assignment]
    Label = None  # type: ignore[misc, assignment]
    TryBegin = None  # type: ignore[misc, assignment]
    TryEnd = None  # type: ignore[misc, assignment]


@dataclass
class InjectionState:
    """
    Tracks bytecode injection state for a function.

    The function's ``__code__`` is always derived from ``original_code`` (the true,
    never-rewritten code) plus whatever is currently configured:

        code = function_wrap(line_inject(original_code))

    where either layer is skipped when not configured. Enabling or disabling either
    kind of instrumentation rebuilds from ``original_code``; when neither remains the
    original code object is restored and the state is dropped.

    - original_code: To restore the function's original bytecode
    - function_ref: To access the function for restoration and cleanup
    - function_key: For constructing breakpoint_key in callback
    - line_numbers: Lines with armed line-level breakpoints (empty when none)
    - function_metadata: Populated only when function-level instrumentation
      is armed; line-only callers leave this None. Bag fields:
      module_name, qualified_name, capture_config, location_hash,
      instrumentation_type, file_path.
    """

    original_code: CodeType
    function_ref: Optional[FunctionType]
    function_key: str
    function_metadata: Optional[Dict[str, Any]] = None
    line_numbers: Set[int] = field(default_factory=set)


class BytecodeInjectionEngine(InstrumentationEngine):  # pylint: disable=too-many-instance-attributes
    """
    Bytecode injection engine for line-level debugging on Python 3.10-3.11.

    Safety guarantees:
    - Never crashes the application (comprehensive exception handling)
    - Stores original code for restoration
    - Thread-safe for concurrent operations
    - Gracefully degrades on errors
    - Function-level instrumentation adds no locals and no module globals to user
      code: the hooks are embedded as constants of the rewritten code object, so a
      frame still running rewritten code after disarm keeps a valid (no-op) hook.
    """

    def __init__(self):
        """Initialize the bytecode injection engine."""
        self._lock = threading.RLock()
        self._injection_states: Dict[int, InjectionState] = {}
        self._initialized = False
        # Callback for hit count tracking
        self._hit_count_callback = None
        # Re-entrancy guard for function-level handlers. Snapshot serialization
        # may invoke user __repr__ / OTel resource lookup; if either is itself
        # PROBE'd, the inner call must short-circuit on the same thread.
        self._function_reentrancy_guard = threading.local()
        # Per-invocation function-level state (start time, entry arguments), keyed
        # by id() of the executing frame; holds no reference to the frame or its
        # locals. Bounded; see _invocation_state.
        self._invocations = InvocationStateStore()
        # Maps (function_key, line_number) to location_hash for span events
        self._location_hashes: Dict[tuple, str] = {}
        # Maps (function_key, line_number) to CaptureConfig for filtering captured data
        self._capture_configs: Dict[tuple, CaptureConfig] = {}
        # Maps (function_key, 0) to "PROBE" or "BREAKPOINT" for function-level
        # snapshots. Presence of the key also means "function-level is armed for
        # function_key"; hooks running in stale code check it and no-op otherwise.
        self._instrumentation_types: Dict[tuple, str] = {}

        if not IS_BYTECODE_INSTALLED:
            logger.warning(
                "bytecode library not available. "
                "Debugger will not function on Python 3.10-3.11. "
                "Install with: pip install bytecode"
            )

    def initialize(self, hit_count_callback=None) -> None:
        """
        Initialize the bytecode injection engine.

        Args:
            hit_count_callback: Optional callback to be called when a breakpoint is hit
        """
        try:
            if not IS_BYTECODE_INSTALLED:
                logger.warning("Cannot initialize: bytecode library not available")
                return

            logger.debug(
                "BytecodeInjectionEngine initialized for Python %d.%d",
                sys.version_info.major,
                sys.version_info.minor,
            )
            self._initialized = True
            self._hit_count_callback = hit_count_callback
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Failed to initialize BytecodeInjectionEngine: %s", exc, exc_info=True)

    @staticmethod
    def supports_runtime() -> bool:
        """Check if bytecode injection is supported (Python 3.10-3.11)."""
        return (3, 10) <= sys.version_info < (3, 12) and IS_BYTECODE_INSTALLED

    def _build_code(self, state: InjectionState, line_numbers: Set[int], function_level: bool) -> Optional[CodeType]:
        """Build ``function_wrap(line_inject(original_code))`` for the given layers.

        Returns the original code object when neither layer is requested, and None
        when a requested layer could not be built (the caller leaves the function as is).
        """
        code = state.original_code
        if line_numbers:
            injected, _ = self._create_code_with_breakpoints(code, line_numbers, state.function_key)
            if injected is None:
                return None
            code = injected
        if function_level:
            wrapped = self._create_code_with_function_wrap(code, state.function_key)
            if wrapped is None:
                return None
            code = wrapped
        return code

    def _line_globals_still_needed(self, globals_obj: dict, excluding_id: int) -> bool:
        """True if another function sharing ``globals_obj`` still has line breakpoints armed.

        Only line-level injection loads _HANDLER_NAME / _LOCALS_NAME from module globals,
        so only those states keep the injected globals alive.
        """
        return any(
            other_id != excluding_id
            and other.line_numbers
            and other.function_ref is not None
            and other.function_ref.__globals__ is globals_obj
            for other_id, other in self._injection_states.items()
        )

    def enable_breakpoints_for_function(  # pylint: disable=too-many-locals
        self,
        code: CodeType,
        func: FunctionType,
        line_numbers: Set[int],
        function_key: str,
        line_location_hashes: Optional[Dict[int, str]] = None,
        line_capture_configs: Optional[Dict[int, Any]] = None,
    ) -> None:
        """
        Enable multiple breakpoints for a function atomically.

        Injects all breakpoints into the function's bytecode in a single operation.
        If function-level instrumentation is armed on the same function it is kept:
        the code is rebuilt from the original as function_wrap(line_inject(original)).

        Args:
            code: Code object of the function
            func: Function object (needed for bytecode injection)
            line_numbers: Set of line numbers to enable breakpoints on
            function_key: Function key (module.function) for constructing breakpoint_key
            line_location_hashes: Optional mapping of line_number -> location_hash for span events
        """
        if not self._initialized:
            logger.warning("Engine not initialized")
            return

        if not line_numbers:
            logger.debug("No line numbers provided, nothing to enable")
            return

        try:
            func_id = id(func)

            with self._lock:
                existing = self._injection_states.get(func_id)
                state = existing or InjectionState(original_code=code, function_ref=func, function_key=function_key)
                wanted_lines = set(state.line_numbers) | set(line_numbers)

                new_code = self._build_code(state, wanted_lines, state.function_metadata is not None)
                if new_code is None:
                    logger.warning("Failed to inject breakpoints for %s", function_key)
                    return

                if existing is None:
                    self._injection_states[func_id] = state
                    logger.debug("%s entry added to _injection_states for %s", func_id, function_key)
                state.line_numbers = wanted_lines

                # Install the globals the injected line-BP bytecode loads BEFORE the new
                # code becomes reachable, so a concurrent call can never hit a NameError.
                func.__globals__[_HANDLER_NAME] = self._breakpoint_handler
                func.__globals__[_LOCALS_NAME] = locals
                func.__code__ = new_code

                # Store location hashes and capture configs for each line
                if line_location_hashes:
                    for line_num, location_hash in line_location_hashes.items():
                        self._location_hashes[(function_key, line_num)] = location_hash
                if line_capture_configs:
                    for line_num, capture_config in line_capture_configs.items():
                        self._capture_configs[(function_key, line_num)] = capture_config

                logger.debug("Enabled breakpoints for %s at lines: %s", function_key, sorted(wanted_lines))

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error enabling breakpoints for %s: %s", function_key, exc, exc_info=True)

    def disable_breakpoints_for_function(self, code: CodeType, func: FunctionType) -> None:
        """
        Disable ALL line-level breakpoints for a function.

        This is an all-or-nothing operation for line-level breakpoints that:
        - Removes ALL active line breakpoints for the function
        - Restores the function to its original (uninstrumented) bytecode, or, when
          function-level instrumentation is still armed on the same function,
          rebuilds the code with only the function-level wrap
        - Cleans up injected globals and line-level engine state

        Args:
            code: Code object of the function
            func: Function object (needed for bytecode restoration)
        """
        if not self._initialized:
            logger.warning("Engine not initialized")
            return

        try:
            func_id = id(func)

            with self._lock:
                state = self._injection_states.get(func_id)
                if state is None:
                    logger.debug("No injection state for %s", code.co_name)
                    return

                function_key = state.function_key
                state.line_numbers = set()

                if state.function_metadata is not None:
                    # Keep function-level armed: rebuild without the line layer.
                    rebuilt = self._build_code(state, set(), True)
                    func.__code__ = rebuilt if rebuilt is not None else state.original_code
                    if rebuilt is None:
                        self._drop_function_level_locked(state)
                        del self._injection_states[func_id]
                else:
                    # Restore original code (removes all breakpoints)
                    func.__code__ = state.original_code
                    del self._injection_states[func_id]

                # Clean up injected globals, but only if no OTHER function sharing this
                # module's globals dict still has line breakpoints. Popping the handler
                # while a sibling is still instrumented would make the sibling's injected
                # LOAD_GLOBAL raise NameError inside user code.
                if not self._line_globals_still_needed(func.__globals__, func_id):
                    func.__globals__.pop(_HANDLER_NAME, None)
                    func.__globals__.pop(_LOCALS_NAME, None)

                # Clean up line-level location hashes and capture configs for this
                # function. Line 0 belongs to function-level instrumentation and is
                # managed by enable/disable_function_level_instrumentation.
                for key in [key for key in self._location_hashes if key[0] == function_key and key[1] != 0]:
                    del self._location_hashes[key]
                for key in [key for key in self._capture_configs if key[0] == function_key and key[1] != 0]:
                    del self._capture_configs[key]

                logger.debug("Disabled all line breakpoints for %s", function_key)

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error disabling breakpoints for %s: %s", code.co_name, exc, exc_info=True)

    def enable_function_level_instrumentation(  # pylint: disable=too-many-arguments,too-many-locals
        self,
        code: CodeType,
        func: FunctionType,
        function_key: str,
        module_name: str,
        qualified_name: str,
        capture_config: Optional[CaptureConfig] = None,
        location_hash: Optional[str] = None,
        instrumentation_type: Optional[str] = None,
    ) -> bool:
        """Arm function-level (PROBE / function-level BREAKPOINT) on `func`.

        Wraps the function body with entry/return/unwind hooks via in-place
        ``func.__code__`` mutation; handles plain functions and generators /
        coroutines / async generators (the wrap is spliced after the preamble).
        Line breakpoints already armed on the same function are preserved.

        The rewrite adds no local variables and no module globals: the hook
        callables are constants of the new code object, and per-invocation state
        lives in the engine keyed by the executing frame.

        Returns True on successful arm, False on rewrite failure or when the real
        user function cannot be identified (e.g. a decorator wrapper without
        ``functools.wraps``); the manager then falls back to the setattr wrapper.
        """
        if not self._initialized:
            return False

        # Resolve past decorator wrappers (functools.wraps, partial, closures)
        # to the real user function. Without this, instrumenting a decorated
        # symbol like `@login_required def my_view(...)` rewrites the
        # decorator's wrapper, not my_view, and snapshots report the wrong
        # location. Refuses (None) if no function with the requested name is found.
        outer_symbol = func  # the object the manager holds and will pass back to disable
        resolved = resolve_function_level_target(func, qualified_name, module_name)
        if resolved is None:
            logger.debug("Function-level target for %s could not be resolved; refusing engine arm", function_key)
            return False
        func = resolved
        code = func.__code__

        try:
            with self._lock:
                func_id = id(func)
                existing = self._injection_states.get(func_id)
                state = existing or InjectionState(original_code=code, function_ref=func, function_key=function_key)

                # Rebuild from the true original with the function-level wrap on top of
                # whatever line breakpoints are armed (idempotent re-arm with new config).
                new_code = self._build_code(state, state.line_numbers, True)
                if new_code is None:
                    return False

                # Publish config before the new code becomes reachable.
                if capture_config is not None:
                    self._capture_configs[(function_key, 0)] = capture_config
                else:
                    self._capture_configs.pop((function_key, 0), None)
                if location_hash:
                    self._location_hashes[(function_key, 0)] = location_hash
                else:
                    self._location_hashes.pop((function_key, 0), None)
                self._instrumentation_types[(function_key, 0)] = instrumentation_type or "PROBE"
                state.function_metadata = {
                    "module_name": module_name,
                    "qualified_name": qualified_name,
                    "capture_config": capture_config,
                    "location_hash": location_hash,
                    "instrumentation_type": instrumentation_type,
                    "file_path": code.co_filename,
                }
                if existing is None:
                    self._injection_states[func_id] = state

                func.__code__ = new_code

                # Stamp the outer symbol with a direct reference to the resolved target,
                # so disable can recover the exact keyed object by identity instead of
                # re-deriving or scanning. Best-effort: some callables reject setattr.
                if outer_symbol is not func:
                    try:
                        outer_symbol.__dict__[_RESOLVED_TARGET_ATTR] = func
                    except Exception:  # pylint: disable=broad-exception-caught
                        pass

                logger.debug("Armed function-level instrumentation for %s", function_key)
                return True

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error arming function-level instrumentation for %s: %s", function_key, exc, exc_info=True)
            return False

    def _drop_function_level_locked(self, state: InjectionState) -> None:
        """Forget function-level config for ``state`` and any in-flight invocations of it."""
        function_key = state.function_key
        self._capture_configs.pop((function_key, 0), None)
        self._location_hashes.pop((function_key, 0), None)
        self._instrumentation_types.pop((function_key, 0), None)
        state.function_metadata = None
        # Frames still running the rewritten code will call the (now no-op) hooks;
        # their recorded entries would otherwise only be released on their exit.
        self._invocations.discard_owner(function_key)

    def disable_function_level_instrumentation(self, code: CodeType, func: Optional[FunctionType] = None) -> None:
        """Disarm function-level instrumentation.

        Rebuilds the code from the original without the function-level wrap (keeping
        any line breakpoints armed independently on the same function), or restores the
        original ``__code__`` when nothing else is armed. Prunes function-level config
        and per-invocation entries. Frames still executing the rewritten code keep
        running it to completion; its embedded hooks become no-ops."""
        if not self._initialized:
            return
        if func is None:
            return
        try:
            with self._lock:
                # State is keyed by id(real_user_func). The manager passes back
                # the symbol it holds (often a decorator wrapper), so id(func)
                # may not be the key directly. Resolve to the exact keyed object
                # by identity — never by a co_name/globals heuristic, which would
                # collide with unrelated functions that share this module (they
                # all share co_filename and __globals__) and disarm the wrong one.
                func_id = id(func)
                state = self._injection_states.get(func_id)
                if state is None or state.function_metadata is None:
                    # The outer symbol carries a direct reference to the resolved
                    # target stamped at enable time; use it to recover the keyed
                    # object exactly.
                    target = func.__dict__.get(_RESOLVED_TARGET_ATTR) if hasattr(func, "__dict__") else None
                    if target is not None:
                        candidate = self._injection_states.get(id(target))
                        if candidate is not None and candidate.function_metadata is not None:
                            func_id = id(target)
                            state = candidate
                if state is None or state.function_metadata is None:
                    return  # not armed for function-level

                function_key = state.function_key
                self._drop_function_level_locked(state)

                target_func = state.function_ref
                if state.line_numbers:
                    rebuilt = self._build_code(state, state.line_numbers, False)
                    if target_func is not None:
                        target_func.__code__ = rebuilt if rebuilt is not None else state.original_code
                    if rebuilt is None:
                        state.line_numbers = set()
                        del self._injection_states[func_id]
                else:
                    if target_func is not None:
                        target_func.__code__ = state.original_code
                    del self._injection_states[func_id]

                logger.debug("Disarmed function-level instrumentation for %s", function_key)

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error disarming function-level instrumentation: %s", exc, exc_info=True)

    @staticmethod
    def _get_service_name():
        try:
            provider = otel_trace.get_tracer_provider()
            if isinstance(provider, TracerProvider) and hasattr(provider, "resource"):
                return provider.resource.attributes.get(ResourceAttributes.SERVICE_NAME)
        except Exception:  # pylint: disable=broad-exception-caught
            pass
        return None

    @staticmethod
    def _get_environment():
        try:
            provider = otel_trace.get_tracer_provider()
            if isinstance(provider, TracerProvider) and hasattr(provider, "resource"):
                attrs = provider.resource.attributes
                return attrs.get(DEPLOYMENT_ENVIRONMENT_NAME) or attrs.get(ResourceAttributes.DEPLOYMENT_ENVIRONMENT)
        except Exception:  # pylint: disable=broad-exception-caught
            pass
        return None

    def _breakpoint_handler(  # pylint: disable=too-many-locals
        self, function_key: str, line_number: int, local_vars: dict
    ) -> None:
        """
        Handler called from injected bytecode when breakpoint is hit.

        Produces a line-level Snapshot instead of a span event.

        Args:
            function_key: Fully qualified function name (e.g., "mymodule.MyClass.method")
            line_number: Line number of breakpoint
            local_vars: Local variables captured via locals() in injected bytecode
        """
        try:
            # Check rate limit FIRST — skip all expensive work if rate-limited
            if self._hit_count_callback:
                breakpoint_key = f"{function_key}:{line_number}"
                if not self._hit_count_callback(breakpoint_key):
                    return

            # Look up capture config for this breakpoint
            capture_config = self._capture_configs.get((function_key, line_number))

            # Apply capture_locals filtering:
            # None = field absent (do not capture locals)
            # [] = capture all locals
            # ["a", "b"] = capture only those
            capture_locals_list = capture_config.capture_locals if capture_config else None

            # Use per-breakpoint limits if available, otherwise defaults
            serializer = SnapshotSerializer(
                max_fields=capture_config.max_fields_per_object if capture_config else DEFAULT_MAX_FIELDS_PER_OBJECT,
                max_string_length=capture_config.max_string_length if capture_config else DEFAULT_MAX_STRING_LENGTH,
                max_depth=capture_config.max_object_depth if capture_config else DEFAULT_MAX_OBJECT_DEPTH,
                max_collection_size=(
                    capture_config.max_collection_width if capture_config else DEFAULT_MAX_COLLECTION_WIDTH
                ),
            )

            # Serialize local variables into CapturedValue map
            locals_captured = {}
            if capture_locals_list is not None and local_vars:
                try:
                    # Filter out functions, modules, classes, etc.
                    filtered = {
                        k: v
                        for k, v in local_vars.items()
                        if not (
                            inspect.isfunction(v)
                            or inspect.ismodule(v)
                            or inspect.isclass(v)
                            or inspect.ismethod(v)
                            or inspect.isbuiltin(v)
                        )
                    }
                    # Filter by capture_locals list if specific names given
                    if len(capture_locals_list) > 0:
                        filtered = {k: v for k, v in filtered.items() if k in capture_locals_list}
                    locals_captured = serializer.serialize_variables(filtered)
                except Exception as exc:  # pylint: disable=broad-exception-caught
                    logger.debug("Failed to capture variables at %s:%s: %s", function_key, line_number, exc)

            # Build line-level captures
            line_context = CapturedContext(locals=locals_captured if locals_captured else None)
            captures = Captures(lines={line_number: line_context})

            # Build instrumentation details
            location_hash = self._location_hashes.get((function_key, line_number), "")
            method_name = function_key.split(".")[-1]
            module_parts = function_key.split(".")
            code_unit = ".".join(module_parts[:-1]) if len(module_parts) > 1 else function_key
            class_name = code_unit  # For Python, className = module path

            instrumentation = InstrumentationDetails(
                location=InstrumentationLocation(
                    code_unit=code_unit,
                    class_name=class_name,
                    method_name=method_name,
                    line_number=line_number,
                    language="python",
                ),
            )

            # Read current OTel trace context
            trace_ctx = None
            try:
                span = otel_trace.get_current_span()
                if span and span.get_span_context().is_valid:
                    ctx = span.get_span_context()
                    trace_ctx = TraceContext(
                        trace_id=format(ctx.trace_id, "032x"),
                        span_id=format(ctx.span_id, "016x"),
                    )
            except Exception:  # pylint: disable=broad-exception-caught
                pass

            # Thread info
            current_thread = threading.current_thread()
            thread_info = ThreadInfo(id=threading.get_ident(), name=current_thread.name)

            # Stack trace (only if configured — stack walk is expensive)
            stack = None
            if capture_config and capture_config.capture_stack_trace:
                stack = capture_stack_frames(capture_config.max_stack_frames)

            snapshot = Snapshot(
                timestamp=int(time.time() * 1000),
                location_hash=location_hash or None,
                service=self._get_service_name(),
                environment=self._get_environment(),
                instrumentation=instrumentation,
                trace=trace_ctx,
                thread=thread_info,
                stack=stack,
                captures=captures,
                instrumentation_type="BREAKPOINT",  # Line-level is always BREAKPOINT
            )

            # Emit snapshot (rate limit already checked at top of handler)
            try:
                emitter = get_snapshot_emitter()
                if emitter:
                    emitter.emit_snapshot(snapshot)
            except Exception:  # pylint: disable=broad-exception-caught
                pass

            logger.debug("Created line snapshot for breakpoint at %s:%s", function_key, line_number)

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error in breakpoint handler at %s:%s: %s", function_key, line_number, exc, exc_info=True)

    # Function-level (PROBE / function-level BREAKPOINT) runtime hooks.
    #
    # The rewritten code calls these three bound methods directly; they are embedded
    # as constants of the rewritten code object (LOAD_CONST), never looked up through
    # module globals. A frame that keeps running rewritten code after the function
    # was disarmed therefore always has a valid hook, which simply finds no armed
    # config / no recorded entry and returns.
    #
    # Each hook is called from the instrumented frame, so sys._getframe(1) is that
    # frame. Per-invocation state is keyed by its id() (stable for the whole
    # invocation, across generator/coroutine suspension and threads); the frame
    # itself is never retained. All hooks short-circuit on the per-thread reentrancy
    # guard so user __repr__ / OTel resource lookup invoked during snapshot
    # serialization cannot recursively re-enter the handler chain on the same thread.
    # None of them may raise into user code.

    def _function_entry_hook(self, function_key: str) -> None:
        """Function entry: rate-limit check, start time, argument capture.

        Every path either records a fresh entry for this frame or discards whatever is
        stored at its id, so a stale entry can never be attributed to this invocation."""
        frame = None
        recorded = False
        try:
            frame = sys._getframe(1)  # pylint: disable=protected-access
            if getattr(self._function_reentrancy_guard, "active", False):
                return
            if (function_key, 0) not in self._instrumentation_types:
                return  # stale rewritten code still running after disarm
            start_ns = time.time_ns()
            self._function_reentrancy_guard.active = True
            try:
                # Hit-count / rate-limit gate first: skip all capture work when limited.
                if self._hit_count_callback and not self._hit_count_callback(f"{function_key}:0"):
                    return
                entry_context = self._build_entry_context(function_key, frame)
                self._invocations.record(frame, function_key, function_key, start_ns, entry_context)
                recorded = True
            finally:
                self._function_reentrancy_guard.active = False
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.debug("Error in function entry hook for %s: %s", function_key, exc)
        finally:
            if frame is not None and not recorded:
                try:
                    self._invocations.discard(frame)
                except Exception:  # pylint: disable=broad-exception-caught
                    pass
            del frame

    def _function_exit_hook(self, retval: Any) -> None:
        """Normal return: emit the snapshot for the invocation recorded at entry."""
        frame = None
        try:
            frame = sys._getframe(1)  # pylint: disable=protected-access
            state = self._invocations.pop(frame)
            if state is None or getattr(self._function_reentrancy_guard, "active", False):
                return
            self._function_reentrancy_guard.active = True
            try:
                self._handle_function_event(state, retval=retval, thrown=None)
            finally:
                self._function_reentrancy_guard.active = False
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error in function exit hook: %s", exc, exc_info=True)
        finally:
            del frame

    def _function_unwind_hook(self, exc_value: BaseException) -> None:
        """Exception escaping the function: emit the snapshot with the throwable.

        The exception object is passed by the rewritten code (it is not read from
        sys.exc_info(), and the thread's handled-exception state is never touched)."""
        frame = None
        try:
            frame = sys._getframe(1)  # pylint: disable=protected-access
            state = self._invocations.pop(frame)
            if state is None or getattr(self._function_reentrancy_guard, "active", False):
                return
            if isinstance(exc_value, _LIFECYCLE_TEARDOWN_EXCEPTIONS):
                return
            self._function_reentrancy_guard.active = True
            try:
                thrown = (type(exc_value), exc_value, getattr(exc_value, "__traceback__", None))
                self._handle_function_event(state, retval=None, thrown=thrown)
            finally:
                self._function_reentrancy_guard.active = False
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error in function unwind hook: %s", exc, exc_info=True)
        finally:
            del frame

    def _build_entry_context(self, function_key: str, frame: Any) -> Optional[CapturedContext]:
        """Filter & serialize the function's arguments at function entry.

        Only parameters of the function are considered (positional, keyword-only,
        *args, **kwargs); other locals, cell and free variables are never reported as
        arguments. Function-entry capture is keyed by ``capture_arguments`` (None =
        don't capture, [] = all, [names] = named only) — the same field the
        sys.monitoring engine reads. (Line-level breakpoints use the separate
        ``capture_locals`` field; the two must not be conflated, or a PROBE that
        sets only ``capture_arguments`` would capture nothing.)"""
        capture_config = self._capture_configs.get((function_key, 0))
        capture_arguments_list = capture_config.capture_arguments if capture_config else None
        if capture_arguments_list is None:
            return None

        serializer = SnapshotSerializer(
            max_fields=capture_config.max_fields_per_object if capture_config else DEFAULT_MAX_FIELDS_PER_OBJECT,
            max_string_length=capture_config.max_string_length if capture_config else DEFAULT_MAX_STRING_LENGTH,
            max_depth=capture_config.max_object_depth if capture_config else DEFAULT_MAX_OBJECT_DEPTH,
            max_collection_size=capture_config.max_collection_width if capture_config else DEFAULT_MAX_COLLECTION_WIDTH,
        )

        try:
            arguments_dict = read_arguments(frame)
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.debug("Failed to read entry args for %s: %s", function_key, exc)
            arguments_dict = {}
        filtered = {
            k: v
            for k, v in arguments_dict.items()
            if not (
                inspect.isfunction(v)
                or inspect.ismodule(v)
                or inspect.isclass(v)
                or inspect.ismethod(v)
                or inspect.isbuiltin(v)
            )
        }
        if len(capture_arguments_list) > 0:
            filtered = {k: v for k, v in filtered.items() if k in capture_arguments_list}
        try:
            arguments = serializer.serialize_variables(filtered)
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.debug("Failed to serialize entry args for %s: %s", function_key, exc)
            arguments = {}
        return CapturedContext(arguments=arguments if arguments else None)

    def _handle_function_event(  # pylint: disable=too-many-locals
        self,
        state: InvocationState,
        retval: Any,
        thrown: Optional[Tuple[Any, Any, Any]],
    ) -> None:
        """Build and emit a function-level Snapshot. Mutually exclusive:
        retval is set on the normal path, thrown on the exception path.

        The hit-count / rate-limit decision was already made at entry (an
        invocation is only recorded when capture was allowed)."""
        function_key = state.function_key
        if (function_key, 0) not in self._instrumentation_types:
            return  # disarmed while this invocation was in flight

        capture_config = self._capture_configs.get((function_key, 0))
        location_hash = self._location_hashes.get((function_key, 0))

        instrumentation_type = self._instrumentation_types.get((function_key, 0), "PROBE")

        method_name = function_key.split(".")[-1]
        module_parts = function_key.split(".")
        code_unit = ".".join(module_parts[:-1]) if len(module_parts) > 1 else function_key
        instrumentation = InstrumentationDetails(
            location=InstrumentationLocation(
                code_unit=code_unit,
                class_name=code_unit,
                method_name=method_name,
                line_number=0,
                language="python",
            ),
        )

        # Build return_context: either a serialized return value or a
        # CapturedThrowable with the live exception's type/message/stack.
        return_context: Optional[CapturedContext] = None
        if thrown is not None:
            exc_type, exc_value, exc_tb = thrown
            return_context = CapturedContext(throwable=self._build_throwable(exc_type, exc_value, exc_tb))
        elif capture_config and capture_config.capture_return:
            try:
                serializer = SnapshotSerializer(
                    max_fields=capture_config.max_fields_per_object,
                    max_string_length=capture_config.max_string_length,
                    max_depth=capture_config.max_object_depth,
                    max_collection_size=capture_config.max_collection_width,
                )
                return_context = CapturedContext(return_value=serializer.serialize(retval))
            except Exception as exc:  # pylint: disable=broad-exception-caught
                logger.debug("Failed to serialize return value for %s: %s", function_key, exc)

        captures = Captures(entry=state.entry_context, return_context=return_context)

        trace_ctx = None
        try:
            span = otel_trace.get_current_span()
            if span and span.get_span_context().is_valid:
                ctx = span.get_span_context()
                trace_ctx = TraceContext(
                    trace_id=format(ctx.trace_id, "032x"),
                    span_id=format(ctx.span_id, "016x"),
                )
        except Exception:  # pylint: disable=broad-exception-caught
            pass

        current_thread = threading.current_thread()
        thread_info = ThreadInfo(id=threading.get_ident(), name=current_thread.name)

        stack = None
        if capture_config and capture_config.capture_stack_trace:
            stack = capture_stack_frames(capture_config.max_stack_frames)

        start_ns = state.start_ns
        duration_ns = max(0, time.time_ns() - start_ns) if start_ns else 0

        snapshot = Snapshot(
            timestamp=int(time.time() * 1000),
            location_hash=location_hash or None,
            service=self._get_service_name(),
            environment=self._get_environment(),
            instrumentation=instrumentation,
            trace=trace_ctx,
            thread=thread_info,
            stack=stack,
            captures=captures,
            instrumentation_type=instrumentation_type,
            duration=duration_ns // 1_000_000 if duration_ns else None,
        )

        try:
            emitter = get_snapshot_emitter()
            if emitter:
                emitter.emit_snapshot(snapshot)
        except Exception:  # pylint: disable=broad-exception-caught
            pass

        logger.debug("Emitted function-level snapshot for %s (thrown=%s)", function_key, thrown is not None)

    @staticmethod
    def _build_throwable(
        exc_type: Optional[type],
        exc_value: Optional[BaseException],
        exc_tb: Optional[Any],
    ) -> Optional[CapturedThrowable]:
        """Materialize a CapturedThrowable. Merges the in-function traceback
        (extract_tb) with the caller chain (extract_stack), reversed so the
        throw site appears first."""
        if exc_type is None or exc_value is None:
            return None
        try:
            in_func: List[StackFrame] = []
            if exc_tb is not None:
                for frame_summary in traceback.extract_tb(exc_tb):
                    in_func.append(
                        StackFrame(
                            file_name=frame_summary.filename,
                            function=frame_summary.name,
                            line_number=frame_summary.lineno or 0,
                        )
                    )
            caller: List[StackFrame] = []
            for frame_summary in traceback.extract_stack():
                caller.append(
                    StackFrame(
                        file_name=frame_summary.filename,
                        function=frame_summary.name,
                        line_number=frame_summary.lineno or 0,
                    )
                )
            stacktrace = list(reversed(in_func)) + list(reversed(caller))
            return CapturedThrowable(
                type=exc_type.__name__,
                message=str(exc_value) if exc_value is not None else "",
                stacktrace=stacktrace,
            )
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.debug("Failed to build throwable: %s", exc)
            return None

    def _create_code_with_breakpoints(
        self, code: CodeType, line_numbers: Set[int], function_key: str
    ) -> tuple[Optional[CodeType], Set[int]]:
        """
        Create a new code object with breakpoint handler calls inserted at specified lines.
        Breakpoints are inserted BEFORE the target line executes.

        Note: This function does not modify the original code object.

        Args:
            code: Original code object
            line_numbers: Set of line numbers to insert breakpoints at
            function_key: Fully qualified function name (e.g., "mymodule.MyClass.method")

        Returns:
            Tuple of (new_code, injected_lines):
            - new_code: New code object with breakpoints, or None on failure
            - injected_lines: Set of lines where breakpoints were successfully inserted
        """
        try:
            bc = Bytecode.from_code(code)
            new_instructions = []
            injected_lines = set()

            for instr in bc:
                # Check if we should inject BEFORE this instruction
                if hasattr(instr, "lineno") and instr.lineno in line_numbers and instr.lineno not in injected_lines:

                    # Generate and inject breakpoint instructions BEFORE the line
                    bp_instructions = self._create_breakpoint_instructions(function_key, instr.lineno)

                    if bp_instructions:
                        new_instructions.extend(bp_instructions)
                        injected_lines.add(instr.lineno)
                        logger.debug("Injected breakpoint BEFORE line %s in %s", instr.lineno, code.co_name)

                # Add original instruction AFTER breakpoint
                new_instructions.append(instr)

            # Report missing lines
            missing_lines = line_numbers - injected_lines
            if missing_lines:
                logger.warning(
                    "Could not inject breakpoints at lines %s in %s. Lines may not have executable code.",
                    sorted(missing_lines),
                    code.co_name,
                )

            if not injected_lines:
                logger.warning("No breakpoints were injected in %s", code.co_name)
                return None, set()

            # Create new bytecode and convert to code object
            new_bc = bc.copy()
            new_bc.clear()
            new_bc.extend(new_instructions)

            return new_bc.to_code(), injected_lines

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error injecting bytecode for %s: %s", code.co_name, exc, exc_info=True)
            return None, set()

    def _create_breakpoint_instructions(self, function_key: str, line_number: int) -> Optional[list]:
        """
        Create version-specific breakpoint instructions.

        Args:
            function_key: Fully qualified function name (e.g., "mymodule.MyClass.method")
            line_number: Line number of the breakpoint

        Returns:
            List of bytecode.Instr objects, or None on error
        """
        try:
            if sys.version_info >= (3, 11):
                return self._create_breakpoint_instructions_py311(function_key, line_number)
            if sys.version_info >= (3, 10):
                return self._create_breakpoint_instructions_py310(function_key, line_number)
            logger.error("Unsupported Python version: %s", sys.version_info)
            return None
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error creating breakpoint instructions: %s", exc, exc_info=True)
            return None

    @staticmethod
    def _create_breakpoint_instructions_py311(function_key: str, line_number: int) -> list:
        """
        Create Python 3.11-specific breakpoint instructions.

        Generates bytecode that calls:
        _breakpoint_handler(function_key, line_number, locals())

        Python 3.11 calling convention:
        - PUSH_NULL (for method calls)
        - LOAD_GLOBAL (load _breakpoint_handler)
        - LOAD_CONST (load arguments)
        - LOAD_GLOBAL + PRECALL + CALL (call locals())
        - PRECALL + CALL (call handler)
        - POP_TOP (discard return value)
        """
        return [
            # Setup for method call (_breakpoint_handler)
            Instr("PUSH_NULL"),
            Instr("LOAD_GLOBAL", (False, _HANDLER_NAME)),
            # Load arguments for handler
            Instr("LOAD_CONST", function_key),  # Arg 1: function_key
            Instr("LOAD_CONST", line_number),  # Arg 2: line_number
            # Call locals() to get local variables as Arg 3
            Instr("LOAD_GLOBAL", (True, _LOCALS_NAME)),  # Load locals builtin
            Instr("PRECALL", 0),  # Prepare call to locals() with 0 args
            Instr("CALL", 0),  # Call locals() -> returns dict
            # Call the handler with 3 arguments
            Instr("PRECALL", 3),  # Prepare call to handler with 3 args
            Instr("CALL", 3),  # Call handler(function_key, line_number, locals_dict)
            # Discard return value (handler returns None)
            Instr("POP_TOP"),
        ]

    @staticmethod
    def _create_breakpoint_instructions_py310(function_key: str, line_number: int) -> list:
        """
        Create Python 3.10-specific breakpoint instructions.

        Generates bytecode that calls:
        _breakpoint_handler(function_key, line_number, locals())

        Python 3.10 calling convention:
        - LOAD_GLOBAL (load _breakpoint_handler)
        - LOAD_CONST (load arguments)
        - LOAD_GLOBAL + CALL_FUNCTION (call locals())
        - CALL_FUNCTION (call handler)
        - POP_TOP (discard return value)
        """
        return [
            # Load the breakpoint handler function
            Instr("LOAD_GLOBAL", _HANDLER_NAME),
            # Load arguments for handler
            Instr("LOAD_CONST", function_key),  # Arg 1: function_key
            Instr("LOAD_CONST", line_number),  # Arg 2: line_number
            # Call locals() to get local variables as Arg 3
            Instr("LOAD_GLOBAL", _LOCALS_NAME),  # Load locals builtin
            Instr("CALL_FUNCTION", 0),  # Call locals() -> returns dict
            # Call the handler with 3 arguments
            Instr("CALL_FUNCTION", 3),  # Call handler(function_key, line_number, locals_dict)
            # Discard return value (handler returns None)
            Instr("POP_TOP"),
        ]

    # Function-level instrumentation bytecode rewrite.
    #
    # The rewrite never adds local variables (co_varnames / co_nlocals are unchanged,
    # so locals() and frame.f_locals only show user names) and never references module
    # globals: the three hooks are bound methods loaded with LOAD_CONST. The return
    # value and the escaping exception are passed to the hooks straight from the value
    # stack. The thread's handled-exception state (sys.exc_info()) is never modified.

    def _create_code_with_function_wrap(
        self,
        code: CodeType,
        function_key: str,
    ) -> Optional[CodeType]:
        """Wrap a function body with entry / exit / unwind hooks.

        Returns the new code object on success, None on failure or refusal.

        Bytecode shape (3.10):
            [GEN_START]                       (generators / coroutines only)
            SETUP_FINALLY @handler_label
            LOAD_CONST entry_hook; LOAD_CONST function_key; CALL_FUNCTION 1; POP_TOP
            <user body, with each RETURN_VALUE replaced by:
                DUP_TOP                       [retval, retval]
                LOAD_CONST exit_hook
                ROT_TWO
                CALL_FUNCTION 1
                POP_TOP                       [retval]
                POP_BLOCK
                RETURN_VALUE
            >
            handler_label:                    [.., tb, value, type] (pushed by the runtime)
                DUP_TOP_TWO; POP_TOP          [.., tb, value, type, value]
                LOAD_CONST unwind_hook; ROT_TWO; CALL_FUNCTION 1; POP_TOP
                RERAISE 1
        """
        if sys.version_info >= (3, 11):
            return self._create_code_with_function_wrap_311(code, function_key)
        if not (3, 10) <= sys.version_info < (3, 11):
            return None

        try:
            bc = Bytecode.from_code(code)

            # GEN_START must stay first on a 3.10 generator/coroutine; splice after it.
            preamble_end = 0
            for instr in bc:
                if isinstance(instr, Instr) and instr.name == "GEN_START":
                    preamble_end += 1
                else:
                    break

            handler_label = Label()
            new_instructions = list(bc[:preamble_end])
            new_instructions.append(Instr("SETUP_FINALLY", handler_label))
            new_instructions.extend(self._build_function_entry_call_310(function_key))
            for instr in bc[preamble_end:]:
                if isinstance(instr, Instr) and instr.name == "RETURN_VALUE":
                    new_instructions.extend(self._build_function_exit_call_310())
                else:
                    new_instructions.append(instr)

            # Append unwind handler at end.
            new_instructions.append(handler_label)
            new_instructions.extend(self._build_function_unwind_call_310())

            new_bc = bc.copy()
            new_bc.clear()
            new_bc.extend(new_instructions)
            new_code = new_bc.to_code()
            if new_code.co_varnames != code.co_varnames or new_code.co_nlocals != code.co_nlocals:
                logger.debug("Function-level rewrite of %s changed the locals layout; refusing", code.co_name)
                return None
            return new_code

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error wrapping function %s with function-level hooks: %s", code.co_name, exc, exc_info=True)
            return None

    # Bytecode template helpers, paired by event family. 3.10 builders use
    # CALL_FUNCTION and a SETUP_FINALLY-based exception path; 3.11 builders use
    # PUSH_NULL + PRECALL/CALL and a PEP 657 exception_table-based exception path.

    # ---- entry call: entry_hook(function_key); result discarded.

    def _build_function_entry_call_310(self, function_key: str) -> list:
        return [
            Instr("LOAD_CONST", self._function_entry_hook),
            Instr("LOAD_CONST", function_key),
            Instr("CALL_FUNCTION", 1),
            Instr("POP_TOP"),
        ]

    def _build_function_entry_call_311(self, function_key: str) -> list:
        return [
            Instr("PUSH_NULL"),
            Instr("LOAD_CONST", self._function_entry_hook),
            Instr("LOAD_CONST", function_key),
            Instr("PRECALL", 1),
            Instr("CALL", 1),
            Instr("POP_TOP"),
        ]

    # ---- exit call: replaces RETURN_VALUE; exit_hook(retval) with retval kept on
    # the value stack, then RETURN_VALUE.

    def _build_function_exit_call_310(self) -> list:
        """POP_BLOCK must come BEFORE the final RETURN_VALUE so the
        SETUP_FINALLY block is unwound on the normal path."""
        return [
            Instr("DUP_TOP"),  # [retval, retval]
            Instr("LOAD_CONST", self._function_exit_hook),  # [retval, retval, hook]
            Instr("ROT_TWO"),  # [retval, hook, retval]
            Instr("CALL_FUNCTION", 1),  # [retval, None]
            Instr("POP_TOP"),  # [retval]
            Instr("POP_BLOCK"),
            Instr("RETURN_VALUE"),
        ]

    def _build_function_exit_call_311(self) -> list:
        """No POP_BLOCK on 3.11 — protected regions live in co_exceptiontable,
        not on a runtime block stack."""
        return [
            Instr("PUSH_NULL"),  # [retval, NULL]
            Instr("LOAD_CONST", self._function_exit_hook),  # [retval, NULL, hook]
            Instr("COPY", 3),  # [retval, NULL, hook, retval]
            Instr("PRECALL", 1),
            Instr("CALL", 1),  # [retval, None]
            Instr("POP_TOP"),  # [retval]
            Instr("RETURN_VALUE"),
        ]

    # ---- unwind call: handler body — unwind_hook(exc) then re-raise.

    def _build_function_unwind_call_310(self) -> list:
        """SETUP_FINALLY handler body.

        On entry the runtime has pushed the previous exception triple and the new
        one: [..., prev_tb, prev_value, prev_type, tb, value, type]. The value is
        passed to the hook; RERAISE then pops the new triple and re-raises it, and
        unwinding the EXCEPT_HANDLER block restores the previous exception state.
        RERAISE 1 restores f_lasti to the instruction that raised, exactly like the
        compiler-generated ``finally`` re-raise, so f_lineno stays correct."""
        return [
            Instr("DUP_TOP_TWO"),  # [.., tb, value, type, value, type]
            Instr("POP_TOP"),  # [.., tb, value, type, value]
            Instr("LOAD_CONST", self._function_unwind_hook),
            Instr("ROT_TWO"),  # [.., tb, value, type, hook, value]
            Instr("CALL_FUNCTION", 1),
            Instr("POP_TOP"),  # [.., tb, value, type]
            Instr("RERAISE", 1),
        ]

    def _build_function_unwind_call_311(self) -> list:
        """Shared except-label foot for the N adjacent outer protected regions.

        With push_lasti=True the handler is entered with stack [..., lasti, exc].
        The exception is passed to the hook as an argument; PUSH_EXC_INFO is NOT
        used, so the thread's handled-exception state (sys.exc_info()) is never
        changed and no POP_EXCEPT is needed. RERAISE 1 pops exc, then pops lasti and
        restores f_lasti from it, so the frame's line number and the traceback stay
        exactly as if the exception had propagated without the wrap."""
        return [
            Instr("PUSH_NULL"),  # [..., lasti, exc, NULL]
            Instr("LOAD_CONST", self._function_unwind_hook),  # [..., lasti, exc, NULL, hook]
            Instr("COPY", 3),  # [..., lasti, exc, NULL, hook, exc]
            Instr("PRECALL", 1),
            Instr("CALL", 1),  # [..., lasti, exc, None]
            Instr("POP_TOP"),  # [..., lasti, exc]
            Instr("RERAISE", 1),
        ]

    def _create_code_with_function_wrap_311(  # pylint: disable=too-many-locals
        self,
        code: CodeType,
        function_key: str,
    ) -> Optional[CodeType]:
        """3.11 function-level rewrite via PEP 657 exception_table.

        Algorithm:
          1. Keep the preamble (RESUME 0 plus any COPY_FREE_VARS / MAKE_CELL /
             RETURN_GENERATOR) first so closures and free-vars are set up before
             our entry hook fires.
          2. Open an outer TryBegin(handler_label, push_lasti=True) and emit the
             entry call inside it.
          3. Splice-walk the user instruction stream: on every user TryBegin
             close our outer region with TryEnd before it; on the matching
             user TryEnd reopen with a fresh TryBegin after it. This produces
             N adjacent (never nested) outer regions all targeting one shared
             handler label.
          4. Replace each user RETURN_VALUE with the exit-call sequence.
          5. Close the final outer region with TryEnd, append the handler
             label, and emit the unwind foot (call unwind hook, RERAISE 1).
          6. Build via Bytecode.to_code(compute_exception_stack_depths=True).

        Returns the new code object on success, None on refusal/failure.
        """
        try:
            bc = Bytecode.from_code(code)

            # Splice after the contiguous preamble run only (a generator/coroutine
            # has a second RESUME after each yield/await; stop at the first
            # non-preamble instruction).
            preamble_end = 0
            for instr in bc:
                if isinstance(instr, Instr) and instr.name in (
                    "RESUME",
                    "COPY_FREE_VARS",
                    "MAKE_CELL",
                    "RETURN_GENERATOR",
                    "POP_TOP",
                ):
                    preamble_end += 1
                else:
                    break

            handler_label = Label()

            new_instructions: list = []

            # Copy preamble unchanged.
            new_instructions.extend(bc[:preamble_end])

            # Open outer protected region, then the entry call (inside it, so an
            # entry recorded just before an asynchronous exception is still popped
            # by the unwind hook).
            current_outer_begin = TryBegin(handler_label, push_lasti=True)
            new_instructions.append(current_outer_begin)
            new_instructions.extend(self._build_function_entry_call_311(function_key))

            # Splice-walk body: maintain "outer is open" invariant by closing
            # our outer region before each user TryBegin and reopening after
            # the matching user TryEnd. Replace RETURN_VALUE with exit-call
            # sequence. Each TryEnd needs a reference to the matching
            # TryBegin — for outer closes we pass our current_outer_begin;
            # user TryEnd objects already carry their own back-reference and
            # are passed through unchanged.
            for instr in bc[preamble_end:]:
                if isinstance(instr, TryBegin):
                    # Close outer before user try, then emit user TryBegin.
                    new_instructions.append(TryEnd(current_outer_begin))
                    new_instructions.append(instr)
                elif isinstance(instr, TryEnd):
                    # Pass user TryEnd through, then reopen outer.
                    new_instructions.append(instr)
                    current_outer_begin = TryBegin(handler_label, push_lasti=True)
                    new_instructions.append(current_outer_begin)
                elif isinstance(instr, Instr) and instr.name == "RETURN_VALUE":
                    new_instructions.extend(self._build_function_exit_call_311())
                else:
                    new_instructions.append(instr)

            # Close the final outer protected region.
            new_instructions.append(TryEnd(current_outer_begin))

            # Handler label + foot.
            new_instructions.append(handler_label)
            new_instructions.extend(self._build_function_unwind_call_311())

            new_bc = bc.copy()
            new_bc.clear()
            new_bc.extend(new_instructions)
            new_code = new_bc.to_code(compute_exception_stack_depths=True)
            if new_code.co_varnames != code.co_varnames or new_code.co_nlocals != code.co_nlocals:
                logger.debug("Function-level rewrite of %s changed the locals layout; refusing", code.co_name)
                return None
            return new_code

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.debug(
                "Error wrapping function %s with 3.11 function-level hooks: %s",
                code.co_name,
                exc,
                exc_info=True,
            )
            return None

    def cleanup(self) -> None:
        """
        Clean up all bytecode modifications and restore original code.

        Restores all modified functions to their original state and cleans up
        injected globals. Never raises exceptions.

        This method iterates through all injection states and calls the same
        restoration logic used by disable_breakpoints_for_function.
        """
        try:
            if not self._initialized:
                logger.debug("Engine not initialized, nothing to clean up")
                return

            with self._lock:
                # Restore all modified functions
                restored_count = 0
                failed_count = 0

                for _, state in list(self._injection_states.items()):
                    try:
                        if state.function_ref and state.original_code:
                            # Restore original code (same logic as disable_breakpoints_for_function)
                            state.function_ref.__code__ = state.original_code

                            # Clean up injected globals (line-level breakpoints only)
                            state.function_ref.__globals__.pop(_HANDLER_NAME, None)
                            state.function_ref.__globals__.pop(_LOCALS_NAME, None)

                            restored_count += 1
                            logger.debug("Restored function %s", state.original_code.co_name)

                    except Exception as exc:  # pylint: disable=broad-exception-caught
                        failed_count += 1
                        logger.warning("Failed to restore function during cleanup: %s", exc, exc_info=True)
                        # Continue cleanup even if one function fails
                        continue

                # Clear all state
                self._injection_states.clear()
                self._location_hashes.clear()
                self._capture_configs.clear()
                self._instrumentation_types.clear()
                self._invocations.clear()

                logger.debug(
                    "BytecodeInjectionEngine cleaned up: %d functions restored, %d failed", restored_count, failed_count
                )

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Error during cleanup: %s", exc, exc_info=True)
        finally:
            with self._lock:
                self._initialized = False
                self._hit_count_callback = None
