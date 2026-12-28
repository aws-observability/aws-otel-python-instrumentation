# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""
Per-invocation state for function-level instrumentation (PROBE / function-level BREAKPOINT).

Both engines need to carry data from a function's entry to its exit (start timestamp and
the arguments serialized at entry). That data must not live in the user's frame (no
injected locals: they would be visible through ``locals()``), and must not be a per-thread
LIFO (coroutines interleave on one thread, and generators can be finished on a different
thread than the one that started them).

The store keys state by ``id()`` of the executing frame object and never holds a reference
to the frame, its locals, or any other user object: an entry only contains ints, strings,
the already-serialized entry context and (for generators on Python 3.14+) a *weak*
reference to the generator. Holding the frame would keep every local of an abandoned
generator alive (open files, sockets, DB cursors) for as long as the entry exists.

Why an ``id`` key is safe:
- The frame object is kept alive by the interpreter for the whole invocation (on 3.11+ the
  interpreter frame owns its materialized frame object; on 3.10 the frame object is the
  frame), including across generator/coroutine suspension, so its ``id`` is the same at
  entry and at exit.
- Every entry path overwrites or discards the entry for its frame id (also when capture is
  skipped: rate-limited, re-entrant, not armed), so a stale entry left at an address by a
  frame that died without an exit event can never be read by a later invocation that
  passed entry at the same address.
- On pop the entry's code identity must match the frame's code object, and on 3.14+ a
  generator entry must belong to the generator that owns the frame.
- Residual: on Python 3.13 an invocation that was already running when the probe was armed
  (so it never passed entry) may, in principle, get its frame object only at exit at the
  address of a dead frame of the *same* function that left a stale entry (3.13 closes a
  suspended generator without running its frame, so no exit event is emitted). The effect
  is limited to one snapshot with the stale start time and arguments; nothing user-visible.

Boundedness:
- every normal exit / unwind pops its entry;
- disarming a target discards every entry it owns (frames that will never call back);
- a hard cap evicts the oldest entries, so state cannot grow without bound when an exit is
  never observed.
"""

import inspect
import threading
import weakref
from types import CodeType, FrameType
from typing import Any, Dict, Hashable, List, Optional

# Defensive upper bound on concurrently tracked invocations per engine. Reaching it
# evicts the oldest entries (their snapshot is skipped); it never affects user code.
MAX_IN_FLIGHT_INVOCATIONS = 4096

_GENERATOR_LIKE_FLAGS = (
    inspect.CO_GENERATOR | inspect.CO_COROUTINE | inspect.CO_ASYNC_GENERATOR  # pylint: disable=no-member
)


class InvocationState:  # pylint: disable=too-few-public-methods
    """Data recorded at function entry and consumed at function exit.

    Holds no reference to the frame or to any user object."""

    __slots__ = ("owner", "function_key", "code_id", "start_ns", "entry_context", "generator_ref")

    def __init__(  # pylint: disable=too-many-arguments
        self,
        owner: Hashable,
        function_key: str,
        code_id: int,
        start_ns: int,
        entry_context: Any = None,
        generator_ref: Optional[weakref.ref] = None,
    ):
        self.owner = owner
        self.function_key = function_key
        self.code_id = code_id
        self.start_ns = start_ns
        self.entry_context = entry_context
        self.generator_ref = generator_ref


def _owning_generator(frame: FrameType) -> Any:
    """The generator / coroutine owning ``frame`` (Python 3.14+ only), else None."""
    if not frame.f_code.co_flags & _GENERATOR_LIKE_FLAGS:
        return None
    return getattr(frame, "f_generator", None)


class InvocationStateStore:
    """Bounded, thread-safe map of id(executing frame) -> InvocationState.

    A re-entrant lock is used so that a signal handler that runs on the same thread while
    the lock is held (and calls an instrumented function) cannot deadlock.
    """

    def __init__(self, max_entries: int = MAX_IN_FLIGHT_INVOCATIONS):
        self._max_entries = max(1, int(max_entries))
        self._entries: Dict[int, InvocationState] = {}
        self._lock = threading.RLock()

    def record(  # pylint: disable=too-many-arguments
        self,
        frame: FrameType,
        owner: Hashable,
        function_key: str,
        start_ns: int,
        entry_context: Any = None,
    ) -> InvocationState:
        """Record entry state for ``frame``, replacing any previous entry at its id."""
        generator = _owning_generator(frame)
        state = InvocationState(
            owner=owner,
            function_key=function_key,
            code_id=id(frame.f_code),
            start_ns=start_ns,
            entry_context=entry_context,
            generator_ref=weakref.ref(generator) if generator is not None else None,
        )
        key = id(frame)
        with self._lock:
            self._entries.pop(key, None)
            while len(self._entries) >= self._max_entries:
                oldest = next(iter(self._entries))
                self._entries.pop(oldest, None)
            self._entries[key] = state
        return state

    def pop(self, frame: FrameType) -> Optional[InvocationState]:
        """Remove and return the state recorded for ``frame`` (None if absent or stale)."""
        with self._lock:
            state = self._entries.pop(id(frame), None)
        if state is None:
            return None
        if state.code_id != id(frame.f_code):
            return None
        if state.generator_ref is not None and state.generator_ref() is not _owning_generator(frame):
            return None
        return state

    def discard(self, frame: FrameType) -> None:
        """Drop any state recorded at ``frame``'s id (called on entry paths that skip capture)."""
        with self._lock:
            self._entries.pop(id(frame), None)

    def discard_owner(self, owner: Hashable) -> int:
        """Drop every entry owned by ``owner`` (used when a target is disarmed)."""
        with self._lock:
            stale: List[int] = [key for key, state in self._entries.items() if state.owner == owner]
            for key in stale:
                del self._entries[key]
            return len(stale)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()

    def __len__(self) -> int:
        return len(self._entries)


def argument_names(code: CodeType) -> tuple:
    """Names of the parameters of ``code`` (positional, keyword-only, *args, **kwargs)."""
    count = code.co_argcount + code.co_kwonlyargcount
    if code.co_flags & inspect.CO_VARARGS:  # pylint: disable=no-member
        count += 1
    if code.co_flags & inspect.CO_VARKEYWORDS:  # pylint: disable=no-member
        count += 1
    return tuple(code.co_varnames[:count])


def read_arguments(frame: FrameType) -> Dict[str, Any]:
    """Current values of the parameters of the function executing in ``frame``.

    Restricted to parameter names so that non-argument locals, cell and free variables
    are never reported as arguments. Call at function entry to get the values the
    function was called with.
    """
    names = argument_names(frame.f_code)
    if not names:
        return {}
    frame_locals = frame.f_locals
    return {name: frame_locals[name] for name in names if name in frame_locals}
