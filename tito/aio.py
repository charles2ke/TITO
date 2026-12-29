"""asyncio front end for :class:`~tito.tito.TitoQueue`.

:class:`AsyncTitoQueue` follows the same rules as the threaded queue, but
``admit`` and ``release`` are coroutines that wait without blocking the event
loop. Cancelling a waiting call is safe: a group is only taken or admitted in
the final step, after which the coroutine returns without suspending again.
"""

from __future__ import annotations

import asyncio
import time
import weakref
from typing import (
    Any, Callable, Dict, Generic, Iterable, List, Optional, Set, Tuple, TypeVar,
)

from .tito import Group, GroupIdT, MemberT, TitoQueue, _check_positive_seconds, _check_wait

__all__ = ["AsyncTitoQueue"]

_T = TypeVar("_T")


def _resolve(future: "asyncio.Future[None]") -> None:
    if not future.done():
        future.set_result(None)


def _make_listener(queue: "AsyncTitoQueue[Any, Any]") -> Callable[[], None]:
    """Build a wake-up callback that only weakly references ``queue``."""
    queue_ref = weakref.ref(queue)

    def listener() -> None:
        owner = queue_ref()
        if owner is None:
            return
        for waiter in list(owner._waiters):
            if waiter in owner._pending_waiters:
                continue
            loop = waiter.get_loop()
            # A group handle may be marked from another thread.
            if not loop.is_closed():
                owner._pending_waiters.add(waiter)
                try:
                    loop.call_soon_threadsafe(_resolve, waiter)
                except RuntimeError:
                    owner._pending_waiters.discard(waiter)

    return listener


class AsyncTitoQueue(Generic[MemberT, GroupIdT]):
    """A :class:`~tito.tito.TitoQueue` whose waiting calls are awaitable.

    It accepts the same options, and every method other than :meth:`admit`,
    :meth:`release` and :meth:`release_all` is an ordinary synchronous call.
    """

    __slots__ = ("_queue", "_waiters", "_pending_waiters", "__weakref__")

    def __init__(
        self,
        strict_order: bool = True,
        *,
        maxsize: Optional[int] = None,
        max_members: Optional[int] = None,
        aging_interval: Optional[float] = None,
        on_expire: Optional[Callable[[Group[MemberT, GroupIdT]], None]] = None,
        on_event: Optional[Callable[[str, Group[MemberT, GroupIdT]], None]] = None,
    ) -> None:
        self._wrap(TitoQueue(
            strict_order,
            maxsize=maxsize,
            max_members=max_members,
            aging_interval=aging_interval,
            on_expire=on_expire,
            on_event=on_event,
        ))

    def _wrap(self, queue: TitoQueue[MemberT, GroupIdT]) -> None:
        self._queue = queue
        self._waiters: Set["asyncio.Future[None]"] = set()
        self._pending_waiters: Set["asyncio.Future[None]"] = set()
        queue._listener = _make_listener(self)

    @classmethod
    def restore(
        cls,
        state: Dict[str, Any],
        *,
        on_expire: Optional[Callable[[Group[MemberT, GroupIdT]], None]] = None,
        on_event: Optional[Callable[[str, Group[MemberT, GroupIdT]], None]] = None,
    ) -> "AsyncTitoQueue[MemberT, GroupIdT]":
        """Rebuild a queue from :meth:`snapshot` output."""
        restored: AsyncTitoQueue[MemberT, GroupIdT] = cls.__new__(cls)
        restored._wrap(TitoQueue.restore(
            state,
            on_expire=on_expire,
            on_event=on_event,
        ))
        return restored

    async def admit(
        self,
        group_id: GroupIdT,
        members: Iterable[MemberT],
        *,
        priority: int = 0,
        ttl: Optional[float] = None,
        quorum: Optional[int] = None,
        block: bool = False,
        timeout: Optional[float] = None,
    ) -> Group[MemberT, GroupIdT]:
        """Admit a group, awaiting room in a full queue if ``block=True``."""
        queue = self._queue
        ttl = _check_positive_seconds("ttl", ttl)
        group = queue._new_group(group_id, members, priority, quorum)
        _check_wait(block, timeout)
        with queue._lock:
            if queue._try_admit(group, ttl, None):
                return group
            if not block:
                raise queue._full_error(group_id)
            ticket = object()
            queue._producers.append(ticket)

        def attempt() -> Tuple[bool, bool]:
            admitted = queue._try_admit(group, ttl, ticket)
            return admitted, admitted

        try:
            if await self._wait(attempt, timeout):
                return group
            with queue._lock:
                raise queue._full_error(group_id)
        finally:
            with queue._lock:
                queue._leave_line(ticket)

    async def release(
        self, block: bool = False, timeout: Optional[float] = None
    ) -> Optional[Group[MemberT, GroupIdT]]:
        """Like :meth:`TitoQueue.release`, awaiting instead of blocking."""
        _check_wait(block, timeout)
        if not block:
            return self._queue.release()
        queue = self._queue

        def attempt() -> Tuple[bool, Optional[Group[MemberT, GroupIdT]]]:
            group = queue.release()
            return group is not None or queue._drained(), group

        return await self._wait(attempt, timeout)

    async def release_all(
        self, block: bool = False, timeout: Optional[float] = None
    ) -> List[Group[MemberT, GroupIdT]]:
        """Like :meth:`TitoQueue.release_all`, awaiting instead of blocking."""
        _check_wait(block, timeout)
        if not block:
            return self._queue.release_all()
        queue = self._queue

        def attempt() -> Tuple[bool, List[Group[MemberT, GroupIdT]]]:
            groups = queue.release_all()
            return bool(groups) or queue._drained(), groups

        return await self._wait(attempt, timeout) or []

    async def _wait(
        self, attempt: Callable[[], Tuple[bool, _T]], timeout: Optional[float]
    ) -> Optional[_T]:
        """Retry ``attempt`` after each change until it succeeds or times out."""
        queue = self._queue
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            waiter: "asyncio.Future[None]" = loop.create_future()
            try:
                with queue._lock:
                    # Registered first, so no change can slip in unnoticed.
                    self._waiters.add(waiter)
                    done, result = attempt()
                    if done:
                        return result
                    remaining = None
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return None
                    sleep = queue._sleep_for(remaining)
                # Unlike wait_for, wait never swallows a cancellation.
                await asyncio.wait({waiter}, timeout=sleep)
            finally:
                with queue._lock:
                    self._waiters.discard(waiter)
                    self._pending_waiters.discard(waiter)

    def mark_ready(self, member: MemberT) -> bool:
        return self._queue.mark_ready(member)

    def mark_waiting(self, member: MemberT) -> None:
        self._queue.mark_waiting(member)

    def mark_group_ready(self, group_id: GroupIdT) -> bool:
        return self._queue.mark_group_ready(group_id)

    def group_of(self, member: MemberT) -> Optional[Group[MemberT, GroupIdT]]:
        return self._queue.group_of(member)

    def get(self, group_id: GroupIdT) -> Optional[Group[MemberT, GroupIdT]]:
        return self._queue.get(group_id)

    def peek(self) -> Optional[Group[MemberT, GroupIdT]]:
        return self._queue.peek()

    def cancel(self, group_id: GroupIdT) -> Group[MemberT, GroupIdT]:
        return self._queue.cancel(group_id)

    def clear(self) -> List[Group[MemberT, GroupIdT]]:
        return self._queue.clear()

    def expire(self) -> List[Group[MemberT, GroupIdT]]:
        return self._queue.expire()

    def close(self, drain: bool = False) -> None:
        self._queue.close(drain)

    def metrics(self) -> Dict[str, float]:
        return self._queue.metrics()

    def snapshot(self) -> Dict[str, Any]:
        return self._queue.snapshot()

    @property
    def strict_order(self) -> bool:
        return self._queue.strict_order

    @property
    def closed(self) -> bool:
        return self._queue.closed

    @property
    def groups(self) -> Tuple[Group[MemberT, GroupIdT], ...]:
        return self._queue.groups

    def __len__(self) -> int:
        return len(self._queue)

    def __contains__(self, member: object) -> bool:
        return member in self._queue

    def __repr__(self) -> str:
        return "Async" + repr(self._queue)
