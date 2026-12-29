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


def _make_listener(
    queue: "AsyncTitoQueue[Any, Any]",
) -> Callable[[bool, Optional[Group[Any, Any]]], None]:
    """Build a wake-up callback that only weakly references ``queue``."""
    queue_ref = weakref.ref(queue)

    def listener(deadline_changed: bool, admitted: Optional[Group[Any, Any]]) -> None:
        owner = queue_ref()
        if owner is None:
            return

        def schedule(waiter: "asyncio.Future[None]") -> None:
            if waiter in owner._pending_waiters:
                return
            loop = waiter.get_loop()
            owner._waiters.discard(waiter)
            owner._consumer_waiters.pop(waiter, None)
            ticket = owner._producer_tickets.get(waiter)
            if ticket is not None:
                owner._remove_producer_waiter(ticket)
            # A group handle may be marked from another thread.
            if loop.is_closed():
                return
            owner._pending_waiters.add(waiter)
            try:
                loop.call_soon_threadsafe(_resolve, waiter)
            except RuntimeError:
                owner._pending_waiters.discard(waiter)

        core = owner._queue
        if deadline_changed:
            for waiter, _group in list(owner._producer_waiters.values()):
                schedule(waiter)
            for waiter in list(owner._consumer_waiters):
                schedule(waiter)
            return

        if core._closed:
            for waiter, _group in list(owner._producer_waiters.values()):
                schedule(waiter)
        else:
            if admitted is not None:
                conflicts = set(owner._producer_ids.get(admitted.group_id, ()))
                for member in admitted.members:
                    conflicts.update(owner._producer_members.get(member, ()))
                for ticket in conflicts:
                    waiting = owner._producer_waiters.get(ticket)
                    if waiting is not None and waiting[1] is not admitted:
                        schedule(waiting[0])
                return
        if not core._closed and core._producers:
            ticket = core._producers[0]
            producer = owner._producer_waiters.get(ticket)
            if producer is not None and core._fits(len(producer[1])):
                schedule(producer[0])

        if core._drained():
            for waiter in list(owner._consumer_waiters):
                schedule(waiter)
        elif owner._consumer_waiters and core._next() is not None:
            schedule(next(iter(owner._consumer_waiters)))

    return listener


class AsyncTitoQueue(Generic[MemberT, GroupIdT]):
    """A :class:`~tito.tito.TitoQueue` whose waiting calls are awaitable.

    It accepts the same options, and every method other than :meth:`admit`,
    :meth:`release` and :meth:`release_all` is an ordinary synchronous call.
    """

    __slots__ = (
        "_queue",
        "_waiters",
        "_consumer_waiters",
        "_producer_waiters",
        "_producer_tickets",
        "_producer_ids",
        "_producer_members",
        "_pending_waiters",
        "__weakref__",
    )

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
        self._consumer_waiters: Dict["asyncio.Future[None]", None] = {}
        self._producer_waiters: Dict[
            object, Tuple["asyncio.Future[None]", Group[MemberT, GroupIdT]]
        ] = {}
        self._producer_tickets: Dict["asyncio.Future[None]", object] = {}
        self._producer_ids: Dict[GroupIdT, Set[object]] = {}
        self._producer_members: Dict[MemberT, Set[object]] = {}
        self._pending_waiters: Set["asyncio.Future[None]"] = set()
        queue._listener = _make_listener(self)

    def _remove_producer_waiter(self, ticket: object) -> None:
        waiter, group = self._producer_waiters.pop(ticket)
        self._producer_tickets.pop(waiter, None)
        tickets = self._producer_ids[group.group_id]
        tickets.remove(ticket)
        if not tickets:
            del self._producer_ids[group.group_id]
        for member in group.members:
            tickets = self._producer_members[member]
            tickets.remove(ticket)
            if not tickets:
                del self._producer_members[member]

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
            if await self._wait(
                attempt, timeout, producer_ticket=ticket, producer_group=group
            ):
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
        self,
        attempt: Callable[[], Tuple[bool, _T]],
        timeout: Optional[float],
        *,
        producer_ticket: Optional[object] = None,
        producer_group: Optional[Group[MemberT, GroupIdT]] = None,
    ) -> Optional[_T]:
        """Retry ``attempt`` after each change until it succeeds or times out."""
        queue = self._queue
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            waiter: "asyncio.Future[None]" = loop.create_future()
            cancelled = False
            try:
                with queue._lock:
                    # Registered first, so no change can slip in unnoticed.
                    self._waiters.add(waiter)
                    if producer_ticket is None:
                        self._consumer_waiters[waiter] = None
                    else:
                        assert producer_group is not None
                        self._producer_waiters[producer_ticket] = (
                            waiter,
                            producer_group,
                        )
                        self._producer_tickets[waiter] = producer_ticket
                        self._producer_ids.setdefault(
                            producer_group.group_id, set()
                        ).add(producer_ticket)
                        for member in producer_group.members:
                            self._producer_members.setdefault(member, set()).add(
                                producer_ticket
                            )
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
                try:
                    await asyncio.wait({waiter}, timeout=sleep)
                except asyncio.CancelledError:
                    cancelled = True
                    raise
            finally:
                with queue._lock:
                    self._waiters.discard(waiter)
                    self._consumer_waiters.pop(waiter, None)
                    ticket = self._producer_tickets.get(waiter)
                    if ticket is not None:
                        self._remove_producer_waiter(ticket)
                    self._pending_waiters.discard(waiter)
                    if cancelled:
                        queue._notify_listener()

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
