"""Together In Together Out (TITO).

TITO is a batch scheduling discipline: members that enter the system as a
group are never split up while they wait, and they only leave the system
once *every* member of their group is ready to leave.

Two ordering policies are supported:

``strict_order=True`` (default)
    Head-of-line FIFO. Only the oldest waiting group may depart, so a group
    that becomes ready early still waits for the groups that arrived before
    it. This guarantees groups exit in exactly their arrival order.

``strict_order=False``
    Any fully ready group may depart. Ready groups are still released in
    arrival order relative to one another, but a group that is not ready
    does not block younger groups behind it.

Both :class:`TitoQueue` and :class:`Group` are thread-safe. A queue and the
groups it has admitted share one reentrant lock, so marking a member ready
and the queue bookkeeping it triggers happen as a single atomic step, and no
group can be released twice by racing callers. Consumers can sleep in
``release(block=True)`` until a group is able to depart instead of polling.

Optional features, all off by default, add bounded capacity, per-group expiry,
priorities with aging, k-of-n quorums, graceful close, event hooks, metrics
and snapshots. None of them ever splits a group.
"""

from __future__ import annotations

import heapq
import logging
import math
import threading
import time
import weakref
from collections import OrderedDict, deque
from typing import (
    Any, Callable, Deque, Dict, Generic, Hashable, Iterable, Iterator, List,
    Optional, Tuple, TypeVar,
)

__all__ = ["Group", "TitoError", "TitoQueue"]

MemberT = TypeVar("MemberT", bound=Hashable)
GroupIdT = TypeVar("GroupIdT", bound=Hashable)

_SNAPSHOT_VERSION = 1
_log = logging.getLogger("tito")


class TitoError(Exception):
    """Raised when an operation would violate the TITO invariants."""


def _is_hashable(value: object) -> bool:
    """Whether ``value`` can be used as a group id or member."""
    try:
        hash(value)
    except TypeError:
        return False
    return True


def _check_wait(block: bool, timeout: Optional[float]) -> None:
    """Refuse a ``timeout`` that would be ignored, or that cannot be waited."""
    if timeout is None:
        return
    if not block:
        raise TitoError(
            f"timeout={timeout!r} only applies when waiting; pass block=True "
            f"as well, or drop the timeout to return straight away"
        )
    try:
        valid = timeout >= 0
    except TypeError:
        valid = False
    if not valid:
        raise TitoError(
            f"timeout must be None or a non-negative number of seconds, "
            f"not {timeout!r}"
        )


def _check_positive_int(name: str, value: object) -> None:
    if value is not None and (not isinstance(value, int) or value < 1):
        raise TitoError(f"{name} must be None or a positive integer, not {value!r}")


def _as_float(value: Any) -> float:
    """``value`` as a finite float, or NaN if it is not one."""
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return math.nan
    return number if math.isfinite(number) else math.nan


def _check_positive_seconds(name: str, value: Any) -> Optional[float]:
    """Return ``value`` as a float, so later clock arithmetic cannot fail."""
    if value is None:
        return None
    # Strings convert to float too, so the comparison has to reject them.
    try:
        valid = value > 0 and _as_float(value) > 0
    except TypeError:
        valid = False
    if not valid:
        raise TitoError(
            f"{name} must be None or a positive number of seconds, not {value!r}"
        )
    return float(value)


class Group(Generic[MemberT, GroupIdT]):
    """A set of members that entered the queue together.

    A group is only ever released as a whole: it departs when, and only
    when, all of its members are marked ready. The one exception is a group
    admitted with an explicit ``quorum``, which may depart, still whole, once
    that many of its members are ready.
    """

    __slots__ = (
        "group_id",
        "_members",
        "_ready",
        "_ready_count",
        "_sequence",
        "_on_change",
        "_lock",
        "_quorum",
        "_priority",
        "_rank",
        "_admitted_at",
        "_deadline",
        "_expired",
        "__weakref__",
    )

    def __init__(
        self,
        group_id: GroupIdT,
        members: Iterable[MemberT],
        sequence: int,
        quorum: Optional[int] = None,
        priority: int = 0,
    ) -> None:
        # A bare string iterates character by character, which is never what a
        # caller means by "the members of this group", so say so plainly
        # instead of admitting one group per letter.
        if isinstance(members, (str, bytes)):
            raise TitoError(
                f"group {group_id!r} was given {members!r} as its members; "
                f"pass a collection such as [{members!r}] instead"
            )
        member_list: Tuple[MemberT, ...] = tuple(members)
        if not member_list:
            raise TitoError(f"group {group_id!r} must contain at least one member")
        # One dict replaces the former "all members" set plus "ready members"
        # set: it answers membership in O(1) and carries the ready flag in the
        # same slot, so a fully ready group no longer stores every member twice.
        try:
            ready: Dict[MemberT, bool] = dict.fromkeys(member_list, False)
        except TypeError:
            unhashable = [m for m in member_list if not _is_hashable(m)]
            raise TitoError(
                f"group {group_id!r} contains unhashable members: {unhashable!r}"
            ) from None
        if len(ready) != len(member_list):
            seen: Dict[Hashable, bool] = {}
            duplicates: List[Hashable] = []
            for member in member_list:
                if member in seen and member not in duplicates:
                    duplicates.append(member)
                seen[member] = True
            raise TitoError(
                f"group {group_id!r} contains duplicate members: {duplicates!r}"
            )
        if quorum is not None and (
            not isinstance(quorum, int) or not 1 <= quorum <= len(member_list)
        ):
            raise TitoError(
                f"quorum for group {group_id!r} must be an integer from 1 to "
                f"{len(member_list)}, not {quorum!r}"
            )
        if not isinstance(priority, int):
            raise TitoError(f"priority must be an integer, not {priority!r}")
        self.group_id = group_id
        self._quorum = len(member_list) if quorum is None else quorum
        self._priority = priority
        # Departure order; set on admission. Lower ranks depart first.
        self._rank: Tuple[float, int] = (-priority, sequence)
        self._admitted_at = 0.0
        self._deadline: Optional[float] = None
        self._expired = False
        self._members = member_list
        self._ready = ready
        self._ready_count = 0
        self._sequence = sequence
        # Called with (group, is_ready) whenever the whole group becomes ready
        # or stops being ready, so the queue holding it can keep up, and with
        # (group, None) when the group is touched after its deadline.
        self._on_change: Optional[Callable[["Group[Any, Any]", Optional[bool]], None]] = None
        # Reentrant because the readiness callback re-enters the queue, which
        # shares this very lock once the group has been admitted.
        self._lock: "threading.RLock" = threading.RLock()

    @property
    def sequence(self) -> int:
        """Arrival order of this group. Read-only: the queue indexes on it."""
        return self._sequence

    @property
    def priority(self) -> int:
        """Priority band; higher departs sooner. Read-only."""
        return self._priority

    @property
    def quorum(self) -> int:
        """How many ready members let the group depart. Read-only."""
        return self._quorum

    @property
    def expired(self) -> bool:
        """True if the queue removed this group because its ttl ran out."""
        return self._expired

    @property
    def members(self) -> Tuple[MemberT, ...]:
        """The members of this group, in the order they were admitted."""
        return self._members

    @property
    def ready_members(self) -> Tuple[MemberT, ...]:
        """Members already marked ready, in admission order."""
        with self._lock:
            ready = self._ready
            return tuple(m for m in self._members if ready[m])

    @property
    def waiting_members(self) -> Tuple[MemberT, ...]:
        """Members not yet marked ready, in admission order."""
        with self._lock:
            ready = self._ready
            return tuple(m for m in self._members if not ready[m])

    @property
    def ready_count(self) -> int:
        """How many members have been marked ready."""
        with self._lock:
            return self._ready_count

    @property
    def is_ready(self) -> bool:
        """True once enough members (by default, all) are ready to depart."""
        with self._lock:
            return self._ready_count >= self._quorum

    def mark_ready(self, member: MemberT) -> bool:
        """Mark ``member`` ready. Returns True if the whole group is ready.

        Exactly one caller sees the group complete: concurrent callers that
        arrive afterwards still get True, but the queue is notified once.
        """
        with self._lock:
            self._check_deadline()
            return self._mark_ready(member)

    def _mark_ready(self, member: MemberT) -> bool:
        """:meth:`mark_ready` for a caller that holds the lock."""
        if self._member_is_ready(member):
            return self._ready_count >= self._quorum
        self._ready[member] = True
        self._ready_count += 1
        if self._ready_count != self._quorum:
            return self._ready_count > self._quorum
        if self._on_change is not None:
            self._on_change(self, True)
        return True

    def mark_waiting(self, member: MemberT) -> None:
        """Mark ``member`` as not ready after all, so the group cannot depart.

        The group stays whole and keeps its place in the queue; it can only
        depart once ``member`` is marked ready again. Marking a member that
        is already waiting does nothing.
        """
        with self._lock:
            self._check_deadline()
            if not self._member_is_ready(member):
                return
            was_ready = self._ready_count >= self._quorum
            self._ready[member] = False
            self._ready_count -= 1
            if was_ready and self._ready_count < self._quorum and self._on_change is not None:
                self._on_change(self, False)

    def _check_deadline(self) -> None:
        """Let the queue expire this group before a late change reaches it."""
        if (
            self._deadline is not None
            and self._on_change is not None
            and time.monotonic() >= self._deadline
        ):
            self._on_change(self, None)

    def _member_is_ready(self, member: MemberT) -> bool:
        """Whether ``member`` is marked ready; refuses anyone not in the group."""
        try:
            return self._ready[member]
        except (KeyError, TypeError):
            raise TitoError(
                f"{member!r} is not a member of group {self.group_id!r}; "
                f"its members are {list(self._members)!r}"
            ) from None

    def __len__(self) -> int:
        return len(self._members)

    def __iter__(self) -> Iterator[MemberT]:
        return iter(self._members)

    def __contains__(self, member: object) -> bool:
        try:
            return member in self._ready
        except TypeError:
            return False

    def __repr__(self) -> str:
        with self._lock:
            ready_count = self._ready_count
            waiting = self.waiting_members
        waiting_note = f", waiting on {list(waiting)!r}" if waiting else ""
        if self._quorum != len(self._members):
            waiting_note += f", quorum={self._quorum}"
        if self._priority:
            waiting_note += f", priority={self._priority}"
        return (
            f"Group(group_id={self.group_id!r}, members={list(self._members)!r}, "
            f"ready={ready_count}/{len(self._members)}{waiting_note})"
        )


def _make_change_callback(
    queue: "TitoQueue[Any, Any]",
) -> Callable[["Group[Any, Any]", Optional[bool]], None]:
    """Build a group callback that only weakly references ``queue``."""
    queue_ref = weakref.ref(queue)

    def on_change(group: "Group[Any, Any]", ready: Optional[bool]) -> None:
        owner = queue_ref()
        if owner is not None:
            owner._note_change(group, ready)

    return on_change


class TitoQueue(Generic[MemberT, GroupIdT]):
    """A queue that admits and releases members group-by-group.

    ``maxsize`` bounds the number of waiting groups and ``max_members`` the
    number of waiting members. ``aging_interval`` makes waiting that many
    seconds worth one priority level, so low priorities are not starved.

    ``on_expire(group)`` receives each expired group; without it they are kept
    until :meth:`expire` collects them. ``on_event(event, group)`` observes
    ``"admitted"``, ``"ready"``, ``"waiting"``, ``"released"``,
    ``"cancelled"`` and ``"expired"``. Both hooks run while the queue lock is
    held, so keep them quick; exceptions they raise are logged and ignored.
    """

    __slots__ = (
        "_strict_order",
        "_groups",
        "_member_index",
        "_sequence",
        "_ready_heap",
        "_ready_groups",
        "_on_change_callback",
        "_lock",
        "_departure",
        "_blocked",
        "_maxsize",
        "_max_members",
        "_space",
        "_producers",
        "_aging_interval",
        "_ranked",
        "_line",
        "_deadlines",
        "_expired_groups",
        "_on_expire",
        "_on_event",
        "_closed",
        "_draining",
        "_listener",
        "_counts",
        "_ready_total",
        "_blocking_since",
        "_blocking_head",
        "__weakref__",
    )

    def __init__(
        self,
        strict_order: bool = True,
        *,
        maxsize: Optional[int] = None,
        max_members: Optional[int] = None,
        aging_interval: Optional[float] = None,
        on_expire: Optional[Callable[["Group[MemberT, GroupIdT]"], None]] = None,
        on_event: Optional[Callable[[str, "Group[MemberT, GroupIdT]"], None]] = None,
    ) -> None:
        _check_positive_int("maxsize", maxsize)
        _check_positive_int("max_members", max_members)
        aging_interval = _check_positive_seconds("aging_interval", aging_interval)
        self._strict_order = bool(strict_order)
        # Reentrant: ``release`` calls ``peek``, and a group notifying the
        # queue that it became ready already holds this same lock.
        self._lock = threading.RLock()
        # Consumers blocked in ``release(block=True)`` sleep on this until a
        # group can depart. ``_blocked`` counts them, so that nobody pays to
        # wake a consumer when none is waiting.
        self._departure = threading.Condition(self._lock)
        self._blocked = 0
        # Producers blocked on a full queue, admitted strictly in turn so a
        # large group cannot be starved by smaller ones slipping past it.
        self._space = threading.Condition(self._lock)
        self._producers: Deque[object] = deque()
        self._maxsize = maxsize
        self._max_members = max_members
        self._groups: "OrderedDict[GroupIdT, Group[MemberT, GroupIdT]]" = OrderedDict()
        self._member_index: Dict[MemberT, GroupIdT] = {}
        self._sequence = 0
        # Only the non-strict policy needs a ready index: strict order always
        # releases the head of the queue, so tracking which younger groups are
        # ready would cost time and memory for information never read.
        self._ready_heap: List[Tuple[float, int]] = []
        self._ready_groups: Dict[Tuple[float, int], Group[MemberT, GroupIdT]] = {}
        # Strict order needs a heap for the head of the line only once a
        # non-default priority makes it differ from arrival order.
        self._aging_interval = aging_interval
        self._ranked = False
        self._line: List[
            Tuple[Tuple[float, int], weakref.ReferenceType[Group[MemberT, GroupIdT]]]
        ] = []
        self._deadlines: List[
            Tuple[float, int, weakref.ReferenceType[Group[MemberT, GroupIdT]]]
        ] = []
        self._expired_groups: List[Group[MemberT, GroupIdT]] = []
        self._on_expire = on_expire
        self._on_event = on_event
        self._closed = False
        self._draining = False
        # Called on every change a waiter may care about; used by asyncio.
        self._listener: Optional[
            Callable[[bool, Optional["Group[MemberT, GroupIdT]"]], None]
        ] = None
        self._counts: Dict[str, float] = {
            "admitted": 0, "released": 0, "cancelled": 0, "expired": 0,
            "rejected": 0, "wait_seconds_total": 0.0, "wait_seconds_max": 0.0,
            "head_blocked_seconds_total": 0.0,
        }
        self._ready_total = 0
        self._blocking_since: Optional[float] = None
        self._blocking_head: Optional[Group[MemberT, GroupIdT]] = None
        # Groups hold this callback, so it must not hold a strong reference
        # back to the queue: that cycle would keep released queues (and every
        # group still in them) alive until the cyclic collector runs.
        self._on_change_callback = _make_change_callback(self)

    @property
    def strict_order(self) -> bool:
        """The ordering policy. Read-only: it selects the indexing strategy."""
        return self._strict_order

    @property
    def closed(self) -> bool:
        """True once :meth:`close` has stopped admission."""
        return self._closed

    def admit(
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
        """Admit ``members`` as a single group. All of them enter together.

        A higher ``priority`` departs sooner. A group still not ready ``ttl``
        seconds after admission expires whole. ``quorum`` opts this group into
        departing once that many members are ready. A full queue refuses the
        group, or with ``block=True`` sleeps until there is room, giving up
        after ``timeout`` seconds.
        """
        ttl = _check_positive_seconds("ttl", ttl)
        group = self._new_group(group_id, members, priority, quorum)
        _check_wait(block, timeout)
        with self._lock:
            if self._try_admit(group, ttl, None):
                return group
            if not block:
                raise self._full_error(group_id)
            deadline = None if timeout is None else time.monotonic() + timeout
            ticket = object()
            self._producers.append(ticket)
            try:
                while not self._try_admit(group, ttl, ticket):
                    remaining = None
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise self._full_error(group_id)
                    self._space.wait(self._sleep_for(remaining))
                return group
            finally:
                self._leave_line(ticket)

    def mark_ready(self, member: MemberT) -> bool:
        """Mark a queued ``member`` ready. Returns True if its group is ready."""
        with self._lock:
            self._purge()
            return self._holder_of(member)._mark_ready(member)

    def mark_waiting(self, member: MemberT) -> None:
        """Mark a queued ``member`` as not ready after all.

        Its group keeps its place in the queue, but cannot depart until
        ``member`` is marked ready again.
        """
        with self._lock:
            self._purge()
            self._holder_of(member).mark_waiting(member)

    def mark_group_ready(self, group_id: GroupIdT) -> bool:
        """Mark every member of ``group_id`` ready."""
        with self._lock:
            self._purge()
            group = self._find(group_id)
            if group is None:
                raise TitoError(
                    f"group {group_id!r} is not in the queue; it was never "
                    f"admitted, or it has already departed"
                )
            for member in group.members:
                group._mark_ready(member)
            return True

    def group_of(self, member: MemberT) -> Optional[Group[MemberT, GroupIdT]]:
        """The group a queued ``member`` belongs to, or None if not queued."""
        with self._lock:
            self._purge()
            try:
                group_id = self._member_index[member]
            except KeyError:
                return None
            except TypeError:
                return None
            return self._groups[group_id]

    def get(self, group_id: GroupIdT) -> Optional[Group[MemberT, GroupIdT]]:
        """The waiting group admitted as ``group_id``, or None if not queued."""
        with self._lock:
            self._purge()
            return self._find(group_id)

    def cancel(self, group_id: GroupIdT) -> Group[MemberT, GroupIdT]:
        """Withdraw a waiting group from the queue and return it.

        The whole group leaves together, ready or not.
        """
        with self._lock:
            self._purge()
            group = self._find(group_id)
            if group is None:
                raise TitoError(
                    f"group {group_id!r} is not in the queue; it was never "
                    f"admitted, or it has already departed"
                )
            self._remove(group)
            self._counts["cancelled"] += 1
            self._emit("cancelled", group)
            # Cancelling a strict-order head can free the ready group behind it.
            self._wake_next()
            return group

    def clear(self) -> List[Group[MemberT, GroupIdT]]:
        """Withdraw every waiting group, in arrival order, and return them."""
        with self._lock:
            self._purge()
            cleared = list(self._groups.values())
            for group in cleared:
                group._on_change = None
            self._groups.clear()
            self._member_index.clear()
            self._ready_groups.clear()
            self._ready_heap.clear()
            self._line.clear()
            self._deadlines.clear()
            self._ready_total = 0
            self._track_blocking()
            self._counts["cancelled"] += len(cleared)
            for group in cleared:
                self._emit("cancelled", group)
            self._departed()
            return cleared

    def peek(self) -> Optional[Group[MemberT, GroupIdT]]:
        """The next group that would be released, without releasing it."""
        with self._lock:
            self._purge()
            return self._next()

    def release(
        self, block: bool = False, timeout: Optional[float] = None
    ) -> Optional[Group[MemberT, GroupIdT]]:
        """Release the next fully ready group, or None if none can depart.

        By default this returns straight away. With ``block=True`` it sleeps
        until a group can depart, giving up and returning None once
        ``timeout`` seconds have passed, if a timeout is given, or once the
        queue is closed.
        """
        _check_wait(block, timeout)
        with self._lock:
            if block and not self._wait_for_departure(timeout):
                return None
            self._purge()
            group = self._release_next()
            if group is not None:
                self._wake_next()
            return group

    def release_all(
        self, block: bool = False, timeout: Optional[float] = None
    ) -> List[Group[MemberT, GroupIdT]]:
        """Release every group that can currently depart, in order.

        With ``block=True`` it first waits, as :meth:`release` does, until at
        least one group can depart; an empty list then means it timed out or
        the queue was closed.
        """
        _check_wait(block, timeout)
        released: List[Group[MemberT, GroupIdT]] = []
        with self._lock:
            if block and not self._wait_for_departure(timeout):
                return released
            self._purge()
            while True:
                group = self._release_next()
                if group is None:
                    return released
                released.append(group)

    def expire(self) -> List[Group[MemberT, GroupIdT]]:
        """Expire overdue groups now, and collect those not yet handed out.

        Expiry otherwise happens on the next use of the queue, and on time for
        blocked callers. With an ``on_expire`` hook the list is always empty.
        """
        with self._lock:
            self._purge()
            expired, self._expired_groups = self._expired_groups, []
            return expired

    def close(self, drain: bool = False) -> None:
        """Stop admission for good and wake every blocked caller.

        Blocked and later ``admit`` calls raise :class:`TitoError`. Blocked
        consumers receive a ready group if there is one, otherwise None (or
        an empty list), and later blocking releases no longer sleep. With
        ``drain=True`` consumers instead keep waiting until the queue is
        empty. Queued groups stay: they can still be readied, released,
        cancelled or expired. Calling ``close()`` again ends a drain.
        """
        with self._lock:
            self._purge()
            self._draining = bool(drain) and (self._draining or not self._closed)
            self._closed = True
            self._departure.notify_all()
            self._space.notify_all()
            self._notify_listener()

    def metrics(self) -> Dict[str, float]:
        """A point-in-time copy of the queue's counters and gauges.

        ``wait_seconds_*`` cover released groups. ``head_blocked_seconds*``
        measure how long a strict-order head has held back a ready group.
        """
        with self._lock:
            self._purge()
            now = time.monotonic()
            blocked = 0.0 if self._blocking_since is None else now - self._blocking_since
            oldest = next(iter(self._groups.values()), None)
            result = dict(self._counts)
            result["head_blocked_seconds_total"] += blocked
            result.update(
                head_blocked_seconds=blocked,
                oldest_wait_seconds=0.0 if oldest is None else now - oldest._admitted_at,
                groups=len(self._groups),
                members=len(self._member_index),
                ready=self._ready_total,
            )
            return result

    def snapshot(self) -> Dict[str, Any]:
        """The waiting groups as plain data, for :meth:`restore`.

        The result is JSON-serialisable if group ids and members are strings
        or numbers. Blocked callers, hooks, metrics, the closed flag and
        uncollected expired groups are not included: ``close()`` the queue
        first so that no consumer takes a group after it has been saved.
        """
        with self._lock:
            self._purge()
            now = time.monotonic()
            return {
                "version": _SNAPSHOT_VERSION,
                "strict_order": self._strict_order,
                "maxsize": self._maxsize,
                "max_members": self._max_members,
                "aging_interval": self._aging_interval,
                "next_sequence": self._sequence,
                "groups": [
                    {
                        "group_id": group.group_id,
                        "members": list(group.members),
                        "ready_members": list(group.ready_members),
                        "sequence": group.sequence,
                        "priority": group.priority,
                        "quorum": group.quorum,
                        "ttl": None if group._deadline is None
                        else max(0.0, group._deadline - now),
                        "waited": now - group._admitted_at,
                    }
                    for group in self._groups.values()
                ],
            }

    @classmethod
    def restore(
        cls,
        state: Dict[str, Any],
        *,
        on_expire: Optional[Callable[["Group[MemberT, GroupIdT]"], None]] = None,
        on_event: Optional[Callable[[str, "Group[MemberT, GroupIdT]"], None]] = None,
    ) -> "TitoQueue[MemberT, GroupIdT]":
        """Rebuild an open queue from :meth:`snapshot` output.

        Readiness, order, sequence numbers and remaining ttl are preserved;
        time between snapshot and restore does not count against them.
        """
        try:
            if state["version"] != _SNAPSHOT_VERSION:
                raise TitoError(f"unsupported snapshot version {state['version']!r}")
            sequences = [state["next_sequence"]]
            sequences.extend(item["sequence"] for item in state["groups"])
            if any(
                not isinstance(sequence, int)
                or isinstance(sequence, bool)
                or sequence < 0
                for sequence in sequences
            ):
                raise TitoError(
                    "snapshot sequence counters must be non-negative integers"
                )
            queue: TitoQueue[MemberT, GroupIdT] = cls(
                state["strict_order"],
                maxsize=state["maxsize"],
                max_members=state["max_members"],
                aging_interval=state["aging_interval"],
                on_expire=on_expire,
                on_event=on_event,
            )
            with queue._lock:
                restored_at = time.monotonic()
                for item in sorted(state["groups"], key=lambda g: g["sequence"]):
                    group: Group[MemberT, GroupIdT] = queue._new_group(
                        item["group_id"], item["members"], item["priority"],
                        item["quorum"],
                    )
                    # Zero is valid: an overdue but ready group snapshots it.
                    ttl = None if item["ttl"] is None else _as_float(item["ttl"])
                    waited = _as_float(item["waited"])
                    if not (ttl is None or ttl >= 0) or not waited >= 0:
                        raise TitoError(
                            "snapshot ttl and waited must be finite, "
                            "non-negative numbers of seconds"
                        )
                    for member in item["ready_members"]:
                        group._mark_ready(member)
                    if item["sequence"] < queue._sequence:
                        raise TitoError("snapshot sequence numbers must be unique")
                    queue._check_admissible(group)
                    if not queue._fits(len(group)):
                        raise queue._full_error(group.group_id)
                    queue._sequence = item["sequence"]
                    queue._insert(group, ttl, waited, now=restored_at)
                queue._sequence = max(queue._sequence, state["next_sequence"])
        except (KeyError, TypeError) as error:
            raise TitoError(f"invalid snapshot: {error!r}") from None
        return queue

    def _new_group(
        self,
        group_id: GroupIdT,
        members: Iterable[MemberT],
        priority: int,
        quorum: Optional[int],
    ) -> Group[MemberT, GroupIdT]:
        """Validate an admission request without holding the lock."""
        # Built outside the lock: validating members can run arbitrary user
        # code (hashing, iterating the ``members`` argument).
        group = Group(group_id, members, 0, quorum, priority)
        try:
            hash(group_id)
        except TypeError:
            raise TitoError(f"group id {group_id!r} is not hashable") from None
        return group

    def _check_admissible(self, group: Group[MemberT, GroupIdT]) -> None:
        """Refuse a group that waiting for room could never get admitted."""
        group_id = group.group_id
        if self._closed:
            raise TitoError(f"cannot admit group {group_id!r}: the queue is closed")
        if group_id in self._groups:
            raise TitoError(
                f"group {group_id!r} is already in the queue; "
                f"use a distinct group id"
            )
        member_index = self._member_index
        already_queued = [m for m in group.members if m in member_index]
        if already_queued:
            held_by = {m: member_index[m] for m in already_queued}
            raise TitoError(
                f"members already in the queue: {already_queued!r} "
                f"(held by {held_by!r})"
            )
        if self._max_members is not None and len(group) > self._max_members:
            raise TitoError(
                f"group {group_id!r} has {len(group)} members, more than "
                f"max_members={self._max_members} can ever hold"
            )

    def _fits(self, size: int) -> bool:
        return (self._maxsize is None or len(self._groups) < self._maxsize) and (
            self._max_members is None
            or len(self._member_index) + size <= self._max_members
        )

    def _full_error(self, group_id: GroupIdT) -> TitoError:
        self._counts["rejected"] += 1
        return TitoError(
            f"the queue is full (maxsize={self._maxsize}, "
            f"max_members={self._max_members}); group {group_id!r} was not admitted"
        )

    def _try_admit(
        self,
        group: Group[MemberT, GroupIdT],
        ttl: Optional[float],
        ticket: Optional[object],
    ) -> bool:
        """Admit ``group`` if there is room and it is ``ticket``'s turn."""
        self._purge()
        self._check_admissible(group)
        if self._producers and self._producers[0] is not ticket:
            return False
        if not self._fits(len(group)):
            return False
        self._insert(group, ttl)
        return True

    def _leave_line(self, ticket: object) -> None:
        """Give up a producer's turn, letting the next one try."""
        self._producers.remove(ticket)
        self._space.notify_all()
        self._notify_listener()

    def _insert(
        self,
        group: Group[MemberT, GroupIdT],
        ttl: Optional[float],
        waited: float = 0.0,
        *,
        now: Optional[float] = None,
    ) -> None:
        """Queue a validated group. The caller holds the lock."""
        if now is None:
            now = time.monotonic()
        admitted_at = now - waited
        rank: float
        if self._aging_interval is None:
            rank = -group.priority
        else:
            # Each priority level is a head start of one interval, so ranks
            # never need recomputing as groups age.
            try:
                rank = admitted_at - group.priority * self._aging_interval
            except OverflowError:
                raise TitoError(
                    "priority and aging_interval must produce a finite rank"
                ) from None
            if not math.isfinite(rank):
                raise TitoError(
                    "priority and aging_interval must produce a finite rank"
                )
        group._sequence = self._sequence
        self._sequence += 1
        group._admitted_at = admitted_at
        group._rank = (rank, group.sequence)
        # The group shares the queue lock from now on, so marking a member
        # ready and the queue bookkeeping it triggers are one atomic step.
        # The group is still unpublished here, so no other thread can hold
        # its old lock while we swap it.
        group._lock = self._lock
        if self._strict_order and group.priority and not self._ranked:
            self._ranked = True
            self._line = [(g._rank, weakref.ref(g)) for g in self._groups.values()]
            heapq.heapify(self._line)
        self._groups[group.group_id] = group
        if self._ranked:
            heapq.heappush(self._line, (group._rank, weakref.ref(group)))
        for member in group.members:
            self._member_index[member] = group.group_id
        group._on_change = self._on_change_callback
        if group.is_ready:  # Only a restored group can arrive ready.
            self._index_ready(group, True)
        earliest = False
        if ttl is not None:
            group._deadline = now + ttl
            earliest = not self._deadlines or group._deadline < self._deadlines[0][0]
            heapq.heappush(
                self._deadlines,
                (group._deadline, group.sequence, weakref.ref(group)),
            )
            if earliest:
                # Sleepers must wake in time for this deadline.
                self._departure.notify_all()
                self._space.notify_all()
        self._notify_listener(deadline_changed=earliest, admitted_group=group)
        self._track_blocking()
        self._counts["admitted"] += 1
        self._emit("admitted", group)

    def _holder_of(self, member: MemberT) -> Group[MemberT, GroupIdT]:
        """The group holding a queued ``member``; refuses anyone else."""
        group = self.group_of(member)
        if group is None:
            raise TitoError(
                f"{member!r} is not in the queue; admit the group it "
                f"belongs to first, or it may already have departed"
            )
        return group

    def _find(self, group_id: GroupIdT) -> Optional[Group[MemberT, GroupIdT]]:
        """Look up a waiting group; unhashable ids simply match nothing."""
        try:
            return self._groups.get(group_id)
        except TypeError:
            return None

    def _head(self) -> Optional[Group[MemberT, GroupIdT]]:
        """The strict-order head of the line."""
        if not self._ranked:
            return next(iter(self._groups.values()), None)
        line = self._line
        while line:
            group = line[0][1]()
            if group is not None and self._groups.get(group.group_id) is group:
                return group
            heapq.heappop(line)
        return None

    def _next(self) -> Optional[Group[MemberT, GroupIdT]]:
        """:meth:`peek` without expiring anything first."""
        if self._strict_order:
            head = self._head()
            if head is None or not head.is_ready:
                return None
            return head
        heap = self._ready_heap
        ready_groups = self._ready_groups
        while heap:
            group = ready_groups.get(heap[0])
            if group is not None:
                return group
            heapq.heappop(heap)
        return None

    def _release_next(self) -> Optional[Group[MemberT, GroupIdT]]:
        """Remove and return the next group that can depart, if any."""
        group = self._next()
        if group is not None:
            self._remove(group)
            waited = time.monotonic() - group._admitted_at
            counts = self._counts
            counts["released"] += 1
            counts["wait_seconds_total"] += waited
            counts["wait_seconds_max"] = max(counts["wait_seconds_max"], waited)
            self._emit("released", group)
        return group

    def _purge(self) -> None:
        """Remove every group whose deadline passed before it became ready."""
        if not self._deadlines:
            return
        now = time.monotonic()
        expired = False
        while self._deadlines and self._deadlines[0][0] <= now:
            group = heapq.heappop(self._deadlines)[2]()
            if (
                group is None
                or self._groups.get(group.group_id) is not group
                or group.is_ready
            ):
                continue
            expired = True
            group._expired = True
            self._remove(group)
            self._counts["expired"] += 1
            if self._on_expire is None:
                self._expired_groups.append(group)
            else:
                self._call_hook(self._on_expire, group)
            self._emit("expired", group)
        if expired:
            self._wake_next()

    def _sleep_for(self, remaining: Optional[float]) -> Optional[float]:
        """How long a waiter may sleep before a timeout or an expiry is due."""
        if self._deadlines:
            until = max(0.0, self._deadlines[0][0] - time.monotonic())
            remaining = until if remaining is None else min(remaining, until)
        return None if remaining is None else min(remaining, threading.TIMEOUT_MAX)

    def _drained(self) -> bool:
        """Whether a closed queue has nothing left for consumers to wait for."""
        return self._closed and not (self._draining and self._groups)

    def _wait_for_departure(self, timeout: Optional[float]) -> bool:
        """Sleep until a group can depart; False if none will in time.

        The caller holds the lock, which the condition releases while asleep.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        self._blocked += 1
        try:
            while True:
                self._purge()
                if self._next() is not None:
                    return True
                if self._drained():
                    return False
                remaining = None
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                self._departure.wait(self._sleep_for(remaining))
        finally:
            self._blocked -= 1

    def _wake_next(self) -> None:
        """Wake one blocked consumer if a group is able to depart.

        Every change that lets a group depart wakes one consumer, and each
        consumer that releases a group passes the baton on through here, so
        a run of ready groups reaches as many blocked consumers as it can.
        """
        self._notify_listener()
        if self._blocked and self._next() is not None:
            self._departure.notify()

    def _notify_listener(
        self,
        deadline_changed: bool = False,
        admitted_group: Optional["Group[MemberT, GroupIdT]"] = None,
    ) -> None:
        if self._listener is not None:
            self._listener(deadline_changed, admitted_group)

    def _departed(self) -> None:
        """Tell waiters that groups have left the queue."""
        if self._producers:
            self._space.notify_all()
        if self._closed and not self._groups:
            self._departure.notify_all()
        self._notify_listener()

    def _call_hook(self, hook: Callable[..., None], *args: object) -> None:
        try:
            hook(*args)
        except Exception:
            _log.exception("TITO hook %r raised", hook)

    def _emit(self, event: str, group: Group[MemberT, GroupIdT]) -> None:
        if self._on_event is not None:
            self._call_hook(self._on_event, event, group)

    def _track_blocking(self) -> None:
        """Time how long a waiting head holds back ready groups."""
        if not self._strict_order:
            return
        head = self._head() if self._ready_total else None
        blocking_head = head if head is not None and not head.is_ready else None
        if blocking_head is self._blocking_head:
            return
        now = time.monotonic()
        if self._blocking_since is not None:
            self._counts["head_blocked_seconds_total"] += (
                now - self._blocking_since
            )
        self._blocking_head = blocking_head
        self._blocking_since = now if blocking_head is not None else None

    def _index_ready(self, group: Group[MemberT, GroupIdT], ready: bool) -> None:
        """Keep the ready count and ready index in step with ``group``."""
        self._ready_total += 1 if ready else -1
        if not self._strict_order:
            rank = group._rank
            if not ready:
                if self._ready_groups.pop(rank, None) is not None:
                    self._compact_ready_heap()
            elif rank not in self._ready_groups:
                self._ready_groups[rank] = group
                heapq.heappush(self._ready_heap, rank)

    def _note_change(
        self, group: Group[MemberT, GroupIdT], ready: Optional[bool]
    ) -> None:
        """React to a queued group changing, and wake a consumer."""
        if ready is None:
            self._purge()
            return
        self._index_ready(group, ready)
        self._track_blocking()
        overdue = not ready and group._deadline is not None and (
            group._deadline <= time.monotonic()
        )
        if overdue:
            # Its deadline passed while it was ready; it is overdue again.
            heapq.heappush(
                self._deadlines,
                (group._deadline, group.sequence, weakref.ref(group)),
            )
        self._emit("ready" if ready else "waiting", group)
        if ready:
            self._wake_next()
        elif overdue:
            self._purge()

    def _remove(self, group: Group[MemberT, GroupIdT]) -> None:
        del self._groups[group.group_id]
        member_index = self._member_index
        for member in group.members:
            del member_index[member]
        group._on_change = None
        if group.is_ready:
            self._ready_total -= 1
        if self._ready_groups.pop(group._rank, None) is not None:
            self._compact_ready_heap()
        limit = 2 * len(self._groups) + 8
        if len(self._line) > limit:
            self._line = [(g._rank, weakref.ref(g)) for g in self._groups.values()]
            heapq.heapify(self._line)
        if len(self._deadlines) > limit:
            self._deadlines = [
                entry for entry in self._deadlines
                if (
                    (group := entry[2]()) is not None
                    and self._groups.get(group.group_id) is group
                )
            ]
            heapq.heapify(self._deadlines)
        self._track_blocking()
        self._departed()

    def _compact_ready_heap(self) -> None:
        """Drop stale ranks so the ready heap cannot grow without bound.

        ``peek`` only discards stale entries once they reach the top of the
        heap, so groups that departed or stopped being ready would otherwise
        leave their ranks behind forever.
        """
        if len(self._ready_heap) <= 2 * len(self._ready_groups) + 8:
            return
        self._ready_heap = list(self._ready_groups)
        heapq.heapify(self._ready_heap)

    @property
    def groups(self) -> Tuple[Group[MemberT, GroupIdT], ...]:
        """Waiting groups, in arrival order."""
        with self._lock:
            self._purge()
            return tuple(self._groups.values())

    def __len__(self) -> int:
        """Number of waiting groups."""
        if self._deadlines:
            with self._lock:
                self._purge()
        return len(self._groups)

    def __contains__(self, member: object) -> bool:
        if self._deadlines:
            with self._lock:
                self._purge()
        try:
            return member in self._member_index
        except TypeError:
            return False

    def __repr__(self) -> str:
        with self._lock:
            self._purge()
            waiting = len(self._groups)
            ready = sum(1 for group in self._groups.values() if group.is_ready)
        closed = ", closed=True" if self._closed else ""
        return (
            f"TitoQueue(strict_order={self._strict_order}, groups={waiting}, "
            f"ready={ready}{closed})"
        )
