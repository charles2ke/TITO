"""Optional queue features, run against both TitoQueue and AsyncTitoQueue."""
import asyncio
import json
import threading
import unittest
from decimal import Decimal
from unittest.mock import patch

import test_tito
from tito import AsyncTitoQueue, TitoError, TitoQueue


class AsyncAsSync(AsyncTitoQueue):
    """AsyncTitoQueue driven synchronously, to reuse the threaded queue's tests."""

    __slots__ = ()

    def admit(self, *args, **kwargs):
        return asyncio.run(super().admit(*args, **kwargs))

    def release(self, *args, **kwargs):
        return asyncio.run(super().release(*args, **kwargs))

    def release_all(self, *args, **kwargs):
        return asyncio.run(super().release_all(*args, **kwargs))

    def __getattr__(self, name):  # The suite also inspects private indexes.
        return getattr(self._queue, name)


def _against_async_queue(case):
    return patch.object(test_tito, "TitoQueue", AsyncAsSync)(
        type(f"Async{case.__name__}", (case,), {})
    )


AsyncQueueBehaviour = _against_async_queue(test_tito.TitoQueueTests)
AsyncReadyTracking = _against_async_queue(test_tito.ReadyTrackingTests)
AsyncMarkWaiting = _against_async_queue(test_tito.MarkWaitingTests)
AsyncCancellation = _against_async_queue(test_tito.CancellationTests)


def ids(groups):
    return [group.group_id for group in groups]


class SharedBehaviour:
    """``self.call`` hides whether a waiting call blocks a thread or is awaited."""

    async def blocked(self, call, *args, **kwargs):
        task = asyncio.ensure_future(self.call(call, *args, **kwargs))
        await asyncio.sleep(0.05)
        self.assertFalse(task.done(), "the call did not wait")
        return task

    async def finish(self, task):
        return await asyncio.wait_for(task, 5)

    async def test_blocked_release_wakes_when_group_is_ready(self):
        for strict in (True, False):
            queue = self.make(strict)
            await self.call(queue.admit, "g", ["a"])
            task = await self.blocked(queue.release, block=True)
            queue.mark_ready("a")
            self.assertEqual((await self.finish(task)).group_id, "g")

    async def test_release_timeout(self):
        queue = self.make()
        await self.call(queue.admit, "g", ["a"])
        self.assertIsNone(await self.call(queue.release, block=True, timeout=0.02))
        self.assertEqual(await self.call(queue.release_all, block=True, timeout=0), [])
        self.assertEqual(len(queue), 1)

    async def test_full_queue_rejects(self):
        for options in ({"maxsize": 1}, {"max_members": 2}):
            queue = self.make(**options)
            await self.call(queue.admit, "g1", ["a", "b"])
            with self.assertRaisesRegex(TitoError, "queue is full"):
                await self.call(queue.admit, "g2", ["c"])
            self.assertEqual(ids(queue.groups), ["g1"])
            self.assertNotIn("c", queue)
            self.assertEqual(queue.metrics()["rejected"], 1)

    async def test_full_queue_times_out(self):
        queue = self.make(maxsize=1)
        await self.call(queue.admit, "g1", ["a"])
        with self.assertRaisesRegex(TitoError, "queue is full"):
            await self.call(queue.admit, "g2", ["b"], block=True, timeout=0.02)
        queue.cancel("g1")
        await self.call(queue.admit, "g2", ["b"])

    async def test_blocked_producers_are_admitted_in_turn(self):
        queue = self.make(max_members=2)
        await self.call(queue.admit, "g1", ["a"])
        big = await self.blocked(queue.admit, "big", ["b", "c"], block=True)
        small = await self.blocked(queue.admit, "small", ["d"], block=True)
        with self.assertRaises(TitoError):  # No queue-jumping, though it fits.
            await self.call(queue.admit, "other", ["e"])
        queue.cancel("g1")
        await self.finish(big)
        self.assertFalse(small.done())
        queue.cancel("big")
        await self.finish(small)
        self.assertEqual(ids(queue.groups), ["small"])

    async def test_group_that_can_never_fit_is_refused(self):
        queue = self.make(max_members=1)
        with self.assertRaisesRegex(TitoError, "can ever hold"):
            await self.call(queue.admit, "g", ["a", "b"], block=True)

    async def test_invalid_options(self):
        for options in ({"maxsize": 0}, {"max_members": 1.5}, {"aging_interval": 0}):
            with self.assertRaises(TitoError):
                self.make(**options)
        queue = self.make()
        for options in ({"ttl": 0}, {"ttl": "1"}, {"quorum": 0}, {"quorum": 2},
                        {"priority": "high"}, {"timeout": 1}):
            with self.assertRaises(TitoError, msg=options):
                await self.call(queue.admit, "g", ["a"], **options)
        self.assertEqual(len(queue), 0)

    async def test_expired_head_leaves_whole_and_wakes_consumer(self):
        queue = self.make()
        head = await self.call(queue.admit, "head", ["a", "b"], ttl=0.15)
        await self.call(queue.admit, "next", ["c"])
        queue.mark_ready("a")
        queue.mark_ready("c")
        task = await self.blocked(queue.release, block=True)
        self.assertEqual((await self.finish(task)).group_id, "next")
        self.assertTrue(head.expired)
        self.assertEqual(head.members, ("a", "b"))
        self.assertNotIn("a", queue)
        self.assertEqual(queue.expire(), [head])
        self.assertEqual(queue.expire(), [])
        self.assertEqual(queue.metrics()["expired"], 1)

    async def test_ttl_admitted_while_consumer_sleeps(self):
        seen = []
        queue = self.make(on_expire=seen.append)
        task = await self.blocked(queue.release, block=True, timeout=0.5)
        await self.call(queue.admit, "g", ["a"], ttl=0.02)
        self.assertIsNone(await self.finish(task))
        self.assertEqual(ids(seen), ["g"])

    async def test_late_change_does_not_revive_an_expired_group(self):
        queue = self.make()
        group = await self.call(queue.admit, "g", ["a"], ttl=0.01)
        await asyncio.sleep(0.02)
        group.mark_ready("a")
        self.assertIsNone(await self.call(queue.release))
        self.assertTrue(group.expired)
        with self.assertRaises(TitoError):
            queue.mark_ready("a")

    async def test_ready_group_expires_only_once_it_stops_being_ready(self):
        with patch("tito.tito.time") as clock:
            clock.monotonic.return_value = 100.0
            queue = self.make()
            group = await self.call(queue.admit, "g", ["a"], ttl=0.02)
            queue.mark_ready("a")
            clock.monotonic.return_value = 101.0
            self.assertEqual(len(queue), 1)
            self.assertFalse(group.expired)
            queue.mark_waiting("a")
            self.assertTrue(group.expired)
            self.assertEqual(len(queue), 0)

    async def test_close_wakes_consumers_and_producers(self):
        queue = self.make(maxsize=1)
        await self.call(queue.admit, "g", ["a"])
        consumer = await self.blocked(queue.release, block=True)
        drainer = await self.blocked(queue.release_all, block=True)
        producer = await self.blocked(queue.admit, "h", ["b"], block=True)
        queue.close()
        self.assertIsNone(await self.finish(consumer))
        self.assertEqual(await self.finish(drainer), [])
        with self.assertRaisesRegex(TitoError, "closed"):
            await self.finish(producer)
        with self.assertRaisesRegex(TitoError, "closed"):
            await self.call(queue.admit, "i", ["c"])
        self.assertIsNone(await self.call(queue.release, block=True))
        queue.mark_ready("a")
        self.assertEqual((await self.call(queue.release)).group_id, "g")

    async def test_close_with_drain(self):
        queue = self.make()
        await self.call(queue.admit, "g", ["a"])
        consumers = [await self.blocked(queue.release, block=True) for _ in range(3)]
        queue.close(drain=True)
        await asyncio.sleep(0.05)
        self.assertFalse(any(task.done() for task in consumers))
        queue.mark_ready("a")
        results = [await self.finish(task) for task in consumers]
        self.assertEqual(ids(r for r in results if r is not None), ["g"])

    async def test_second_close_ends_a_drain(self):
        queue = self.make()
        await self.call(queue.admit, "g", ["a"])
        consumer = await self.blocked(queue.release, block=True)
        queue.close(drain=True)
        queue.close()
        self.assertIsNone(await self.finish(consumer))

    async def test_priority_orders_the_strict_line(self):
        queue = self.make()
        await self.call(queue.admit, "first", ["a"])
        await self.call(queue.admit, "vip", ["b"], priority=1)
        await self.call(queue.admit, "vip2", ["c"], priority=1)
        queue.mark_ready("a")
        queue.mark_ready("c")
        self.assertIsNone(await self.call(queue.release))  # "vip" is the head.
        queue.mark_ready("b")
        self.assertEqual(ids(await self.call(queue.release_all)), ["vip", "vip2", "first"])

    async def test_priority_in_relaxed_order(self):
        queue = self.make(False)
        for group_id, priority in (("low", -1), ("normal", 0), ("high", 5)):
            await self.call(queue.admit, group_id, [group_id], priority=priority)
            queue.mark_ready(group_id)
        self.assertEqual(ids(await self.call(queue.release_all)), ["high", "normal", "low"])

    async def test_aging_prevents_starvation(self):
        for strict in (True, False):
            queue = self.make(strict, aging_interval=0.01)
            await self.call(queue.admit, "old", ["a"])
            await asyncio.sleep(0.05)
            await self.call(queue.admit, "urgent", ["b"], priority=2)
            queue.mark_group_ready("old")
            queue.mark_group_ready("urgent")
            self.assertEqual(ids(await self.call(queue.release_all)), ["old", "urgent"])

    async def test_quorum_releases_the_whole_group(self):
        queue = self.make()
        group = await self.call(queue.admit, "g", ["a", "b", "c"], quorum=2)
        self.assertFalse(queue.mark_ready("a"))
        self.assertTrue(queue.mark_ready("b"))
        queue.mark_waiting("b")
        self.assertIsNone(await self.call(queue.release))
        queue.mark_ready("b")
        self.assertIs(await self.call(queue.release), group)
        self.assertEqual(group.waiting_members, ("c",))
        self.assertEqual(len(queue), 0)
        self.assertNotIn("c", queue)

    async def test_events_and_metrics(self):
        events = []
        queue = self.make(on_event=lambda event, group: events.append((event, group.group_id)))
        await self.call(queue.admit, "g1", ["a"])
        await self.call(queue.admit, "g2", ["b"])
        queue.mark_ready("b")
        await asyncio.sleep(0.02)
        self.assertGreater(queue.metrics()["head_blocked_seconds"], 0)
        queue.mark_ready("a")
        queue.mark_waiting("a")
        queue.cancel("g1")
        await self.call(queue.release)
        self.assertEqual([event for event, _ in events], [
            "admitted", "admitted", "ready", "ready", "waiting", "cancelled", "released"])
        metrics = queue.metrics()
        self.assertEqual(
            [metrics[k] for k in ("admitted", "released", "cancelled", "groups", "ready")],
            [2, 1, 1, 0, 0])
        self.assertGreater(metrics["wait_seconds_max"], 0.0)
        self.assertGreater(metrics["head_blocked_seconds_total"], 0.0)
        self.assertEqual(metrics["head_blocked_seconds"], 0.0)

    async def test_failing_hook_does_not_break_the_queue(self):
        def hook(*args):
            raise RuntimeError("boom")

        queue = self.make(on_event=hook)
        with self.assertLogs("tito", "ERROR"):
            await self.call(queue.admit, "g", ["a"])
        self.assertIn("a", queue)

    async def test_snapshot_round_trip(self):
        for strict in (True, False):
            queue = self.make(strict, maxsize=5)
            await self.call(queue.admit, "g1", ["a", "b"], ttl=60)
            await self.call(queue.admit, "g2", ["c"], priority=1)
            await self.call(queue.admit, "g3", ["d", "e"], quorum=1)
            queue.mark_ready("a")
            queue.mark_ready("c")
            queue.mark_ready("d")
            queue.close()
            state = json.loads(json.dumps(queue.snapshot()))
            restored = type(queue).restore(state)
            self.assertFalse(restored.closed)
            self.assertEqual(restored.strict_order, strict)
            self.assertEqual(repr(restored.groups), repr(queue.groups))
            self.assertEqual([g.sequence for g in restored.groups], [0, 1, 2])
            self.assertEqual(restored.metrics()["ready"], 2)
            self.assertEqual(ids(await self.call(restored.release_all)), ["g2", "g3"] if not strict else ["g2"])
            self.assertEqual((await self.call(restored.admit, "g4", ["f"])).sequence, 3)

    async def test_restore_refuses_bad_state(self):
        queue = self.make()
        await self.call(queue.admit, "g", ["a"])
        good = queue.snapshot()
        for bad in ({}, {**good, "version": 2}, {**good, "groups": good["groups"] * 2},
                    {**good, "maxsize": 1, "groups": [good["groups"][0], {
                        **good["groups"][0], "group_id": "h", "members": ["b"],
                        "sequence": 1}]}):
            with self.assertRaises(TitoError):
                type(queue).restore(bad)

    async def test_unusable_durations_are_refused_before_anything_is_queued(self):
        queue = self.make()
        for ttl in (float("nan"), float("inf"), 10**400, "5", -1, 0):
            with self.assertRaises(TitoError):
                await self.call(queue.admit, "g", ["a"], ttl=ttl)
            with self.assertRaises(TitoError):
                self.make(aging_interval=ttl)
        self.assertEqual((len(queue), queue.metrics()["admitted"]), (0, 0))
        await self.call(queue.admit, "g", ["a"], ttl=Decimal("5"))
        self.assertEqual(queue.metrics()["admitted"], 1)

    async def test_restore_refuses_bad_durations(self):
        queue = self.make()
        await self.call(queue.admit, "g", ["a"], ttl=60)
        good = queue.snapshot()
        for key in ("ttl", "waited"):
            for value in (float("nan"), float("inf"), -1, 10**400):
                bad = {**good, "groups": [{**good["groups"][0], key: value}]}
                with self.assertRaises(TitoError):
                    type(queue).restore(bad)


class ThreadedQueueFeatureTests(SharedBehaviour, unittest.IsolatedAsyncioTestCase):
    def make(self, strict=True, **options):
        queue = TitoQueue(strict, **options)
        self.addCleanup(queue.close)  # Never leave a worker thread blocked.
        return queue

    async def call(self, call, *args, **kwargs):
        return await asyncio.to_thread(call, *args, **kwargs)


class AsyncQueueFeatureTests(SharedBehaviour, unittest.IsolatedAsyncioTestCase):
    def make(self, strict=True, **options):
        return AsyncTitoQueue(strict, **options)

    async def call(self, call, *args, **kwargs):
        result = call(*args, **kwargs)
        return await result if asyncio.iscoroutine(result) else result

    async def test_cancelled_consumer_does_not_consume_a_group(self):
        queue = self.make()
        await queue.admit("g", ["a"])
        task = await self.blocked(queue.release, block=True)
        queue.mark_ready("a")  # The wake-up is pending when the task is cancelled.
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual((await queue.release()).group_id, "g")
        self.assertEqual(queue._waiters, set())

    async def test_cancelled_producer_gives_up_its_turn(self):
        queue = self.make(maxsize=1)
        await queue.admit("g1", ["a"])
        first = await self.blocked(queue.admit, "g2", ["b"], block=True)
        second = await self.blocked(queue.admit, "g3", ["c"], block=True)
        first.cancel()
        queue.cancel("g1")
        await self.finish(second)
        self.assertEqual(ids(queue.groups), ["g3"])

    async def test_group_marked_from_another_thread_wakes_consumer(self):
        queue = self.make()
        group = await queue.admit("g", ["a"])
        task = await self.blocked(queue.release, block=True)
        thread = threading.Thread(target=group.mark_ready, args=("a",))
        thread.start()
        thread.join()
        self.assertIs(await self.finish(task), group)
