import asyncio
import inspect
import typing
import unittest
from unittest.mock import patch

from tito import AsyncTitoQueue, TitoError, TitoQueue


class AsyncReviewTests(unittest.IsolatedAsyncioTestCase):
    def test_init_and_restore_signatures_match_core_keywords(self):
        async_signature = inspect.signature(AsyncTitoQueue)
        core_signature = inspect.signature(TitoQueue)
        for name in (
            "strict_order",
            "maxsize",
            "max_members",
            "aging_interval",
            "on_expire",
            "on_event",
        ):
            self.assertIn(name, async_signature.parameters)
            self.assertIn(name, core_signature.parameters)
            self.assertEqual(
                typing.get_type_hints(AsyncTitoQueue.__init__)[name],
                typing.get_type_hints(TitoQueue.__init__)[name],
            )
        restore_signature = inspect.signature(AsyncTitoQueue.restore)
        core_restore_signature = inspect.signature(TitoQueue.restore)
        for name in ("on_expire", "on_event"):
            self.assertIn(name, restore_signature.parameters)
            self.assertIn(name, core_restore_signature.parameters)
            self.assertEqual(
                typing.get_type_hints(AsyncTitoQueue.restore)[name],
                typing.get_type_hints(TitoQueue.restore)[name],
            )
        self.assertTrue(all(
            parameter.kind is inspect.Parameter.KEYWORD_ONLY
            for name, parameter in async_signature.parameters.items()
            if name != "strict_order"
        ))

    async def test_restore_passes_expiry_and_event_callbacks(self):
        expired = []
        events = []
        with patch("tito.tito.time") as clock:
            clock.monotonic.return_value = 100
            source = AsyncTitoQueue()
            await source.admit("g", ["a"], ttl=0.5)
            restored = AsyncTitoQueue.restore(
                source.snapshot(),
                on_expire=expired.append,
                on_event=lambda event, group: events.append((event, group.group_id)),
            )
            await restored.admit("h", ["b"])
            self.assertIsInstance(restored, AsyncTitoQueue)
            self.assertIn(("admitted", "h"), events)
            self.assertEqual(expired, [])
            clock.monotonic.return_value = 101
            restored.expire()
            self.assertEqual([group.group_id for group in expired], ["g"])
            self.assertIn(("expired", "g"), events)

    async def test_notifications_coalesce_until_each_wait_retry(self):
        queue = AsyncTitoQueue()
        for key in range(20):
            await queue.admit(key, [key])
        waiters = [
            asyncio.create_task(queue.release(block=True)) for _ in range(20)
        ]
        await asyncio.sleep(0)
        loop = asyncio.get_running_loop()
        with patch.object(loop, "call_soon_threadsafe",
                          wraps=loop.call_soon_threadsafe) as schedule:
            for key in range(20):
                queue.mark_ready(key)
            self.assertEqual(schedule.call_count, 20)
            self.assertEqual(len(queue._pending_waiters), 20)
        released = await asyncio.wait_for(asyncio.gather(*waiters), 5)
        self.assertEqual(sorted(group.group_id for group in released), list(range(20)))
        self.assertEqual(queue._pending_waiters, set())
        self.assertEqual(queue._waiters, set())

    async def test_readiness_targets_one_consumer_and_removes_its_registration(self):
        queue = AsyncTitoQueue()
        await queue.admit("first", ["a"])
        await queue.admit("second", ["b"])
        waiters = [
            asyncio.create_task(queue.release(block=True)) for _ in range(2)
        ]
        await asyncio.sleep(0)

        loop = asyncio.get_running_loop()
        with patch.object(loop, "call_soon_threadsafe",
                          wraps=loop.call_soon_threadsafe) as schedule:
            queue.mark_ready("a")
            self.assertEqual(schedule.call_count, 1)
            self.assertEqual(len(queue._pending_waiters), 1)
            self.assertEqual(len(queue._waiters), 1)

        first = await asyncio.wait_for(waiters[0], 5)
        queue.mark_ready("b")
        second = await asyncio.wait_for(waiters[1], 5)
        self.assertEqual([first.group_id, second.group_id], ["first", "second"])

    async def test_capacity_change_targets_only_head_blocked_producer(self):
        queue = AsyncTitoQueue(maxsize=1)
        await queue.admit("occupying", ["a"])
        producer = asyncio.create_task(
            queue.admit("waiting", ["b"], block=True)
        )
        await asyncio.sleep(0)

        loop = asyncio.get_running_loop()
        with patch.object(loop, "call_soon_threadsafe",
                          wraps=loop.call_soon_threadsafe) as schedule:
            queue.mark_ready("a")
            self.assertEqual(schedule.call_count, 0)
            await queue.release()
            self.assertEqual(schedule.call_count, 1)
            self.assertEqual(len(queue._waiters), 0)

        admitted = await asyncio.wait_for(producer, 5)
        self.assertEqual(admitted.group_id, "waiting")

    async def test_earlier_deadline_wakes_all_sleeping_consumers(self):
        queue = AsyncTitoQueue()
        await queue.admit("later", ["a"], ttl=60)
        consumers = [
            asyncio.create_task(queue.release(block=True)) for _ in range(2)
        ]
        await asyncio.sleep(0)

        loop = asyncio.get_running_loop()
        with patch.object(loop, "call_soon_threadsafe",
                          wraps=loop.call_soon_threadsafe) as schedule:
            await queue.admit("sooner", ["b"], ttl=30)
            self.assertEqual(schedule.call_count, 2)
            self.assertEqual(len(queue._pending_waiters), 2)

        for consumer in consumers:
            consumer.cancel()
        await asyncio.gather(*consumers, return_exceptions=True)
        self.assertEqual(queue._waiters, set())
        self.assertEqual(queue._pending_waiters, set())

    async def test_earlier_deadline_wakes_blocked_producer(self):
        queue = AsyncTitoQueue(maxsize=1)
        await queue.admit("occupying", ["a"])
        first = asyncio.create_task(
            queue.admit("first", ["b"], ttl=60, block=True)
        )
        second = asyncio.create_task(
            queue.admit("second", ["c"], block=True)
        )
        await asyncio.sleep(0)

        loop = asyncio.get_running_loop()
        with patch.object(loop, "call_soon_threadsafe",
                          wraps=loop.call_soon_threadsafe) as schedule:
            queue.mark_ready("a")
            await queue.release()
            admitted_first = await asyncio.wait_for(first, 5)
            self.assertEqual(admitted_first.group_id, "first")
            self.assertEqual(schedule.call_count, 3)

        queue.cancel("first")
        admitted_second = await asyncio.wait_for(second, 5)
        self.assertEqual(admitted_second.group_id, "second")

    async def test_cancelled_scheduled_consumer_hands_off_ready_group(self):
        queue = AsyncTitoQueue()
        await queue.admit("ready", ["a"])
        consumers = [
            asyncio.create_task(queue.release(block=True)) for _ in range(2)
        ]
        await asyncio.sleep(0)

        queue.mark_ready("a")
        consumers[0].cancel()
        with self.assertRaises(asyncio.CancelledError):
            await consumers[0]

        released = await asyncio.wait_for(consumers[1], 5)
        self.assertEqual(released.group_id, "ready")
        self.assertEqual(queue._waiters, set())
        self.assertEqual(queue._pending_waiters, set())

    async def test_blocked_duplicate_is_rejected_when_another_producer_admits(self):
        queue = AsyncTitoQueue(maxsize=1)
        await queue.admit("occupying", ["a"])
        first = asyncio.create_task(queue.admit("same", ["b"], block=True))
        middle = asyncio.create_task(queue.admit("middle", ["c"], block=True))
        duplicate = asyncio.create_task(queue.admit("same", ["d"], block=True))
        duplicate_member = asyncio.create_task(
            queue.admit("other", ["b"], block=True)
        )
        await asyncio.sleep(0)
        loop = asyncio.get_running_loop()
        with patch.object(loop, "call_soon_threadsafe",
                          wraps=loop.call_soon_threadsafe) as schedule:
            queue.cancel("occupying")
            await asyncio.wait_for(first, 5)
            with self.assertRaisesRegex(TitoError, "already in the queue"):
                await asyncio.wait_for(duplicate, 5)
            with self.assertRaisesRegex(TitoError, "already in the queue"):
                await asyncio.wait_for(duplicate_member, 5)
            self.assertEqual(schedule.call_count, 3)
        self.assertFalse(middle.done())
        queue.cancel("same")
        await asyncio.wait_for(middle, 5)
        self.assertEqual(queue._producer_ids, {})
        self.assertEqual(queue._producer_members, {})

    async def test_cancelled_producer_clears_conflict_indexes(self):
        queue = AsyncTitoQueue(maxsize=1)
        await queue.admit("occupying", ["a"])
        producer = asyncio.create_task(
            queue.admit("waiting", ["b", "c"], block=True)
        )
        await asyncio.sleep(0)
        producer.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await producer
        self.assertEqual(queue._producer_ids, {})
        self.assertEqual(queue._producer_members, {})
