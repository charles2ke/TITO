import asyncio
import inspect
import typing
import unittest
from unittest.mock import patch

from tito import AsyncTitoQueue, TitoQueue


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
