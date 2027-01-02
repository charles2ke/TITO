"""Deadline notification and reentrant expiry regressions."""
import unittest
from unittest.mock import Mock, patch

from tito import TitoQueue


class DeadlineReviewTests(unittest.TestCase):
    def test_only_earlier_deadline_wakes_sleepers(self):
        queue = TitoQueue()
        listener = Mock()
        queue._listener = listener
        with patch("tito.tito.time") as clock, \
             patch.object(queue._departure, "notify_all") as departure, \
             patch.object(queue._space, "notify_all") as space:
            clock.monotonic.return_value = 100
            queue.admit("first", ["a"], ttl=10)
            self.assertEqual((departure.call_count, space.call_count,
                              listener.call_count), (1, 1, 1))
            queue.admit("later", ["b"], ttl=20)
            queue.admit("equal", ["c"], ttl=10)
            self.assertEqual((departure.call_count, space.call_count,
                              listener.call_count), (1, 1, 3))
            queue.admit("earlier", ["d"], ttl=5)
            self.assertEqual((departure.call_count, space.call_count,
                              listener.call_count), (2, 2, 4))
            self.assertEqual(
                [args[0][0] for args in listener.call_args_list],
                [True, False, False, True],
            )
            self.assertEqual(queue._sleep_for(None), 5)

    def test_waiting_hook_cannot_revive_overdue_group(self):
        for strict in (True, False):
            with self.subTest(strict=strict), patch("tito.tito.time") as clock:
                clock.monotonic.return_value = 100
                events = []

                def hook(event, group):
                    events.append(event)
                    if event == "waiting":
                        group.mark_ready("a")

                queue = TitoQueue(strict, on_event=hook)
                group = queue.admit("g", ["a"], ttl=1)
                group.mark_ready("a")
                clock.monotonic.return_value = 102
                group.mark_waiting("a")
                self.assertTrue(group.expired)
                self.assertIsNone(queue.get("g"))
                self.assertIsNone(queue.release())
                self.assertEqual(queue.expire(), [group])
                self.assertEqual(events.count("expired"), 1)
