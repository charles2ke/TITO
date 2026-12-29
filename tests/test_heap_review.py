import gc
import unittest
import weakref
from unittest.mock import patch

from tito import TitoQueue


class HeapReferenceTests(unittest.TestCase):
    def assert_departed_group_is_not_retained(self, queue, group_id, **options):
        group = queue.admit(group_id, [group_id], **options)
        group_ref = weakref.ref(group)
        queue.mark_group_ready(group_id)
        departed = queue.release()
        self.assertIs(departed, group)

        del group, departed
        gc.collect()
        self.assertIsNone(group_ref())

    def test_priority_heap_does_not_retain_departed_groups(self):
        queue = TitoQueue(strict_order=True)
        self.assert_departed_group_is_not_retained(queue, "priority", priority=1)
        self.assertEqual(len(queue._line), 1)

    def test_deadline_heap_does_not_retain_departed_groups(self):
        queue = TitoQueue()
        self.assert_departed_group_is_not_retained(queue, "deadline", ttl=3600)
        self.assertEqual(len(queue._deadlines), 1)

    def test_stale_deadline_does_not_expire_reused_group_id(self):
        with patch("tito.tito.time") as clock:
            clock.monotonic.return_value = 100
            queue = TitoQueue()
            old = queue.admit("same", ["old"], ttl=1)
            queue.cancel("same")
            new = queue.admit("same", ["new"], ttl=10)
            clock.monotonic.return_value = 102
            self.assertEqual(queue.expire(), [])
            self.assertIs(queue.get("same"), new)
            self.assertFalse(old.expired)


if __name__ == "__main__":
    unittest.main()
