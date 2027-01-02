import unittest
from unittest.mock import patch

from tito import TitoQueue


class HeadBlockedMetricReviewTests(unittest.TestCase):
    def test_gauge_restarts_when_a_different_head_takes_over(self):
        now = [0.0]
        with patch("tito.tito.time.monotonic", side_effect=lambda: now[0]):
            queue = TitoQueue()
            queue.admit("head-1", ["a"])
            queue.admit("head-2", ["b"])
            queue.admit("ready", ["c"])

            now[0] = 10.0
            queue.mark_group_ready("ready")
            now[0] = 20.0
            queue.cancel("head-1")

            metrics = queue.metrics()
            self.assertEqual(metrics["head_blocked_seconds"], 0.0)
            self.assertEqual(metrics["head_blocked_seconds_total"], 10.0)

            now[0] = 25.0
            metrics = queue.metrics()
            self.assertEqual(metrics["head_blocked_seconds"], 5.0)
            self.assertEqual(metrics["head_blocked_seconds_total"], 15.0)


if __name__ == "__main__":
    unittest.main()
