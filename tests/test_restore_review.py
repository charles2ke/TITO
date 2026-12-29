"""Regression coverage for restored ordering and aging validation."""
import itertools
import unittest
from unittest.mock import patch

import test_features
from tito import TitoError, TitoQueue


class RestoreAndAgingTests(unittest.TestCase):
    def test_restore_uses_one_clock_baseline(self):
        for queue_type in (TitoQueue, test_features.AsyncAsSync):
            for strict in (True, False):
                with self.subTest(queue=queue_type, strict=strict):
                    queue = queue_type(strict, aging_interval=1)
                    with patch("tito.tito.time.monotonic", return_value=100):
                        queue.admit("old", ["a"], ttl=60)
                    with patch("tito.tito.time.monotonic", return_value=100.999):
                        queue.admit("new", ["b"], priority=1, ttl=60)
                        queue.mark_group_ready("old")
                        queue.mark_group_ready("new")
                        state = queue.snapshot()
                    with patch("tito.tito.time.monotonic",
                               side_effect=itertools.count(1000, 0.002)):
                        restored = queue_type.restore(state)
                    groups = restored.groups
                    baselines = [
                        group._admitted_at + item["waited"]
                        for group, item in zip(groups, state["groups"])
                    ]
                    self.assertAlmostEqual(baselines[0], baselines[1])
                    for group, item in zip(groups, state["groups"]):
                        self.assertAlmostEqual(
                            group._deadline - item["ttl"], baselines[0])
                    self.assertEqual(
                        [g.group_id for g in restored.release_all()], ["new", "old"])

    def test_restore_rejects_non_integer_or_negative_sequences(self):
        for queue_type in (TitoQueue, test_features.AsyncAsSync):
            queue = queue_type(False)
            queue.admit("g", ["a"])
            state = queue.snapshot()
            for value in (0.0, 9007199254740992.0, -1, "1", None, True):
                for key in ("sequence", "next_sequence"):
                    with self.subTest(queue=queue_type, key=key, value=value):
                        bad = dict(state)
                        if key == "sequence":
                            bad["groups"] = [{**state["groups"][0], key: value}]
                        else:
                            bad[key] = value
                        with self.assertRaises(TitoError):
                            queue_type.restore(bad)

    def test_restore_preserves_large_integer_sequences(self):
        for queue_type in (TitoQueue, test_features.AsyncAsSync):
            queue = queue_type(False)
            state = {**queue.snapshot(), "next_sequence": 10**30}
            restored = queue_type.restore(state)
            for key in ("a", "b"):
                restored.admit(key, [key])
                restored.mark_ready(key)
            self.assertEqual([g.sequence for g in restored.release_all()],
                             [10**30, 10**30 + 1])

    def test_unrepresentable_aging_rank_does_not_change_queue(self):
        for queue_type in (TitoQueue, test_features.AsyncAsSync):
            for strict in (True, False):
                for priority in (2, 3, -2, -3, 10**400, -(10**400)):
                    with self.subTest(queue=queue_type, strict=strict,
                                      priority=priority):
                        queue = queue_type(strict, aging_interval=1e308)
                        queue.admit("existing", ["a"])
                        before = queue.snapshot()
                        with self.assertRaises(TitoError):
                            queue.admit("bad", ["b"], priority=priority)
                        self.assertEqual(queue.snapshot()["next_sequence"],
                                         before["next_sequence"])
                        self.assertEqual([g.group_id for g in queue.groups],
                                         ["existing"])
                        self.assertNotIn("b", queue)
                        self.assertEqual(queue.metrics()["admitted"], 1)
                        queue.admit("valid", ["b"], priority=1)
                        queue.mark_ready("a")
                        queue.mark_ready("b")
                        self.assertEqual(
                            [g.group_id for g in queue.release_all()],
                            ["valid", "existing"])
