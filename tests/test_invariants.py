"""Randomised and concurrent checks of the invariants listed in the README.

Seeded, so a failure names the seed that reproduces it.
"""
import asyncio
import random
import threading
import unittest

from tito import AsyncTitoQueue, TitoError, TitoQueue


class RandomisedInvariantTests(unittest.TestCase):
    def test_random_operations(self):
        for seed in range(400):
            with self.subTest(seed=seed):
                self._run(random.Random(seed))

    def _run(self, rng):
        departed = {}

        def depart(how, group):
            self.assertNotIn(group.group_id, departed, "a group departed twice")
            departed[group.group_id] = how

        def on_event(event, group):
            if event in ("released", "cancelled", "expired"):
                depart(event, group)

        strict = rng.random() < 0.5
        maxsize = rng.choice([None, 4])
        queue = TitoQueue(strict, maxsize=maxsize, max_members=12, on_event=on_event)
        admitted = {}
        for step in range(150):
            action = rng.choice(["admit", "ready", "ready", "ready", "waiting",
                                 "cancel", "release", "release"])
            members = [m for g in queue.groups for m in g.members]
            if action == "admit":
                names = [f"{step}-{i}" for i in range(rng.randint(1, 4))]
                try:
                    admitted[step] = queue.admit(
                        step, names, priority=rng.choice([0, 0, 0, 1, -1]),
                        quorum=rng.choice([None, None, len(names)]))
                except TitoError as error:
                    self.assertIn("full", str(error))
            elif action == "ready" and members:
                queue.mark_ready(rng.choice(members))
            elif action == "waiting" and members:
                queue.mark_waiting(rng.choice(members))
            elif action == "cancel" and queue.groups:
                queue.cancel(rng.choice(queue.groups).group_id)
            elif action == "release":
                line = sorted(queue.groups, key=lambda g: (-g.priority, g.sequence))
                candidates = line[:1] if strict else line
                expected = next((g for g in candidates if g.is_ready), None)
                released = queue.release()
                self.assertIs(released, expected, "released out of order")
                if released is not None:
                    self.assertEqual(released.waiting_members, ())
            waiting = queue.groups
            self.assertLessEqual(len(waiting), maxsize or len(waiting))
            self.assertLessEqual(sum(map(len, waiting)), 12)
            for group in waiting:
                for member in group.members:
                    self.assertIs(queue.group_of(member), group, "a group was split")
            self.assertEqual(queue.metrics()["ready"], sum(g.is_ready for g in waiting))
        self.assertEqual(
            sorted(admitted), sorted([*departed, *(g.group_id for g in queue.groups)]))


class ConcurrencyStressTests(unittest.TestCase):
    PRODUCERS, CONSUMERS, EACH = 6, 4, 60

    def test_threads_with_backpressure_expiry_and_cancellation(self):
        for strict in (True, False):
            with self.subTest(strict_order=strict):
                self._run(strict)

    def _run(self, strict):
        gone = []  # Appended under the queue lock, so in departure order.

        def on_event(event, group):
            if event in ("released", "cancelled", "expired"):
                gone.append((event, group))

        queue = TitoQueue(strict, maxsize=5, on_event=on_event)
        errors = []

        def guard(target, *args):
            try:
                target(*args)
            except BaseException as error:  # Surfaced below.
                errors.append(error)

        def produce(worker):
            rng = random.Random(worker)
            for i in range(self.EACH):
                key = (worker, i)
                names = [(worker, i, m) for m in range(rng.randint(1, 3))]
                fate = rng.random()
                queue.admit(key, names, block=True, timeout=10,
                            ttl=0.002 if fate < 0.1 else None)
                if fate < 0.1:
                    continue
                if fate < 0.2:
                    queue.cancel(key)
                    continue
                for name in names:
                    queue.mark_ready(name)

        def consume():
            while True:
                group = queue.release(block=True, timeout=10)
                if group is None:
                    return

        def start(target, *args):
            thread = threading.Thread(target=guard, args=(target, *args), daemon=True)
            thread.start()
            return thread

        consumers = [start(consume) for _ in range(self.CONSUMERS)]
        producers = [start(produce, n) for n in range(self.PRODUCERS)]
        for thread in producers:
            thread.join(30)
        queue.close(drain=True)
        for thread in producers + consumers:
            thread.join(30)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        keys = [group.group_id for _, group in gone]
        self.assertEqual(len(keys), self.PRODUCERS * self.EACH)
        self.assertEqual(len(set(keys)), len(keys))
        released = [group for event, group in gone if event == "released"]
        self.assertTrue(all(group.is_ready for group in released))
        if strict:
            sequences = [group.sequence for group in released]
            self.assertEqual(sequences, sorted(sequences))

    def test_many_async_producers_and_consumers(self):
        async def main():
            queue = AsyncTitoQueue(maxsize=3)
            released = []

            async def produce(i):
                await queue.admit(i, [i], block=True)
                await asyncio.sleep(0)
                queue.mark_ready(i)

            async def consume():
                while (group := await queue.release(block=True)) is not None:
                    released.append(group.group_id)

            consumers = [asyncio.ensure_future(consume()) for _ in range(5)]
            await asyncio.gather(*(produce(i) for i in range(100)))
            queue.close(drain=True)
            await asyncio.gather(*consumers)
            return released

        released = asyncio.run(asyncio.wait_for(main(), 30))
        self.assertEqual(sorted(released), list(range(100)))


if __name__ == "__main__":
    unittest.main()
