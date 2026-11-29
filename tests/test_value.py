import multiprocessing as mp
import unittest

import mpext


def increment_values(start, count, total, ready):
    if not start.wait(10):
        raise TimeoutError("parent did not start workers")
    for _ in range(500):
        count.update(lambda n: n + 1)
        total.update(lambda x: x + 0.5)
    ready.value = True


def stop_worker(worker):
    if worker.is_alive():
        worker.terminate()
    worker.join(5)


class SharedValueTests(unittest.TestCase):
    def test_typed_values(self):
        for cls, default, initial, replacement in (
            (mpext.IntValue, 0, 2**40, -1),
            (mpext.FloatValue, 0.0, 0.125, -2.5),
            (mpext.BoolValue, False, True, False),
        ):
            with self.subTest(cls=cls):
                self.assertIs(type(cls().value), type(default))
                self.assertEqual(cls().value, default)
                shared = cls(initial)
                self.assertEqual(shared.value, initial)
                shared.value = replacement
                self.assertEqual(shared.value, replacement)
                self.assertEqual(shared.update(lambda old: initial), initial)
                self.assertEqual(shared.value, initial)

    def test_failed_update_preserves_value_and_unlocks(self):
        shared = mpext.IntValue(5)
        with self.assertRaises(ZeroDivisionError):
            shared.update(lambda n: n // 0)
        self.assertEqual(shared.value, 5)
        self.assertEqual(shared.update(lambda n: n + 1), 6)

    def test_spawn_workers_share_values_and_update_atomically(self):
        ctx = mp.get_context("spawn")
        start = ctx.Event()
        count = mpext.IntValue(10, ctx=ctx)
        total = mpext.FloatValue(0.25, ctx=ctx)
        ready = mpext.BoolValue(ctx=ctx)
        workers = [
            ctx.Process(target=increment_values, args=(start, count, total, ready))
            for _ in range(3)
        ]
        for worker in workers:
            worker.start()
            self.addCleanup(stop_worker, worker)
        start.set()
        for worker in workers:
            worker.join(15)
            self.assertEqual(worker.exitcode, 0)
        self.assertEqual(count.value, 1510)
        self.assertEqual(total.value, 750.25)
        self.assertIs(ready.value, True)
