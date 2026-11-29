import multiprocessing as mp
import operator
import unittest

import mpext


def increment_values(start, count, total, ready):
    if not start.wait(10):
        raise TimeoutError("parent did not start workers")
    for _ in range(500):
        count += 1
        total += 0.5
    ready.value = True


def stop_worker(worker):
    if worker.is_alive():
        worker.terminate()
    worker.join(5)


def add_in_both_directions(start, left, right):
    start.wait(10)
    for _ in range(100):
        left += right


class SharedValueTests(unittest.TestCase):
    def test_lock_type_selection(self):
        for cls in (mpext.IntValue, mpext.FloatValue, mpext.BoolValue):
            with self.subTest(cls=cls):
                self.assertIsInstance(cls()._lock, mpext.ReadMostlyRWLock)
                for lock_type in (mpext.ReadMostlyRWLock, mpext.WriteMostlyRWLock):
                    self.assertIsInstance(cls(lock_type=lock_type)._lock, lock_type)
                with self.assertRaisesRegex(TypeError, "lock_type"):
                    cls(lock_type="write")

    def test_arithmetic_in_both_directions(self):
        for left in (7, 7.5, mpext.IntValue(7), mpext.FloatValue(7.5)):
            for right in (2, 2.5, mpext.IntValue(2), mpext.FloatValue(2.5)):
                a = getattr(left, "value", left)
                b = getattr(right, "value", right)
                for op in (operator.add, operator.sub, operator.mul, operator.truediv):
                    with self.subTest(left=type(left), right=type(right), op=op):
                        result = op(left, right)
                        expected = op(a, b)
                        self.assertIs(type(result), type(expected))
                        self.assertEqual(result, expected)
                self.assertEqual(getattr(left, "value", left), a)
                self.assertEqual(getattr(right, "value", right), b)

    def test_inplace_arithmetic_preserves_shared_object(self):
        for cls in (mpext.IntValue, mpext.FloatValue):
            for operand in (2, 2.0, mpext.IntValue(2), mpext.FloatValue(2)):
                for op, expected in ((operator.iadd, 10), (operator.isub, 6),
                                     (operator.imul, 16), (operator.itruediv, 4)):
                    with self.subTest(cls=cls, operand=type(operand), op=op):
                        target = cls(8)
                        self.assertIs(op(target, operand), target)
                        self.assertEqual(target.value, expected)
                        self.assertEqual(getattr(operand, "value", operand), 2)

    def test_same_operand(self):
        x = mpext.FloatValue(2.5)
        self.assertEqual(x * x, 6.25)
        x += x
        self.assertEqual(x.value, 5.0)

    def test_integer_inplace_boundaries(self):
        x = mpext.IntValue(2**63 - 1)
        with self.assertRaises(OverflowError):
            x += 1
        with self.assertRaises(ValueError):
            x /= 2
        with self.assertRaises(ZeroDivisionError):
            x /= 0
        x /= 1
        self.assertEqual(x.value, 2**63 - 1)
        x = mpext.IntValue(3)
        with self.assertRaises(ValueError):
            x *= mpext.FloatValue(0.5)
        self.assertEqual(x.value, 3)

    def test_workers_lock_operands_in_both_directions(self):
        ctx = mp.get_context("spawn")
        x = mpext.IntValue(ctx=ctx)
        y = mpext.FloatValue(ctx=ctx, lock_type=mpext.WriteMostlyRWLock)
        start = ctx.Barrier(2)
        workers = []
        for left, right in ((x, y), (y, x)):
            worker = ctx.Process(target=add_in_both_directions, args=(start, left, right))
            worker.start()
            self.addCleanup(stop_worker, worker)
            workers.append(worker)
        for worker in workers:
            worker.join(15)
            self.assertEqual(worker.exitcode, 0)
        self.assertEqual((x.value, y.value), (0, 0.0))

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
        for lock_type in (mpext.ReadMostlyRWLock, mpext.WriteMostlyRWLock):
            with self.subTest(lock_type=lock_type):
                self.check_spawn_updates(lock_type)

    def check_spawn_updates(self, lock_type):
        ctx = mp.get_context("spawn")
        start = ctx.Event()
        count = mpext.IntValue(10, ctx=ctx, lock_type=lock_type)
        total = mpext.FloatValue(0.25, ctx=ctx, lock_type=lock_type)
        ready = mpext.BoolValue(ctx=ctx, lock_type=lock_type)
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
