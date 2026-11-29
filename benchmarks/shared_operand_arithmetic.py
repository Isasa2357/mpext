"""Compare in-place arithmetic with two distinct process-shared operands."""

import argparse
import multiprocessing as mp
import operator
from functools import partial
from statistics import median

import mpext
from value_arithmetic import add, divide, multiply, subtract, time_shared


def exact_divide(left, right):
    quotient, remainder = divmod(left, right)
    if remainder:
        raise ValueError("expected an exact integer quotient")
    return quotient


def mp_update(a, b, count, *, operation, rhs_first):
    first, second = (b, a) if rhs_first else (a, b)
    for _ in range(count):
        with first.get_lock(), second.get_lock():
            a.value = operation(a.value, b.value)


def benchmark(n, k, repeats):
    ctx = mp.get_context("spawn")
    counts = [n // k + (i < n % k) for i in range(k)]
    print(f"total operations={n}, workers={k}, repeats={repeats}, start=spawn")
    print("type       op order    mpext_ms      mp_ms  mpext/mp", flush=True)
    for number, cls, code in ((int, mpext.IntValue, "q"), (float, mpext.FloatValue, "d")):
        initial = number(1024)
        signed = -initial if n % 2 else initial
        for symbol, run, operation, rhs, expected in (
            ("+=", add, operator.iadd, 1, initial + n),
            ("-=", subtract, operator.isub, 1, initial - n),
            ("*=", multiply, operator.imul, -1, signed),
            ("/=", divide, exact_divide if number is int else operator.itruediv, -1, signed),
        ):
            rhs = number(rhs)
            for rhs_first in (False, True):
                mp_run = partial(mp_update, operation=operation, rhs_first=rhs_first)
                mpext_times, mp_times = [], []
                for trial in range(repeats):
                    a, b = cls(ctx=ctx), cls(ctx=ctx)
                    # Assign roles according to the unmodified production lock order.
                    if (b._lock_order < a._lock_order) != rhs_first:
                        a, b = b, a
                    a.value, b.value = initial, rhs
                    mp_a, mp_b = ctx.Value(code, initial), ctx.Value(code, rhs)
                    cases = [(a, b, run, mpext_times), (mp_a, mp_b, mp_run, mp_times)]
                    if trial % 2:
                        cases.reverse()
                    for left, right, kernel, times in cases:
                        elapsed, result = time_shared(ctx, left, kernel, right, counts)
                        if result != expected or right.value != rhs:
                            raise AssertionError(f"expected {(expected, rhs)}, got {(result, right.value)}")
                        times.append(elapsed / 1e6)
                mpext_ms, mp_ms = median(mpext_times), median(mp_times)
                order = "b->a" if rhs_first else "a->b"
                print(f"{cls.__name__:<10} {symbol} {order:5} {mpext_ms:10.3f}"
                      f" {mp_ms:10.3f} {mpext_ms/mp_ms:9.2f}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-n", type=int, default=50001)
    parser.add_argument("-k", type=int, default=4)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    if not 1 <= args.k <= args.n or args.repeats < 1:
        parser.error("expected 1 <= k <= n and repeats >= 1")
    benchmark(args.n, args.k, args.repeats)
