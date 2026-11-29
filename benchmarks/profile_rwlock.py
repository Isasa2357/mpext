"""Measure an IntValue writer, including elapsed wait time in each process."""

import argparse
import multiprocessing as mp
from contextlib import ExitStack
from functools import partial
from statistics import median
from time import perf_counter_ns
from unittest.mock import patch

import mpext
from value_arithmetic import add, mp_add, time_shared


class TimedLock:
    """Collect disjoint outer call times in worker-local counters."""

    def __init__(self, lock, name, stats):
        self.lock = lock
        self.name = name
        self.stats = stats

    def measure(self, name, method, *args):
        start = perf_counter_ns()
        result = method(*args)
        elapsed = perf_counter_ns() - start
        entry = self.stats[self.name + "." + name]
        entry[0] += 1
        entry[1] += elapsed
        return result

    def __enter__(self):
        return self.measure("acquire", self.lock.__enter__)

    def __exit__(self, *args):
        return self.measure("release", self.lock.__exit__, *args)

    def acquire(self, *args):
        return self.measure("acquire", self.lock.acquire, *args)

    def release(self):
        return self.measure("release", self.lock.release)

    def notify_all(self):
        return self.measure("notify_all", self.lock.notify_all)

    def wait(self):
        return self.measure("wait", self.lock.wait)


PHASES = ("state.acquire", "state.release", "state.wait", "state.notify_all",
          "resource.acquire", "resource.release", "writer_permits.release",
          "writer_permits.acquire", "native.register_writer",
          "native.arm_drain", "native.unregister_writer", "worker_total")


def instrumented_add(value, operand, count, totals):
    stats = {name: [0, 0] for name in PHASES}
    lock = value._lock
    lock._changed = TimedLock(lock._changed, "state", stats)
    # Some revisions use a separate resource lock for writers.
    if hasattr(lock, "_resource"):
        lock._resource = TimedLock(lock._resource, "resource", stats)
    if hasattr(getattr(lock, "_writers", None), "acquire"):
        lock._writers = TimedLock(lock._writers, "writer_permits", stats)
    with ExitStack() as instrumentation:
        native = getattr(mpext.lock, "atomic", None)
        if native is not None:
            timer = TimedLock(native, "native", stats)
            for name in ("register_writer", "arm_drain", "unregister_writer"):
                wrapper = partial(timer.measure, name, getattr(native, name))
                instrumentation.enter_context(patch.object(native, name, wrapper))
        start = perf_counter_ns()
        add(value, operand, count)
        stats["worker_total"] = [count, perf_counter_ns() - start]
    with totals.get_lock():
        for i, name in enumerate(PHASES):
            calls, elapsed = stats[name]
            totals[2 * i] += calls
            totals[2 * i + 1] += elapsed


def raw_update(value, operand, count):
    for _ in range(count):
        with value._lock.write_lock():
            value._storage.value += operand


def read_value(value, expected, count):
    for _ in range(count):
        if value.value != expected:
            raise AssertionError("unexpected value in read-only workload")


def profile(n, k, repeats):
    ctx = mp.get_context("spawn")
    counts = [n // k + (i < n % k) for i in range(k)]
    print(f"total operations={n}, shared workers={k}, repeats={repeats}", flush=True)
    for label, run, operand, expected in (
        ("mp.Value +=", mp_add, 1, n),
        ("ReadMostlyRWLock + raw value", raw_update, 1, n),
        ("IntValue +=", add, 1, n),
        ("IntValue read only", read_value, 0, 0),
    ):
        times = []
        for _ in range(repeats):
            value = ctx.Value("q", 0) if run is mp_add else mpext.IntValue(ctx=ctx)
            elapsed, result = time_shared(ctx, value, run, operand, counts)
            if result != expected:
                raise AssertionError(f"expected {expected}, got {result}")
            times.append(elapsed / 1e6)
        print(f"{label:20} {median(times):9.3f} ms", flush=True)

    totals = ctx.Array("q", 2 * len(PHASES))
    run = partial(instrumented_add, totals=totals)
    _, result = time_shared(ctx, mpext.IntValue(ctx=ctx), run, 1, counts)
    if result != n:
        raise AssertionError(f"expected {n}, got {result}")
    print("instrumented phase       calls    worker us/update")
    for i, phase in enumerate(PHASES):
        calls, elapsed = totals[2 * i:2 * i + 2]
        print(f"{phase:20} {calls:9} {elapsed / n / 1000:19.3f}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-n", type=int, default=50001)
    parser.add_argument("-k", type=int, default=4)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.k <= args.n or args.repeats < 1:
        parser.error("expected 1 <= k <= n and repeats >= 1")
    profile(args.n, args.k, args.repeats)
