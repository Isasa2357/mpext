"""Compare local and contended shared arithmetic over the same total workload."""

import argparse
import multiprocessing as mp
from statistics import median
from time import perf_counter_ns

import mpext


def add(value, operand, count):
    for _ in range(count):
        value += operand
    return value


def subtract(value, operand, count):
    for _ in range(count):
        value -= operand
    return value


def multiply(value, operand, count):
    for _ in range(count):
        value *= operand
    return value


def divide(value, operand, count):
    for _ in range(count):
        value /= operand
    return value


def worker(run, shared, operand, count, barrier, index, starts, ends):
    barrier.wait(timeout=60)
    start = perf_counter_ns()
    run(shared, operand, count)
    end = perf_counter_ns()
    starts[index] = start
    ends[index] = end


def time_shared(ctx, cls, initial, run, operand, counts):
    shared = cls(initial, ctx=ctx)
    k = len(counts)
    barrier = ctx.Barrier(k)
    starts, ends = ctx.RawArray("q", k), ctx.RawArray("q", k)
    processes = []
    try:
        for index, count in enumerate(counts):
            args = (run, shared, operand, count, barrier, index, starts, ends)
            process = ctx.Process(target=worker, args=args)
            process.start()
            processes.append(process)
        for process in processes:
            process.join()
            if process.exitcode != 0:
                raise RuntimeError(f"worker {process.pid} exited with {process.exitcode}")
        return max(ends) - min(starts), shared.value
    finally:
        for process in processes:
            if process.is_alive():
                process.terminate()
            process.join()
            process.close()


def benchmark(n, k, repeats):
    ctx = mp.get_context("spawn")
    size, extra = divmod(n, k)
    counts = [size + (index < extra) for index in range(k)]
    print(f"total operations={n}, shared workers={k}, repeats={repeats}, start=spawn")
    print("type       op   local_ms   shared_ms   shared/local", flush=True)
    for number, cls in ((int, mpext.IntValue), (float, mpext.FloatValue)):
        initial = number(1024)
        signed = -initial if n % 2 else initial
        for symbol, run, operand, expected in (
            ("+=", add, 1, initial + n),
            ("-=", subtract, 1, initial - n),
            ("*=", multiply, -1, signed),
            ("/=", divide, -1, signed),
        ):
            operand = number(operand)
            local_times, shared_times = [], []
            for _ in range(repeats):
                start = perf_counter_ns()
                local = run(initial, operand, n)
                local_times.append(perf_counter_ns() - start)
                elapsed, shared = time_shared(ctx, cls, initial, run, operand, counts)
                if local != expected or shared != expected:
                    raise AssertionError(f"expected {expected}, got {local=} and {shared=}")
                shared_times.append(elapsed)
            local_ns, shared_ns = median(local_times), median(shared_times)
            print(f"{cls.__name__:<10} {symbol} {local_ns / 1e6:10.3f}"
                  f" {shared_ns / 1e6:11.3f} {shared_ns / local_ns:14.1f}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-n", type=int, default=50001, help="total operations per sample")
    parser.add_argument("-k", type=int, default=4, help="number of shared workers")
    parser.add_argument("--repeats", type=int, default=5, help="samples per median")
    args = parser.parse_args()
    if not 1 <= args.k <= args.n or args.repeats < 1:
        parser.error("expected 1 <= k <= n and repeats >= 1")
    benchmark(args.n, args.k, args.repeats)
