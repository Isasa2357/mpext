# mpext

Process synchronization tools for Python's multiprocessing module.

Install from this checkout with `python -m pip install -e .`. This experimental
branch builds a CPython extension and requires a C++20 compiler and the
Python development headers. The build and spawn tests were verified on
Windows x64 with CPython 3.14 and MSVC. POSIX builds require GCC or Clang
with lock-free, address-independent 32-bit hardware atomics and have not been tested.

## ReadMostlyRWLock

This lock is optimized for frequent reads and occasional writes.
Readers can run concurrently. Once a writer is waiting, new readers wait
until active readers finish and all queued writers have had a chance to write.
Each writer has exclusive access.

This native implementation distributes reader announcements across
`ReadMostlyRWLock(ctx=ctx, slots=16)` counters. Each process selects a slot by atomic
round-robin on its first read of a binding. Slots are 64 bytes apart.
Threads within a process and additional processes can safely share a counted slot.
A reader checks the writer gate, increments its slot and rechecks the gate.
If a writer arrived it rolls back that speculative increment and joins the
waiting readers. Writers register before acquiring the writer mutex and
scan the slots under that mutex. A writer parks on a separate process-shared
condition while a live slot drains. Read release only signals that condition
when the final occupant leaves the slot a writer is waiting for.
The native code uses sequentially consistent C++20 atomic operations on the
shared mapping. The default reserves 1,088 bytes of shared slot storage per
lock plus two multiprocessing conditions. Larger slot counts reduce collisions
but increase the scan length for each write. Distributed reader indicators
are discussed by Dice and Kogan. [USENIX ATC 2019](https://www.usenix.org/system/files/atc19-dice.pdf)

Create the lock in the parent and pass it to workers at startup. Use the same
multiprocessing context for the lock and the processes.

```python
import multiprocessing as mp

import mpext


def increment(lock, counter):
    with lock.write_lock():
        counter.value += 1


if __name__ == "__main__":
    ctx = mp.get_context("spawn")
    lock = mpext.ReadMostlyRWLock(ctx=ctx)
    counter = ctx.RawValue("q", 0)
    worker = ctx.Process(target=increment, args=(lock, counter))
    worker.start()
    worker.join()
    with lock.read_lock():
        print(counter.value)
```

Use each lock once per critical section. Nesting acquisitions or upgrading
from read to write can deadlock. Writers have no FIFO guarantee, and a
continuous stream of writers can delay readers indefinitely.

## WriteMostlyRWLock

Use `WriteMostlyRWLock(ctx=ctx)` when most critical sections update the
resource. Each `with lock.write_lock()` acquires one multiprocessing
mutex. The first reader acquires the same mutex for its group and the
last reader releases it. A separate mutex protects the reader count.
Readers can join an active group while writers are waiting, so overlapping
readers can delay writers indefinitely. The lock is non-reentrant.

Create it in the parent with the workers' multiprocessing context and pass
it to them at startup, just as for `ReadMostlyRWLock`.

## Shared values

`IntValue` stores a signed 64-bit integer, `FloatValue` stores a
double-precision float, and `BoolValue` stores a boolean. Initial values
default to zero or false. Each value creates its own lock using the supplied
multiprocessing context. The default is `ReadMostlyRWLock`. Pass
`lock_type=mpext.WriteMostlyRWLock` for frequent updates, or select
`lock_type=mpext.ReadMostlyRWLock` explicitly for frequent reads.
Create the value in the parent and pass it to workers at startup.

```python
counter = mpext.IntValue(0, ctx=ctx, lock_type=mpext.WriteMostlyRWLock)
counter.value = 10
current = counter.value
new_count = counter.update(lambda n: n + 1)
```

`IntValue` and `FloatValue` support `+`, `-`, `*`, and `/` with each other
and with Python `int` and `float` on either side. These operations return
a Python number. Use `+=`, `-=`, `*=`, or `/=` to update a shared instance
in place. The target holds its write lock throughout the update. A distinct
shared operand holds a read lock during the same operation.

```python
count = mpext.IntValue(6, ctx=ctx)
step = mpext.FloatValue(0.5, ctx=ctx)
ratio = count / 4      # 1.5 (float)
step *= count          # step.value is 3.0
count += step          # count.value is 9
```

An in-place operation on an `IntValue` must produce an integral result
within the signed 64-bit range. A fractional result raises `ValueError`,
and an out-of-range integer raises `OverflowError`. A failed operation
leaves the shared value unchanged.

Reading `.value` acquires a shared lock. Assignment acquires an exclusive
lock. An expression such as `counter.value += 1` releases the read lock
before acquiring the write lock. Use `update(function)` for an atomic
read-modify-write operation. It returns the stored result. The function
runs under the write lock, so accessing the same instance inside it can
deadlock.

Run the tests with `python -m unittest discover -s tests -v` after installation.

## Arithmetic benchmark

After installation, run `python benchmarks/value_arithmetic.py -n 50001 -k 4 --repeats 5`.
Each row compares a local Python number, an mpext shared value, and a
`multiprocessing.Value` with its default recursive lock. Both shared cases
split the same total number of updates to one instance evenly across the
workers (one extra update per worker for the remainder). The two shared
cases alternate order between trials. Every `multiprocessing.Value` update
holds `with value.get_lock()` around the read, arithmetic, and write.

Timings are median wall-clock milliseconds. The shared interval starts with
the first worker entering its loop after a startup barrier and ends when the
last worker finishes its loop. Each trial checks the final value. Addition
and subtraction use one. Multiplication and division use minus one to keep
the magnitude bounded. Python true division changes a local integer to a
float on the first iteration. `IntValue` division keeps its integer storage.
The integer `multiprocessing.Value("q")` division case uses `divmod` and
stores the exact integer quotient, as direct `/=` produces a float.

Run `python benchmarks/shared_operand_arithmetic.py -n 50001 -k 4 --repeats 5`
to give all workers the same pair of shared values. Each update holds both
locks while reading the operands and writing the result to the left operand.
mpext uses a write lock on the left and a read lock on the right.
`multiprocessing.Value` uses both default recursive locks. Each row measures
one fixed acquisition order for both implementations. The benchmark assigns
the roles of the two mpext values using their existing order keys. It checks
both operand values after each trial.

Run `python benchmarks/profile_rwlock.py -k 4` to compare the write paths
and measure time inside the lock. Use `-k 1` for the uncontended case.
The first table reports uninstrumented median wall time for 50,001 operations.
The write profile then times individual calls during one additional run.
Its microseconds per update sum elapsed time across workers, including time
blocked, divided by the total update count. Worker waits can overlap, and
instrumentation adds overhead.

In the write-only workload, each writer increments the atomic writer count,
acquires the state mutex, scans the reader slots and decrements the count
before unlocking. The native profile rows time registration, the slot scan
and deregistration. Time parked within a scan that encounters a live slot
is outside the native scan call.
