# mpext

Process synchronization tools for Python's multiprocessing module.

Install from this checkout with `python -m pip install -e .`.

## RWLock

Readers can run concurrently. Once a writer is waiting, new readers wait
until active readers finish and all queued writers have had a chance to write.
Each writer has exclusive access.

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
    lock = mpext.RWLock(ctx=ctx)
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

## Shared values

`IntValue` stores a signed 64-bit integer, `FloatValue` stores a
double-precision float, and `BoolValue` stores a boolean. Initial values
default to zero or false. Each instance owns an `RWLock`. Create it in
the parent using the workers' multiprocessing context and pass it to
workers at startup.

```python
counter = mpext.IntValue(0, ctx=ctx)
counter.value = 10
current = counter.value
new_count = counter.update(lambda n: n + 1)
```

Reading `.value` acquires a shared lock. Assignment acquires an exclusive
lock. An expression such as `counter.value += 1` releases the read lock
before acquiring the write lock. Use `update(function)` for an atomic
read-modify-write operation. It returns the stored result. The function
runs under the write lock, so accessing the same instance inside it can
deadlock.

Run the tests with `python -m unittest discover -s tests -v` after installation.
