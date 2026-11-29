import multiprocessing as mp
from contextlib import contextmanager


class RWLock:
    """Non-reentrant, writer-preferring interprocess read/write lock.

    Pass the same instance to each process at startup. Create it with the
    multiprocessing context used to start those processes. Waiting writers
    can delay readers indefinitely. Writers have no FIFO ordering guarantee.
    """

    def __init__(self, *, ctx=None):
        if ctx is None:
            ctx = mp.get_context()
        self._changed = ctx.Condition(ctx.Lock())
        # One writer or the entire current group of readers owns this lock.
        # The first and last reader can be different processes, hence Lock.
        self._resource = ctx.Lock()
        self._readers = ctx.RawValue("q", 0)
        self._waiting_readers = ctx.RawValue("q", 0)
        self._writers = ctx.RawValue("q", 0)  # waiting and active

    @contextmanager
    def read_lock(self):
        """Admit a reader when no writer is active or waiting."""
        with self._changed:
            if self._writers.value:
                self._waiting_readers.value += 1
                try:
                    while self._writers.value:
                        self._changed.wait()
                finally:
                    self._waiting_readers.value -= 1
            if not self._readers.value:
                # No registered writer and no active readers: resource is free.
                self._resource.acquire()
            self._readers.value += 1
        try:
            yield
        finally:
            with self._changed:
                self._readers.value -= 1
                if not self._readers.value:
                    self._resource.release()

    @contextmanager
    def write_lock(self):
        """Block new readers and wait for exclusive access."""
        with self._changed:
            self._writers.value += 1
        try:
            with self._resource:
                yield
        finally:
            with self._changed:
                self._writers.value -= 1
                if not self._writers.value and self._waiting_readers.value:
                    self._changed.notify_all()
