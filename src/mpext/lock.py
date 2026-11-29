import multiprocessing as mp
from contextlib import contextmanager


def _has_permit(semaphore):
    # Semaphore.get_value() is unavailable on some multiprocessing platforms.
    if not semaphore.acquire(False):
        return False
    semaphore.release()
    return True


class RWLock:
    """Non-reentrant, writer-preferring interprocess read/write lock.

    Pass the same instance to each process at startup. Create it with the
    multiprocessing context used to start those processes. Waiting writers
    can delay readers indefinitely. Writers have no FIFO ordering guarantee.
    """

    def __init__(self, *, ctx=None):
        if ctx is None:
            ctx = mp.get_context()
        # Readers use the monitor only on entry and exit. A writer holds it
        # for its whole critical section after all active readers have left.
        self._changed = ctx.Condition(ctx.Lock())
        self._readers = ctx.RawValue("q", 0)
        self._waiting_readers = ctx.RawValue("q", 0)
        self._draining_writers = ctx.RawValue("q", 0)
        self._writers = ctx.Semaphore(0)  # one permit per waiting or active writer

    @contextmanager
    def read_lock(self):
        """Admit a reader when no writer is active or waiting."""
        with self._changed:
            while _has_permit(self._writers):
                self._waiting_readers.value += 1
                try:
                    self._changed.wait()
                finally:
                    self._waiting_readers.value -= 1
            self._readers.value += 1
        try:
            yield
        finally:
            with self._changed:
                self._readers.value -= 1
                if not self._readers.value and self._draining_writers.value:
                    self._changed.notify_all()

    def _unregister_writer(self):
        # Called with the monitor held. New writers can still register.
        self._writers.acquire()
        if self._waiting_readers.value and not _has_permit(self._writers):
            self._changed.notify_all()

    @contextmanager
    def write_lock(self):
        """Block new readers and wait for exclusive access."""
        # Publish intent even if another writer already holds the monitor.
        # All permit probes and removals are serialized by that monitor.
        self._writers.release()
        try:
            self._changed.acquire()
        except BaseException:
            # An interrupted acquisition can leave readers asleep on our permit.
            with self._changed:
                self._unregister_writer()
            raise
        try:
            while self._readers.value:
                self._draining_writers.value += 1
                try:
                    self._changed.wait()
                finally:
                    self._draining_writers.value -= 1
            yield
        finally:
            try:
                self._unregister_writer()
            finally:
                self._changed.release()
