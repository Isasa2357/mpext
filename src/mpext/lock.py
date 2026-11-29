import ctypes
import multiprocessing as mp
from contextlib import contextmanager
from operator import index

from . import _slot_atomic as atomic


class WriteMostlyRWLock:
    """Process-shared lock optimized for writes using one exclusive mutex.

    Readers share the mutex as a group. Readers may join an active group
    while a writer waits, so overlapping readers can starve writers.
    """

    def __init__(self, *, ctx=None):
        if ctx is None:
            ctx = mp.get_context()
        self._reader_state = ctx.Lock()
        # The first and last reader may run in different processes.
        self._resource = ctx.Lock()
        self._readers = ctx.RawValue("q", 0)

    @contextmanager
    def read_lock(self):
        """Hold the resource for the group from its first entry to its last exit."""
        with self._reader_state:
            if self._readers.value == 0:
                self._resource.acquire()
            self._readers.value += 1
        try:
            yield
        finally:
            with self._reader_state:
                self._readers.value -= 1
                if self._readers.value == 0:
                    self._resource.release()

    def write_lock(self):
        """Return the resource mutex for use as an exclusive context manager."""
        return self._resource


class ReadMostlyRWLock:
    """Writer-preferring process-shared lock with counted native reader slots."""

    def __init__(self, *, ctx=None, slots=16):
        if ctx is None:
            ctx = mp.get_context()
        self._slots = index(slots)
        if not 1 <= self._slots <= 2**31 - 1:
            raise ValueError("slots must be a positive 32-bit integer")
        self._storage = ctx.RawArray(ctypes.c_uint32, 16 * (1 + self._slots))
        self._native = atomic.bind(self._storage, self._slots)
        self._changed = ctx.Condition(ctx.Lock())
        self._drained = ctx.Condition(ctx.Lock())
        self._waiting_readers = ctx.RawValue("q", 0)

    def __getstate__(self):
        state = self.__dict__.copy()
        del state["_native"]
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self._native = atomic.bind(self._storage, self._slots)

    def _notify_drain(self):
        # A writer can own _changed while draining, so this wait queue has
        # its own mutex. The writer rechecks the slot under this mutex.
        with self._drained:
            self._drained.notify()

    @contextmanager
    def read_lock(self):
        """Register in a counted slot and recheck the writer gate before entry."""
        state = self._native
        admitted = atomic.try_read(state)
        if admitted != 1:
            if admitted < 0:
                self._notify_drain()
            with self._changed:
                while atomic.has_writer(state):
                    self._waiting_readers.value += 1
                    try:
                        self._changed.wait()
                    finally:
                        self._waiting_readers.value -= 1
                # A newly registered writer must acquire _changed before scanning.
                atomic.enter_under_monitor(state)
        try:
            yield
        finally:
            if atomic.end_read(state):
                self._notify_drain()

    def _unregister_writer(self):
        if atomic.unregister_writer(self._native) and self._waiting_readers.value:
            self._changed.notify_all()

    @contextmanager
    def write_lock(self):
        """Close the gate before queueing, then drain announced readers."""
        state = self._native
        atomic.register_writer(state)
        try:
            self._changed.acquire()
        except BaseException:
            with self._changed:
                self._unregister_writer()
            raise
        try:
            while atomic.arm_drain(state):
                try:
                    with self._drained:
                        while atomic.still_draining(state):
                            self._drained.wait()
                finally:
                    atomic.disarm(state)
            yield
        finally:
            try:
                self._unregister_writer()
            finally:
                self._changed.release()
