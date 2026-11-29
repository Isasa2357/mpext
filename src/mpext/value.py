import ctypes
import multiprocessing as mp

from .lock import RWLock


class _SharedValue:
    def __init__(self, value=0, *, ctx=None):
        if ctx is None:
            ctx = mp.get_context()
        self._storage = ctx.RawValue(self._ctype, value)
        self._lock = RWLock(ctx=ctx)

    @property
    def value(self):
        """Read the current value under a shared lock."""
        with self._lock.read_lock():
            return self._storage.value

    @value.setter
    def value(self, value):
        with self._lock.write_lock():
            self._storage.value = value

    def update(self, function):
        """Apply function under the write lock and return the stored value.

        The function must not access this shared value again while it runs.
        """
        with self._lock.write_lock():
            self._storage.value = function(self._storage.value)
            return self._storage.value


class IntValue(_SharedValue):
    """Shared signed 64-bit integer."""

    _ctype = ctypes.c_int64


class FloatValue(_SharedValue):
    """Shared double-precision floating-point value."""

    _ctype = ctypes.c_double


class BoolValue(_SharedValue):
    """Shared boolean."""

    _ctype = ctypes.c_bool
