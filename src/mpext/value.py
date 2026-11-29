import ctypes
import multiprocessing as mp
import operator
from uuid import uuid4

from .lock import ReadMostlyRWLock, WriteMostlyRWLock


class _SharedValue:
    def __init__(self, value=0, *, ctx=None, lock_type=ReadMostlyRWLock):
        if not isinstance(lock_type, type) or not issubclass(
            lock_type, (ReadMostlyRWLock, WriteMostlyRWLock)
        ):
            raise TypeError("lock_type must be a ReadMostlyRWLock or WriteMostlyRWLock class")
        if ctx is None:
            ctx = mp.get_context()
        self._storage = ctx.RawValue(self._ctype, value)
        self._lock = lock_type(ctx=ctx)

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


class _NumericValue(_SharedValue):
    def __init__(self, value=0, *, ctx=None, lock_type=ReadMostlyRWLock):
        super().__init__(value, ctx=ctx, lock_type=lock_type)
        # Unlike id(), this ordering key stays the same in spawned workers.
        self._lock_order = uuid4().int

    def _calculate(self, other, operation, *, reverse=False, inplace=False):
        own_lock = self._lock.write_lock if inplace else self._lock.read_lock
        if not isinstance(other, _NumericValue):
            if not isinstance(other, (int, float)):
                return NotImplemented
            with own_lock():
                return self._calculate_locked(other, operation, reverse, inplace)

        # Aliases of the same shared value use one non-reentrant lock.
        if self._lock_order == other._lock_order:
            with own_lock():
                return self._calculate_locked(other._storage.value, operation, reverse, inplace)

        first, second = own_lock, other._lock.read_lock
        if other._lock_order < self._lock_order:
            first, second = second, first
        with first():
            with second():
                return self._calculate_locked(other._storage.value, operation, reverse, inplace)

    def _calculate_locked(self, other, operation, reverse, inplace):
        current = self._storage.value
        result = operation(other, current) if reverse else operation(current, other)
        if inplace:
            self._store_result(result)
            return self
        return result

    def _store_result(self, result):
        self._storage.value = result

    def __add__(self, other):
        return self._calculate(other, operator.add)

    __radd__ = __add__

    def __iadd__(self, other):
        return self._calculate(other, operator.add, inplace=True)

    def __sub__(self, other):
        return self._calculate(other, operator.sub)

    def __rsub__(self, other):
        return self._calculate(other, operator.sub, reverse=True)

    def __isub__(self, other):
        return self._calculate(other, operator.sub, inplace=True)

    def __mul__(self, other):
        return self._calculate(other, operator.mul)

    __rmul__ = __mul__

    def __imul__(self, other):
        return self._calculate(other, operator.mul, inplace=True)

    def __truediv__(self, other):
        return self._calculate(other, operator.truediv)

    def __rtruediv__(self, other):
        return self._calculate(other, operator.truediv, reverse=True)

    def __itruediv__(self, other):
        return self._calculate(other, operator.truediv, inplace=True)


class IntValue(_NumericValue):
    """Shared signed 64-bit integer."""

    _ctype = ctypes.c_int64

    def __itruediv__(self, other):
        return self._calculate(other, self._quotient, inplace=True)

    @staticmethod
    def _quotient(left, right):
        if isinstance(right, int):
            # Avoid rounding a 64-bit integer through a Python float.
            quotient, remainder = divmod(left, right)
            if remainder:
                raise ValueError("IntValue requires an integer result")
            return quotient
        return left / right

    def _store_result(self, result):
        if isinstance(result, float):
            if not result.is_integer():
                raise ValueError("IntValue requires an integer result")
            result = int(result)
        if not -(2**63) <= result < 2**63:
            raise OverflowError("result exceeds the signed 64-bit range")
        self._storage.value = result


class FloatValue(_NumericValue):
    """Shared double-precision floating-point value."""

    _ctype = ctypes.c_double


class BoolValue(_SharedValue):
    """Shared boolean."""

    _ctype = ctypes.c_bool
