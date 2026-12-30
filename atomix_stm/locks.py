import threading
import time
from typing import Any, Generic, Optional, TypeVar, cast

from ._backend import HAS_NATIVE
from ._backend import NativeSeqLock as _NativeSeqLock
from .exceptions import TimeoutException

T = TypeVar("T")


class SpinLock:
    """Lightweight reentrant spin lock wrapper around threading.RLock."""

    __slots__ = ("_lock", "_owner", "_recursion_count", "_spin_count")

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._owner: Optional[int] = None
        self._spin_count = 0
        self._recursion_count = 0

    def acquire(self, timeout: Optional[float] = None) -> bool:
        if timeout is None:
            timeout = -1.0
        acquired = self._lock.acquire(timeout=timeout)
        if acquired:
            ident = threading.current_thread().ident
            if self._owner != ident:
                self._owner = ident
                self._recursion_count = 1
                self._spin_count = 1
            else:
                self._recursion_count += 1
            return True
        return False

    def release(self) -> None:
        if self._owner != threading.current_thread().ident:
            raise RuntimeError("Lock not owned by current thread")
        self._recursion_count -= 1
        if self._recursion_count == 0:
            self._owner = None
        self._lock.release()

    def __enter__(self) -> "SpinLock":
        self.acquire()
        return self

    def __exit__(self, *args: Any) -> None:
        self.release()

    @property
    def spin_count(self) -> int:
        return self._spin_count


class RWLock:
    """Reader-Writer lock allowing multiple readers or a single writer."""

    def __init__(self) -> None:
        self._readers = 0
        self._writers = 0
        self._pending_writers = 0
        self._lock = threading.RLock()
        self._read_ready = threading.Condition(self._lock)
        self._write_ready = threading.Condition(self._lock)

    def acquire_read(self, timeout: Optional[float] = None) -> bool:
        deadline = (time.monotonic() + timeout) if timeout is not None else None
        with self._read_ready:
            while self._writers > 0 or self._pending_writers > 0:
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not self._read_ready.wait(remaining):
                        return False
                else:
                    self._read_ready.wait()
            self._readers += 1
            return True

    def release_read(self) -> None:
        with self._read_ready:
            self._readers -= 1
            if self._readers == 0:
                self._write_ready.notify_all()

    def acquire_write(self, timeout: Optional[float] = None) -> bool:
        deadline = (time.monotonic() + timeout) if timeout is not None else None
        with self._write_ready:
            self._pending_writers += 1
            try:
                while self._writers > 0 or self._readers > 0:
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0 or not self._write_ready.wait(remaining):
                            return False
                    else:
                        self._write_ready.wait()
                self._writers += 1
                return True
            finally:
                self._pending_writers -= 1

    def release_write(self) -> None:
        with self._write_ready:
            self._writers -= 1
            self._write_ready.notify_all()
            self._read_ready.notify_all()


class SeqLock(Generic[T]):
    """
    Sequence-versioned reference cell supporting concurrent reads and synchronized writes/CAS.

    When the optional Rust native accelerator (`atomix_stm._native`) is available,
    operations delegate to `NativeSeqLock` backed by hardware `AtomicU64` sequence
    counters and `parking_lot::RwLock` (safe under Python 3.13t/3.14t No-GIL).

    In pure-Python fallback mode, writes and CAS synchronize via an internal
    `threading.Lock` and readers perform optimistic double-checked sequence reads.
    """

    __slots__ = ("_native", "_sequence", "_value", "_write_lock_obj")

    def __init__(self, initial_value: T) -> None:
        self._native: Any = (
            _NativeSeqLock(initial_value)
            if (HAS_NATIVE and _NativeSeqLock is not None)
            else None
        )
        self._sequence = 0
        self._value = initial_value
        self._write_lock_obj: Optional[threading.Lock] = (
            None if self._native is not None else threading.Lock()
        )

    @property
    def _write_lock(self) -> threading.Lock:
        if self._write_lock_obj is None:
            self._write_lock_obj = threading.Lock()
        return self._write_lock_obj

    def read(self) -> T:
        if self._native is not None:
            return cast(T, self._native.read())
        spins: int = 0
        max_spins: int = 100000
        while True:
            seq1 = self._sequence
            if seq1 & 1:
                spins += 1
                if spins > max_spins:
                    raise TimeoutException(
                        f"SeqLock.read() exceeded {max_spins} spins - "
                        f"possible writer starvation or deadlock"
                    )
                time.sleep(min(0.001, 1e-6 * (2 ** min(spins, 10))))
                continue

            value = self._value
            seq2 = self._sequence
            if seq1 == seq2:
                return value

            spins += 1
            if spins > max_spins:
                raise TimeoutException(
                    f"SeqLock.read() exceeded {max_spins} spins - "
                    f"extreme write contention"
                )

    def read_with_seq(self) -> tuple[int, T]:
        """Return a consistent (sequence, value) snapshot pair."""
        if self._native is not None:
            seq, val = self._native.read_with_seq()
            return int(seq), cast(T, val)
        spins: int = 0
        max_spins: int = 100000
        while True:
            seq1 = self._sequence
            if seq1 & 1:
                spins += 1
                if spins > max_spins:
                    raise TimeoutException(
                        f"SeqLock.read_with_seq() exceeded {max_spins} spins"
                    )
                time.sleep(min(0.001, 1e-6 * (2 ** min(spins, 10))))
                continue
            value = self._value
            seq2 = self._sequence
            if seq1 == seq2:
                return seq1, value
            spins += 1
            if spins > max_spins:
                raise TimeoutException(
                    f"SeqLock.read_with_seq() exceeded {max_spins} spins"
                )

    def write(self, new_value: T) -> None:
        if self._native is not None:
            self._native.write(new_value)
            return
        with self._write_lock:
            self._sequence += 1
            self._value = new_value
            self._sequence += 1

    def get_version(self) -> int:
        if self._native is not None:
            return int(self._native.get_version())
        return self._sequence

    def read_seq(self) -> int:
        if self._native is not None:
            return int(self._native.read_seq())
        return self._sequence

    def read_value(self) -> T:
        if self._native is not None:
            return cast(T, self._native.read())
        return self._value

    def cas(self, expected_seq: int, expected_value: T, new_value: T) -> bool:
        if self._native is not None:
            return bool(self._native.cas(expected_seq, expected_value, new_value))
        # Evaluate Python __eq__ strictly outside _write_lock to prevent re-entrant deadlocks.
        cur_seq, cur_val = self.read_with_seq()
        if cur_seq != expected_seq:
            return False
        if not (cur_val is expected_value or cur_val == expected_value):
            return False
        with self._write_lock:
            if self._sequence == expected_seq and self._value is cur_val:
                self._sequence += 1
                self._value = new_value
                self._sequence += 1
                return True
            return False

    def cas_value(self, expected_value: T, new_value: T) -> bool:
        if self._native is not None:
            return bool(self._native.cas_value(expected_value, new_value))
        # Evaluate Python __eq__ strictly outside _write_lock to prevent re-entrant deadlocks.
        for _ in range(1000):
            cur_seq, cur_val = self.read_with_seq()
            if not (cur_val is expected_value or cur_val == expected_value):
                return False
            with self._write_lock:
                if self._sequence == cur_seq and self._value is cur_val:
                    self._sequence += 1
                    self._value = new_value
                    self._sequence += 1
                    return True
        return False
