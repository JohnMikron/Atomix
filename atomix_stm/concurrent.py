"""
Drop-In No-GIL Concurrency Primitives for Python 3.13+ / 3.14+.

Automatically accelerated by the optional safe-Rust native backend
(`atomix_stm._native`, `#![forbid(unsafe_code)]`, `gil_used = false`) when
installed, with a thread-safe sharded pure-Python fallback.
"""

import functools
import threading
import time
from collections import OrderedDict, namedtuple
from collections.abc import Iterable, Iterator, MutableMapping
from typing import (
    Any,
    Callable,
    Generic,
    Optional,
    TypeVar,
    Union,
    cast,
)

from ._backend import HAS_NATIVE
from ._backend import NativeAtomicBool as _NativeAtomicBool
from ._backend import NativeAtomicInt as _NativeAtomicInt
from ._backend import NativeConcurrentDict as _NativeConcurrentDict
from ._backend import NativeLRUCache as _NativeLRUCache

K = TypeVar("K")
V = TypeVar("V")
T = TypeVar("T")

CacheInfo = namedtuple("CacheInfo", ["hits", "misses", "maxsize", "currsize"])


class _RemoveSentinel:
    """Sentinel returned from ConcurrentDict.compute() to delete a key."""

    def __repr__(self) -> str:
        return "<REMOVE>"


class _MissingSentinel:
    def __repr__(self) -> str:
        return "<MISSING>"


REMOVE = _RemoveSentinel()
_MISSING = _MissingSentinel()


class AtomicIntHandle:
    """
    Per-thread handle to a shared `AtomicInt` / `AtomicCounter`.

    In Rust mode, each thread owns its own Python wrapper around the shared
    `Arc<AtomicI64>` with methods bound directly to the PyO3 C methods,
    eliminating both CPython `PyObject` reference-count contention and Python
    wrapper stack frames across 1–32+ worker threads.
    """

    def __init__(
        self, native_handle: Optional[Any], parent: Optional["AtomicInt"]
    ) -> None:
        self._native = native_handle
        self._parent = parent
        if native_handle is not None:
            self.get = native_handle.get  # type: ignore[method-assign]
            self.set = native_handle.set  # type: ignore[method-assign]
            self.get_and_set = native_handle.get_and_set  # type: ignore[method-assign]
            self.inc = native_handle.inc  # type: ignore[method-assign]
            self.dec = native_handle.dec  # type: ignore[method-assign]
            self.add_and_get = native_handle.add_and_get  # type: ignore[method-assign]
            self.get_and_add = native_handle.get_and_add  # type: ignore[method-assign]
            self.compare_and_swap = native_handle.compare_and_swap  # type: ignore[method-assign]
            self.fetch_max = native_handle.fetch_max  # type: ignore[method-assign]
            self.fetch_min = native_handle.fetch_min  # type: ignore[method-assign]

    def get(self) -> int:
        if self._native is not None:
            return int(self._native.get())
        assert self._parent is not None
        return self._parent.get()

    def set(self, value: int) -> None:
        if self._native is not None:
            self._native.set(int(value))
            return
        assert self._parent is not None
        self._parent.set(value)

    def get_and_set(self, value: int) -> int:
        if self._native is not None:
            return int(self._native.get_and_set(int(value)))
        assert self._parent is not None
        return self._parent.get_and_set(value)

    def inc(self, delta: int = 1) -> int:
        if self._native is not None:
            return int(self._native.inc(int(delta)))
        assert self._parent is not None
        return self._parent.inc(delta)

    def dec(self, delta: int = 1) -> int:
        if self._native is not None:
            return int(self._native.dec(int(delta)))
        assert self._parent is not None
        return self._parent.dec(delta)

    def add_and_get(self, delta: int) -> int:
        if self._native is not None:
            return int(self._native.add_and_get(int(delta)))
        assert self._parent is not None
        return self._parent.add_and_get(delta)

    def get_and_add(self, delta: int) -> int:
        if self._native is not None:
            return int(self._native.get_and_add(int(delta)))
        assert self._parent is not None
        return self._parent.get_and_add(delta)

    def compare_and_swap(self, expected: int, new_value: int) -> bool:
        if self._native is not None:
            return bool(self._native.compare_and_swap(int(expected), int(new_value)))
        assert self._parent is not None
        return self._parent.compare_and_swap(expected, new_value)

    def fetch_max(self, value: int) -> int:
        if self._native is not None:
            return int(self._native.fetch_max(int(value)))
        assert self._parent is not None
        return self._parent.fetch_max(value)

    def fetch_min(self, value: int) -> int:
        if self._native is not None:
            return int(self._native.fetch_min(int(value)))
        assert self._parent is not None
        return self._parent.fetch_min(value)

    def __int__(self) -> int:
        return self.get()

    def __repr__(self) -> str:
        return f"AtomicIntHandle({self.get()})"


class AtomicInt:
    """
    Thread-safe 64-bit signed atomic integer.

    Uses hardware `AtomicI64` (`Ordering::AcqRel` / `Acquire` / `Release`) with
    64-bit two's-complement wrapping arithmetic and direct PyO3 C-method binding
    when the Rust backend is loaded, and a per-instance `threading.Lock` fallback
    in pure Python.
    """

    def __init__(self, initial: int = 0) -> None:
        self._native: Any = (
            _NativeAtomicInt(int(initial))
            if (HAS_NATIVE and _NativeAtomicInt is not None)
            else None
        )
        self._lock: Optional[threading.Lock] = (
            None if self._native is not None else threading.Lock()
        )
        self._value = int(initial)
        if self._native is not None:
            self.get = self._native.get  # type: ignore[method-assign]
            self.set = self._native.set  # type: ignore[method-assign]
            self.get_and_set = self._native.get_and_set  # type: ignore[method-assign]
            self.inc = self._native.inc  # type: ignore[method-assign]
            self.dec = self._native.dec  # type: ignore[method-assign]
            self.add_and_get = self._native.add_and_get  # type: ignore[method-assign]
            self.get_and_add = self._native.get_and_add  # type: ignore[method-assign]
            self.compare_and_swap = self._native.compare_and_swap  # type: ignore[method-assign]
            self.fetch_max = self._native.fetch_max  # type: ignore[method-assign]
            self.fetch_min = self._native.fetch_min  # type: ignore[method-assign]

    def handle(self) -> AtomicIntHandle:
        """Create an independent per-thread handle sharing the underlying atomic counter."""
        if self._native is not None:
            return AtomicIntHandle(self._native.handle(), None)
        return AtomicIntHandle(None, self)

    def get(self) -> int:
        if self._native is not None:
            return int(self._native.get())
        assert self._lock is not None
        with self._lock:
            return self._value

    def set(self, value: int) -> None:
        if self._native is not None:
            self._native.set(int(value))
            return
        assert self._lock is not None
        with self._lock:
            self._value = int(value)

    @property
    def value(self) -> int:
        return self.get()

    @value.setter
    def value(self, new_value: int) -> None:
        self.set(new_value)

    def get_and_set(self, value: int) -> int:
        if self._native is not None:
            return int(self._native.get_and_set(int(value)))
        assert self._lock is not None
        with self._lock:
            old = self._value
            self._value = int(value)
            return old

    def inc(self, delta: int = 1) -> int:
        if self._native is not None:
            return int(self._native.inc(int(delta)))
        assert self._lock is not None
        with self._lock:
            self._value += int(delta)
            return self._value

    def dec(self, delta: int = 1) -> int:
        if self._native is not None:
            return int(self._native.dec(int(delta)))
        assert self._lock is not None
        with self._lock:
            self._value -= int(delta)
            return self._value

    def add_and_get(self, delta: int) -> int:
        if self._native is not None:
            return int(self._native.add_and_get(int(delta)))
        assert self._lock is not None
        with self._lock:
            self._value += int(delta)
            return self._value

    def get_and_add(self, delta: int) -> int:
        if self._native is not None:
            return int(self._native.get_and_add(int(delta)))
        assert self._lock is not None
        with self._lock:
            old = self._value
            self._value += int(delta)
            return old

    def compare_and_swap(self, expected: int, new_value: int) -> bool:
        if self._native is not None:
            return bool(self._native.compare_and_swap(int(expected), int(new_value)))
        assert self._lock is not None
        with self._lock:
            if self._value == expected:
                self._value = int(new_value)
                return True
            return False

    def fetch_max(self, value: int) -> int:
        if self._native is not None:
            return int(self._native.fetch_max(int(value)))
        assert self._lock is not None
        with self._lock:
            old = self._value
            if value > old:
                self._value = int(value)
            return old

    def fetch_min(self, value: int) -> int:
        if self._native is not None:
            return int(self._native.fetch_min(int(value)))
        assert self._lock is not None
        with self._lock:
            old = self._value
            if value < old:
                self._value = int(value)
            return old

    def update(self, fn: Callable[[int], int]) -> int:
        """Atomically update using a CAS loop (fn must be pure/retry-safe)."""
        while True:
            cur = self.get()
            nxt = int(fn(cur))
            if self.compare_and_swap(cur, nxt):
                return nxt

    def __int__(self) -> int:
        return self.get()

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.get()})"


class AtomicCounter(AtomicInt):
    """High-throughput atomic counter with convenience reset/increment helpers."""

    def reset(self, value: int = 0) -> int:
        return self.get_and_set(value)


class AtomicBool:
    """Thread-safe atomic boolean backed by hardware AtomicBool or lock fallback."""

    def __init__(self, initial: bool = False) -> None:
        self._native: Any = (
            _NativeAtomicBool(bool(initial))
            if (HAS_NATIVE and _NativeAtomicBool is not None)
            else None
        )
        self._lock: Optional[threading.Lock] = (
            None if self._native is not None else threading.Lock()
        )
        self._value = bool(initial)
        if self._native is not None:
            self.get = self._native.get  # type: ignore[method-assign]
            self.set = self._native.set  # type: ignore[method-assign]
            self.swap = self._native.swap  # type: ignore[method-assign]
            self.compare_and_swap = self._native.compare_and_swap  # type: ignore[method-assign]
            self.toggle = self._native.toggle  # type: ignore[method-assign]

    def get(self) -> bool:
        if self._native is not None:
            return bool(self._native.get())
        assert self._lock is not None
        with self._lock:
            return self._value

    def set(self, value: bool) -> None:
        if self._native is not None:
            self._native.set(bool(value))
            return
        assert self._lock is not None
        with self._lock:
            self._value = bool(value)

    @property
    def value(self) -> bool:
        return self.get()

    @value.setter
    def value(self, new_value: bool) -> None:
        self.set(new_value)

    def swap(self, value: bool) -> bool:
        if self._native is not None:
            return bool(self._native.swap(bool(value)))
        assert self._lock is not None
        with self._lock:
            old = self._value
            self._value = bool(value)
            return old

    def compare_and_swap(self, expected: bool, new_value: bool) -> bool:
        if self._native is not None:
            return bool(self._native.compare_and_swap(bool(expected), bool(new_value)))
        assert self._lock is not None
        with self._lock:
            if self._value is bool(expected):
                self._value = bool(new_value)
                return True
            return False

    def toggle(self) -> bool:
        """Atomically invert the boolean and return the NEW value."""
        if self._native is not None:
            return bool(self._native.toggle())
        assert self._lock is not None
        with self._lock:
            self._value = not self._value
            return self._value

    def __bool__(self) -> bool:
        return self.get()

    def __repr__(self) -> str:
        return f"AtomicBool({self.get()})"


class ConcurrentDict(MutableMapping[K, V]):
    """
    Sharded concurrent mapping designed for Python 3.13t / 3.14t Free-Threading.

    - Backed by `NativeConcurrentDict` (cache-line padded Rust shards with
      unboxed primitive value storage, fast `str`/`i64` key paths, zero-heap
      empty shards, and out-of-lock `__eq__` / callbacks preventing re-entrant
      callback deadlocks) when `_native` is installed.
    - Pure-Python fallback lazily allocates striped `(Lock, dict)` shards on
      first write (tip: pass `num_shards=4` if creating thousands of small
      per-request dicts).
    - Iteration (`__iter__`, `keys`, `values`, `items`) and `snapshot()` collect
      a per-shard weakly-consistent copy and never raise
      `RuntimeError: dictionary changed size during iteration`.
    """

    def __init__(
        self,
        initial: Optional[Union[dict[K, V], Any]] = None,
        *,
        num_shards: int = 64,
    ) -> None:
        if num_shards <= 0 or (num_shards & (num_shards - 1)) != 0:
            raise ValueError("num_shards must be a positive power of two")
        self._num_shards = num_shards
        self._shard_mask = num_shards - 1

        if HAS_NATIVE and _NativeConcurrentDict is not None:
            self._native: Any = _NativeConcurrentDict(num_shards)
            self._shards: list[Optional[tuple[threading.RLock, dict[K, V]]]] = []
            self._shard_init_lock: Optional[threading.Lock] = None
            self._size: Optional[AtomicCounter] = None
            # Bind hot paths directly to PyO3 C methods (zero intermediate Python frame)
            self.get = self._native.get  # type: ignore[method-assign]
            self.put_if_absent = self._native.put_if_absent  # type: ignore[method-assign]
            self.compare_and_swap = self._native.compare_and_swap  # type: ignore[method-assign]
            self.clear = self._native.clear  # type: ignore[method-assign]
            self.snapshot = self._native.snapshot  # type: ignore[method-assign]
            self.get_many = self._native.get_many  # type: ignore[method-assign]
            self.put_many = self._native.put_many  # type: ignore[method-assign]
            self.delete_many = self._native.delete_many  # type: ignore[method-assign]
        else:
            self._native = None
            self._shards = [None] * num_shards
            self._shard_init_lock = threading.Lock()
            self._size = AtomicCounter(0)

        if initial is not None:
            if isinstance(initial, dict):
                if self._native is not None:
                    self._native.put_many(initial)
                else:
                    for k, v in initial.items():
                        self[k] = v
            else:
                for k, v in initial:
                    self[k] = v

    def _shard_idx(self, key: K) -> int:
        h = hash(key)
        return (h ^ (h >> 16) ^ (h >> 32)) & self._shard_mask

    def _shard_for(
        self, key: K, create: bool = True
    ) -> Optional[tuple[threading.RLock, dict[K, V]]]:
        idx = self._shard_idx(key)
        shard = self._shards[idx]
        if shard is not None or not create:
            return shard
        assert self._shard_init_lock is not None
        with self._shard_init_lock:
            shard = self._shards[idx]
            if shard is None:
                shard = (threading.RLock(), {})
                self._shards[idx] = shard
            return shard

    def __len__(self) -> int:
        if self._native is not None:
            return len(self._native)
        assert self._size is not None
        return self._size.get()

    def __contains__(self, key: object) -> bool:
        if self._native is not None:
            return bool(self._native.contains(key))
        shard = self._shard_for(cast(K, key), create=False)
        if shard is None:
            return False
        lock, bucket = shard
        with lock:
            return key in bucket

    def __getitem__(self, key: K) -> V:
        val = self.get(key, _MISSING)
        if val is _MISSING:
            raise KeyError(key)
        return cast(V, val)

    def __setitem__(self, key: K, value: V) -> None:
        if self._native is not None:
            self._native.set(key, value)
            return
        shard = self._shard_for(key, create=True)
        assert shard is not None
        lock, bucket = shard
        with lock:
            is_new = key not in bucket
            bucket[key] = value
        if is_new:
            assert self._size is not None
            self._size.inc(1)

    def __delitem__(self, key: K) -> None:
        if self._native is not None:
            self._native.pop(key, None, False)
            return
        shard = self._shard_for(key, create=False)
        if shard is None:
            raise KeyError(key)
        lock, bucket = shard
        with lock:
            del bucket[key]
        assert self._size is not None
        self._size.dec(1)

    def get(self, key: K, default: Any = None) -> Any:
        if self._native is not None:
            return self._native.get(key, default)
        shard = self._shard_for(key, create=False)
        if shard is None:
            return default
        lock, bucket = shard
        with lock:
            return bucket.get(key, default)

    def pop(self, key: K, default: Any = _MISSING) -> Any:
        if self._native is not None:
            if default is _MISSING:
                return self._native.pop(key, None, False)
            return self._native.pop(key, default, True)
        shard = self._shard_for(key, create=False)
        if shard is None:
            if default is _MISSING:
                raise KeyError(key)
            return default
        lock, bucket = shard
        with lock:
            if key in bucket:
                val = bucket.pop(key)
                removed = True
            else:
                if default is _MISSING:
                    raise KeyError(key)
                return default
        if removed:
            assert self._size is not None
            self._size.dec(1)
        return val

    def put_if_absent(self, key: K, value: V) -> bool:
        """Atomically insert `(key, value)` only if `key` is absent. Returns True if inserted."""
        if self._native is not None:
            return bool(self._native.put_if_absent(key, value))
        shard = self._shard_for(key, create=True)
        assert shard is not None
        lock, bucket = shard
        with lock:
            if key in bucket:
                return False
            bucket[key] = value
        assert self._size is not None
        self._size.inc(1)
        return True

    def get_or_insert(self, key: K, default: Union[V, Callable[[], V]]) -> V:
        """
        Return the existing value for `key`, or insert and return `default`
        (if callable, `default()` is invoked at most once to construct the value).

        For storing callable objects as literal values, use `put_if_absent()` or
        `get_or_insert_with(key, lambda: my_fn)`.
        """
        existing = self.get(key, _MISSING)
        if existing is not _MISSING:
            return cast(V, existing)
        candidate = default() if callable(default) else default
        while True:
            if self.put_if_absent(key, candidate):
                return candidate
            existing = self.get(key, _MISSING)
            if existing is not _MISSING:
                return cast(V, existing)

    def get_or_insert_with(self, key: K, factory: Callable[[], V]) -> V:
        """
        Return the existing value for `key`, or invoke `factory()` (at most once)
        and insert the returned value without ambiguity for callable values.
        """
        existing = self.get(key, _MISSING)
        if existing is not _MISSING:
            return cast(V, existing)
        candidate = factory()
        while True:
            if self.put_if_absent(key, candidate):
                return candidate
            existing = self.get(key, _MISSING)
            if existing is not _MISSING:
                return cast(V, existing)

    def compare_and_swap(self, key: K, expected: V, new_value: V) -> bool:
        """Atomically replace `key`'s value with `new_value` iff current value == `expected`."""
        if self._native is not None:
            return bool(self._native.compare_and_swap(key, expected, new_value))
        shard = self._shard_for(key, create=False)
        if shard is None:
            return False
        lock, bucket = shard
        with lock:
            if key not in bucket:
                return False
            cur = bucket[key]
            if cur is expected or cur == expected:
                bucket[key] = new_value
                return True
            return False

    def compute(self, key: K, fn: Callable[[Optional[V]], Any]) -> Any:
        """
        Atomically compute a new value for `key` given `fn(current_or_none)`.

        Return `REMOVE` from `fn` to delete the key atomically (returns `None`).
        Otherwise stores and returns the computed value.
        Note: `fn` should be pure / retry-safe when using the optimistic Rust backend.
        """
        if self._native is not None:
            return self._native.compute(key, fn, REMOVE)
        shard = self._shard_for(key, create=True)
        assert shard is not None
        lock, bucket = shard
        size_delta = 0
        with lock:
            existed = key in bucket
            current = bucket.get(key, None)
            result = fn(current)
            if result is REMOVE:
                if existed:
                    del bucket[key]
                    size_delta = -1
                out: Any = None
            else:
                bucket[key] = result
                if not existed:
                    size_delta = 1
                out = result
        if size_delta > 0:
            assert self._size is not None
            self._size.inc(1)
        elif size_delta < 0:
            assert self._size is not None
            self._size.dec(1)
        return out

    def update_atomic(
        self,
        key: K,
        fn: Callable[[V], V],
        default: Any = _MISSING,
    ) -> V:
        """
        Atomically transform `key`'s value via `fn(current)` and return the new value.
        If `key` is absent, uses `default` (or raises KeyError if no default provided).

        Uses a distinct `_MISSING` sentinel on the Rust path so keys legitimately
        mapped to `None` are never confused with absent keys (zero TOCTOU race).
        """
        if self._native is not None:

            def _adapter(cur: Any) -> V:
                if cur is _MISSING:
                    if default is _MISSING:
                        raise KeyError(key)
                    return fn(cast(V, default))
                return fn(cast(V, cur))

            return cast(V, self._native.compute(key, _adapter, REMOVE, 10000, _MISSING))

        shard = self._shard_for(key, create=True)
        assert shard is not None
        lock, bucket = shard
        inserted = False
        with lock:
            if key in bucket:
                cur = bucket[key]
            elif default is not _MISSING:
                cur = cast(V, default)
                inserted = True
            else:
                raise KeyError(key)
            new_val = fn(cur)
            bucket[key] = new_val
        if inserted:
            assert self._size is not None
            self._size.inc(1)
        return new_val

    def get_many(self, keys: Iterable[K], default: Any = None) -> list[Any]:
        """Batch lookup amortizing the Python↔Rust boundary across multiple keys."""
        if self._native is not None:
            return cast(list[Any], self._native.get_many(keys, default))
        return [self.get(k, default) for k in keys]

    def put_many(self, items: Union[dict[K, V], Iterable[tuple[K, V]]]) -> int:
        """Batch insert/update from a dict or iterable of `(key, value)` pairs."""
        if self._native is not None:
            return int(self._native.put_many(items))
        count = 0
        if isinstance(items, dict):
            for k, v in items.items():
                self[k] = v
                count += 1
        else:
            for k, v in items:
                self[k] = v
                count += 1
        return count

    def delete_many(self, keys: Iterable[K]) -> int:
        """Batch delete keys; returns the count of keys actually removed."""
        if self._native is not None:
            return int(self._native.delete_many(keys))
        removed = 0
        sentinel = object()
        for k in keys:
            if self.pop(k, sentinel) is not sentinel:
                removed += 1
        return removed

    def clear(self) -> None:
        if self._native is not None:
            self._native.clear()
            return
        removed = 0
        for shard in self._shards:
            if shard is not None:
                lock, bucket = shard
                with lock:
                    removed += len(bucket)
                    bucket.clear()
        if removed:
            assert self._size is not None
            self._size.dec(removed)

    def snapshot(self) -> dict[K, V]:
        """Return a shallow dict copy across all shards (safe during concurrent mutations)."""
        if self._native is not None:
            return cast(dict[K, V], self._native.snapshot())
        result: dict[K, V] = {}
        for shard in self._shards:
            if shard is not None:
                lock, bucket = shard
                with lock:
                    if bucket:
                        result.update(bucket)
        return result

    def __iter__(self) -> Iterator[K]:
        if self._native is not None:
            return iter(cast(list[K], self._native.keys_list()))
        keys: list[K] = []
        for shard in self._shards:
            if shard is not None:
                lock, bucket = shard
                with lock:
                    keys.extend(bucket.keys())
        return iter(keys)

    def keys(self) -> Any:
        if self._native is not None:
            return cast(list[K], self._native.keys_list())
        return list(self.__iter__())

    def values(self) -> Any:
        if self._native is not None:
            return cast(list[V], self._native.values_list())
        vals: list[V] = []
        for shard in self._shards:
            if shard is not None:
                lock, bucket = shard
                with lock:
                    vals.extend(bucket.values())
        return vals

    def items(self) -> Any:
        if self._native is not None:
            return cast(list[tuple[K, V]], self._native.items_list())
        pairs: list[tuple[K, V]] = []
        for shard in self._shards:
            if shard is not None:
                lock, bucket = shard
                with lock:
                    pairs.extend(bucket.items())
        return pairs

    def __repr__(self) -> str:
        return f"ConcurrentDict({self.snapshot()!r})"


class _LRUShard(Generic[K, V]):
    __slots__ = ("capacity", "clear_epoch", "data", "inflight", "lock")

    def __init__(self, capacity: int) -> None:
        self.lock = threading.Lock()
        self.capacity = capacity
        self.clear_epoch = 0
        # key -> (value, expire_monotonic_or_none, ttl_duration_or_none)
        self.data: OrderedDict[K, tuple[V, Optional[float], Optional[float]]] = (
            OrderedDict()
        )
        # key -> (leader_thread_ident, Event) for singleflight coalescing in get_or_compute()
        self.inflight: dict[K, tuple[int, threading.Event]] = {}


class ThreadSafeLRUCache(Generic[K, V]):
    """
    Sharded Thread-Safe SIEVE / LRU Cache with optional TTL/TTI and per-key
    singleflight coalescing.

    - Automatically backed by safe-Rust `NativeLRUCache` (`#![forbid(unsafe_code)]`,
      `gil_used = false`) when `atomix_stm._native` is installed.
    - Pure-Python fallback uses striped `OrderedDict` shards with identical semantics.
    """

    def __init__(
        self,
        maxsize: int = 1024,
        *,
        ttl: Optional[float] = None,
        num_shards: int = 16,
        policy: str = "sieve",
        tti: bool = False,
    ) -> None:
        if maxsize <= 0:
            raise ValueError("maxsize must be positive")
        if num_shards <= 0 or (num_shards & (num_shards - 1)) != 0:
            raise ValueError("num_shards must be a positive power of two")
        if ttl is not None and ttl <= 0:
            raise ValueError("ttl must be positive when specified")
        policy_norm = policy.lower()
        if policy_norm not in ("sieve", "lru"):
            raise ValueError("policy must be 'sieve' or 'lru'")

        self._maxsize = maxsize
        self._default_ttl = ttl
        self._policy = policy_norm
        self._tti = tti

        if HAS_NATIVE and _NativeLRUCache is not None:
            self._native: Any = _NativeLRUCache(
                maxsize, ttl, num_shards, policy_norm, tti
            )
            self._shards: tuple[_LRUShard[K, V], ...] = ()
            self._shard_mask = 0
            self._hits: Optional[AtomicCounter] = None
            self._misses: Optional[AtomicCounter] = None
            self._evictions: Optional[AtomicCounter] = None
            self._expirations: Optional[AtomicCounter] = None
            # Bind hot paths directly to PyO3 C methods (zero intermediate Python frame)
            self.get = self._native.get  # type: ignore[method-assign]
            self.put = self._native.put  # type: ignore[method-assign]
            self.get_or_compute = self._native.get_or_compute  # type: ignore[method-assign]
            self.delete = self._native.delete  # type: ignore[method-assign]
            self.clear = self._native.clear  # type: ignore[method-assign]
            self.purge_expired = self._native.purge_expired  # type: ignore[method-assign]
            self.get_many = self._native.get_many  # type: ignore[method-assign]
            self.put_many = self._native.put_many  # type: ignore[method-assign]
            self.delete_many = self._native.delete_many  # type: ignore[method-assign]
            return

        self._native = None
        eff_shards = 1
        while (eff_shards << 1) <= min(num_shards, maxsize):
            eff_shards <<= 1

        base_cap, rem = divmod(maxsize, eff_shards)
        self._shard_mask = eff_shards - 1
        self._shards = tuple(
            _LRUShard(base_cap + (1 if i < rem else 0)) for i in range(eff_shards)
        )
        self._hits = AtomicCounter(0)
        self._misses = AtomicCounter(0)
        self._evictions = AtomicCounter(0)
        self._expirations = AtomicCounter(0)

    def _shard_for(self, key: K) -> _LRUShard[K, V]:
        h = hash(key)
        idx = (h ^ (h >> 16) ^ (h >> 32)) & self._shard_mask
        return self._shards[idx]

    def get(self, key: K, default: Any = None) -> Any:
        if self._native is not None:
            return self._native.get(key, default)
        assert self._hits is not None and self._misses is not None
        assert self._expirations is not None
        shard = self._shard_for(key)
        now = time.monotonic() if (self._default_ttl is not None or self._tti) else 0.0
        with shard.lock:
            entry = shard.data.get(key)
            if entry is None:
                self._misses.inc(1)
                return default
            val, expires_at, ttl_dur = entry
            if expires_at is not None:
                if now == 0.0:
                    now = time.monotonic()
                if now >= expires_at:
                    del shard.data[key]
                    self._expirations.inc(1)
                    self._misses.inc(1)
                    return default
                if self._tti and ttl_dur is not None:
                    shard.data[key] = (val, now + ttl_dur, ttl_dur)
            shard.data.move_to_end(key)
            self._hits.inc(1)
            return val

    def put(self, key: K, value: V, *, ttl: Optional[float] = None) -> None:
        if self._native is not None:
            self._native.put(key, value, ttl)
            return
        if ttl is not None and ttl <= 0:
            raise ValueError("ttl must be positive when specified")
        assert self._expirations is not None and self._evictions is not None
        eff_ttl = ttl if ttl is not None else self._default_ttl
        now = time.monotonic()
        expires_at = (now + eff_ttl) if eff_ttl is not None else None
        shard = self._shard_for(key)
        evicted = False
        expired_count = 0
        with shard.lock:
            if key in shard.data:
                shard.data[key] = (value, expires_at, eff_ttl)
                shard.data.move_to_end(key)
            else:
                if len(shard.data) >= shard.capacity:
                    expired_keys = [
                        k
                        for k, (_, exp, _) in shard.data.items()
                        if exp is not None and now >= exp
                    ]
                    for k in expired_keys:
                        del shard.data[k]
                    expired_count = len(expired_keys)
                    if len(shard.data) >= shard.capacity:
                        shard.data.popitem(last=False)
                        evicted = True
                shard.data[key] = (value, expires_at, eff_ttl)
        if expired_count:
            self._expirations.inc(expired_count)
        if evicted:
            self._evictions.inc(1)

    def get_or_compute(
        self,
        key: K,
        factory: Callable[[], V],
        *,
        ttl: Optional[float] = None,
    ) -> V:
        """
        Lookup `key`; on miss coalesce concurrent callers (singleflight) so
        `factory()` runs once outside the shard lock, preventing cache stampedes.
        """
        if self._native is not None:
            return cast(V, self._native.get_or_compute(key, factory, ttl))
        if ttl is not None and ttl <= 0:
            raise ValueError("ttl must be positive when specified")
        assert self._hits is not None and self._misses is not None
        assert self._expirations is not None and self._evictions is not None
        eff_ttl = ttl if ttl is not None else self._default_ttl
        shard = self._shard_for(key)
        cur_ident = threading.get_ident()

        while True:
            now = time.monotonic()
            wait_entry: Optional[tuple[int, threading.Event]] = None
            lead_event: Optional[threading.Event] = None
            start_clear_epoch = 0
            expired_in_check = False

            with shard.lock:
                existing = shard.data.get(key)
                if existing is not None:
                    ex_val, ex_exp, ex_dur = existing
                    if ex_exp is None or now < ex_exp:
                        if self._tti and ex_dur is not None:
                            shard.data[key] = (ex_val, now + ex_dur, ex_dur)
                        shard.data.move_to_end(key)
                        self._hits.inc(1)
                        return ex_val
                    del shard.data[key]
                    expired_in_check = True

                wait_entry = shard.inflight.get(key)
                if wait_entry is None:
                    lead_event = threading.Event()
                    start_clear_epoch = shard.clear_epoch
                    shard.inflight[key] = (cur_ident, lead_event)

            if expired_in_check:
                self._expirations.inc(1)

            if wait_entry is not None:
                leader_ident, wait_event = wait_entry
                if leader_ident == cur_ident:
                    raise RuntimeError(
                        "Recursive re-entrant get_or_compute() cycle detected for the same key"
                    )
                wait_event.wait()
                continue

            assert lead_event is not None
            self._misses.inc(1)
            try:
                value = factory()
                now_done = time.monotonic()
                expires_at = (now_done + eff_ttl) if eff_ttl is not None else None
                evicted = False
                expired_count = 0
                with shard.lock:
                    if shard.clear_epoch == start_clear_epoch:
                        if key in shard.data:
                            shard.data[key] = (value, expires_at, eff_ttl)
                            shard.data.move_to_end(key)
                        else:
                            if len(shard.data) >= shard.capacity:
                                expired_keys = [
                                    k
                                    for k, (_, exp, _) in shard.data.items()
                                    if exp is not None and now_done >= exp
                                ]
                                for k in expired_keys:
                                    del shard.data[k]
                                expired_count = len(expired_keys)
                                if len(shard.data) >= shard.capacity:
                                    shard.data.popitem(last=False)
                                    evicted = True
                            shard.data[key] = (value, expires_at, eff_ttl)
                if expired_count:
                    self._expirations.inc(expired_count)
                if evicted:
                    self._evictions.inc(1)
                return value
            finally:
                with shard.lock:
                    cur_entry = shard.inflight.get(key)
                    if cur_entry is not None and cur_entry[1] is lead_event:
                        del shard.inflight[key]
                lead_event.set()

    def get_many(self, keys: Iterable[K], default: Any = None) -> list[Any]:
        """Batch lookup across keys."""
        if self._native is not None:
            return cast(list[Any], self._native.get_many(keys, default))
        return [self.get(k, default) for k in keys]

    def put_many(
        self,
        items: Union[dict[K, V], Iterable[tuple[K, V]]],
        *,
        ttl: Optional[float] = None,
    ) -> int:
        """Batch insert from a dict or iterable of `(key, value)` pairs."""
        if self._native is not None:
            return int(self._native.put_many(items, ttl))
        count = 0
        if isinstance(items, dict):
            for k, v in items.items():
                self.put(k, v, ttl=ttl)
                count += 1
        else:
            for k, v in items:
                self.put(k, v, ttl=ttl)
                count += 1
        return count

    def delete_many(self, keys: Iterable[K]) -> int:
        """Batch delete keys; returns number of keys removed."""
        if self._native is not None:
            return int(self._native.delete_many(keys))
        removed = 0
        for k in keys:
            if self.delete(k):
                removed += 1
        return removed

    def delete(self, key: K) -> bool:
        if self._native is not None:
            return bool(self._native.delete(key))
        shard = self._shard_for(key)
        with shard.lock:
            return shard.data.pop(key, None) is not None

    def clear(self) -> None:
        if self._native is not None:
            self._native.clear()
            return
        for shard in self._shards:
            with shard.lock:
                shard.clear_epoch += 1
                shard.data.clear()

    def purge_expired(self) -> int:
        """Actively remove expired entries across all shards; returns count removed."""
        if self._native is not None:
            return int(self._native.purge_expired())
        assert self._expirations is not None
        now = time.monotonic()
        removed = 0
        for shard in self._shards:
            with shard.lock:
                expired_keys = [
                    k
                    for k, (_, exp, _) in shard.data.items()
                    if exp is not None and now >= exp
                ]
                for k in expired_keys:
                    del shard.data[k]
                removed += len(expired_keys)
        if removed:
            self._expirations.inc(removed)
        return removed

    def __getitem__(self, key: K) -> V:
        val = self.get(key, _MISSING)
        if val is _MISSING:
            raise KeyError(key)
        return cast(V, val)

    def __setitem__(self, key: K, value: V) -> None:
        self.put(key, value)

    def __delitem__(self, key: K) -> None:
        if not self.delete(key):
            raise KeyError(key)

    def __contains__(self, key: object) -> bool:
        """Pure read-only membership check (does not alter eviction state or hit/miss stats)."""
        if self._native is not None:
            return bool(self._native.contains(key))
        shard = self._shard_for(cast(K, key))
        now = time.monotonic()
        with shard.lock:
            entry = shard.data.get(cast(K, key))
            if entry is None:
                return False
            _, expires_at, _ = entry
            return not (expires_at is not None and now >= expires_at)

    def __len__(self) -> int:
        if self._native is not None:
            return len(self._native)
        now = time.monotonic()
        total = 0
        for shard in self._shards:
            with shard.lock:
                for _, exp, _ in shard.data.values():
                    if exp is None or now < exp:
                        total += 1
        return total

    def stats(self) -> dict[str, Any]:
        if self._native is not None:
            return cast(dict[str, Any], self._native.stats())
        assert self._hits is not None and self._misses is not None
        assert self._evictions is not None and self._expirations is not None
        hits = self._hits.get()
        misses = self._misses.get()
        total = hits + misses
        return {
            "maxsize": self._maxsize,
            "size": len(self),
            "shards": len(self._shards),
            "policy": self._policy,
            "tti": self._tti,
            "hits": hits,
            "misses": misses,
            "hit_rate": (hits / total) if total > 0 else 0.0,
            "evictions": self._evictions.get(),
            "expirations": self._expirations.get(),
            "backend": "python",
        }


def _make_cache_key(args: tuple[Any, ...], kwargs: dict[str, Any], typed: bool) -> Any:
    if not kwargs and not typed:
        if len(args) == 1 and type(args[0]) in (int, str):
            return args[0]
        return args
    key_parts: list[Any] = list(args)
    if kwargs:
        key_parts.append(_MISSING)
        for item in sorted(kwargs.items()):
            key_parts.append(item)
    if typed:
        key_parts.extend(type(v) for v in args)
        if kwargs:
            key_parts.extend(type(v) for _, v in sorted(kwargs.items()))
    return tuple(key_parts)


def lru_cache(
    fn: Optional[Callable[..., Any]] = None,
    *,
    maxsize: int = 1024,
    ttl: Optional[float] = None,
    num_shards: int = 16,
    policy: str = "sieve",
    tti: bool = False,
    typed: bool = False,
) -> Any:
    """
    Drop-in free-threading replacement for `@functools.lru_cache` backed by
    `ThreadSafeLRUCache` (safe-Rust `NativeLRUCache` when `_native` is installed).

    Provides `.cache_info()` (`CacheInfo(hits, misses, maxsize, currsize)`),
    `.cache_clear()`, `.cache_stats()`, and `.cache`, with per-key singleflight
    coalescing and optional TTL/TTI.

    Usage:
        @lru_cache
        def fib(n: int) -> int: ...

        @lru_cache(maxsize=4096, ttl=60.0, policy="sieve")
        def fetch_profile(user_id: str) -> dict: ...
    """

    def decorator(func: Callable[..., Any]) -> Any:
        cache: ThreadSafeLRUCache[Any, Any] = ThreadSafeLRUCache(
            maxsize=maxsize,
            ttl=ttl,
            num_shards=num_shards,
            policy=policy,
            tti=tti,
        )
        _get_or_compute = (
            cache._native.get_or_compute
            if cache._native is not None
            else cache.get_or_compute
        )

        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            key = _make_cache_key(args, kwargs, typed)
            return _get_or_compute(key, lambda: func(*args, **kwargs))

        def cache_info() -> Any:
            st = cache.stats()
            return CacheInfo(
                hits=st["hits"],
                misses=st["misses"],
                maxsize=st["maxsize"],
                currsize=st["size"],
            )

        def cache_clear() -> None:
            cache.clear()

        wrapper.cache_info = cache_info  # type: ignore[attr-defined]
        wrapper.cache_clear = cache_clear  # type: ignore[attr-defined]
        wrapper.cache_stats = cache.stats  # type: ignore[attr-defined]
        wrapper.cache = cache  # type: ignore[attr-defined]
        return wrapper

    if fn is not None and callable(fn):
        return decorator(fn)
    return decorator
