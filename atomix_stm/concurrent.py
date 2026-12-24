"""
Drop-In No-GIL Concurrency Primitives for Python 3.13+ / 3.14+.

Automatically accelerated by the optional Rust native backend (`atomix_stm._native`)
when installed, with a fully thread-safe sharded pure-Python fallback.
"""

from collections import OrderedDict
from collections.abc import Iterator, MutableMapping
import threading
import time
from typing import (
    Any,
    Callable,
    Dict,
    Generic,
    List,
    Optional,
    Tuple,
    TypeVar,
    Union,
    cast,
)

from ._backend import (
    HAS_NATIVE,
    NativeAtomicBool as _NativeAtomicBool,
    NativeAtomicInt as _NativeAtomicInt,
    NativeConcurrentDict as _NativeConcurrentDict,
)

K = TypeVar("K")
V = TypeVar("V")
T = TypeVar("T")


class _RemoveSentinel:
    """Sentinel returned from ConcurrentDict.compute() to delete a key."""

    def __repr__(self) -> str:
        return "<REMOVE>"


class _MissingSentinel:
    def __repr__(self) -> str:
        return "<MISSING>"


REMOVE = _RemoveSentinel()
_MISSING = _MissingSentinel()


class AtomicInt:
    """
    Thread-safe 64-bit signed atomic integer.

    Uses hardware `AtomicI64` (`Ordering::AcqRel` / `Acquire` / `Release`) when
    the Rust backend is loaded, and a per-instance `threading.Lock` fallback
    in pure Python.
    """

    __slots__ = ("_native", "_lock", "_value")

    def __init__(self, initial: int = 0) -> None:
        self._native: Any = (
            _NativeAtomicInt(int(initial))
            if (HAS_NATIVE and _NativeAtomicInt is not None)
            else None
        )
        self._lock = threading.Lock()
        self._value = int(initial)

    def get(self) -> int:
        if self._native is not None:
            return int(self._native.get())
        with self._lock:
            return self._value

    def set(self, value: int) -> None:
        if self._native is not None:
            self._native.set(int(value))
            return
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
        with self._lock:
            old = self._value
            self._value = int(value)
            return old

    def inc(self, delta: int = 1) -> int:
        if self._native is not None:
            return int(self._native.inc(int(delta)))
        with self._lock:
            self._value += int(delta)
            return self._value

    def dec(self, delta: int = 1) -> int:
        if self._native is not None:
            return int(self._native.dec(int(delta)))
        with self._lock:
            self._value -= int(delta)
            return self._value

    def add_and_get(self, delta: int) -> int:
        if self._native is not None:
            return int(self._native.add_and_get(int(delta)))
        with self._lock:
            self._value += int(delta)
            return self._value

    def get_and_add(self, delta: int) -> int:
        if self._native is not None:
            return int(self._native.get_and_add(int(delta)))
        with self._lock:
            old = self._value
            self._value += int(delta)
            return old

    def compare_and_swap(self, expected: int, new_value: int) -> bool:
        if self._native is not None:
            return bool(self._native.compare_and_swap(int(expected), int(new_value)))
        with self._lock:
            if self._value == expected:
                self._value = int(new_value)
                return True
            return False

    def fetch_max(self, value: int) -> int:
        if self._native is not None:
            return int(self._native.fetch_max(int(value)))
        with self._lock:
            old = self._value
            if value > old:
                self._value = int(value)
            return old

    def fetch_min(self, value: int) -> int:
        if self._native is not None:
            return int(self._native.fetch_min(int(value)))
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

    __slots__ = ()

    def reset(self, value: int = 0) -> int:
        return self.get_and_set(value)


class AtomicBool:
    """Thread-safe atomic boolean backed by hardware AtomicBool or lock fallback."""

    __slots__ = ("_native", "_lock", "_value")

    def __init__(self, initial: bool = False) -> None:
        self._native: Any = (
            _NativeAtomicBool(bool(initial))
            if (HAS_NATIVE and _NativeAtomicBool is not None)
            else None
        )
        self._lock = threading.Lock()
        self._value = bool(initial)

    def get(self) -> bool:
        if self._native is not None:
            return bool(self._native.get())
        with self._lock:
            return self._value

    def set(self, value: bool) -> None:
        if self._native is not None:
            self._native.set(bool(value))
            return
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
        with self._lock:
            old = self._value
            self._value = bool(value)
            return old

    def compare_and_swap(self, expected: bool, new_value: bool) -> bool:
        if self._native is not None:
            return bool(self._native.compare_and_swap(bool(expected), bool(new_value)))
        with self._lock:
            if self._value is bool(expected):
                self._value = bool(new_value)
                return True
            return False

    def toggle(self) -> bool:
        """Atomically invert the boolean and return the NEW value."""
        if self._native is not None:
            return bool(self._native.toggle())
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
      deadlock-free out-of-lock `__eq__` / callbacks) when `_native` is installed.
    - Pure-Python fallback uses `num_shards` independent striped locks and dicts.
    - Iteration (`__iter__`, `keys`, `values`, `items`) operates over a point-in-time
      snapshot and never raises `RuntimeError: dictionary changed size during iteration`.
    """

    __slots__ = ("_native", "_shards", "_shard_mask", "_num_shards", "_size")

    def __init__(
        self,
        initial: Optional[Union[Dict[K, V], Any]] = None,
        *,
        num_shards: int = 64,
    ) -> None:
        if num_shards <= 0 or (num_shards & (num_shards - 1)) != 0:
            raise ValueError("num_shards must be a positive power of two")
        self._num_shards = num_shards
        self._shard_mask = num_shards - 1
        self._size = AtomicCounter(0)

        if HAS_NATIVE and _NativeConcurrentDict is not None:
            self._native: Any = _NativeConcurrentDict(num_shards)
            self._shards: Tuple[Tuple[threading.Lock, Dict[K, V]], ...] = ()
        else:
            self._native = None
            self._shards = tuple((threading.Lock(), {}) for _ in range(num_shards))

        if initial is not None:
            if isinstance(initial, dict):
                for k, v in initial.items():
                    self[k] = v
            else:
                for k, v in initial:
                    self[k] = v

    def _shard_for(self, key: K) -> Tuple[threading.Lock, Dict[K, V]]:
        h = hash(key)
        idx = (h ^ (h >> 16) ^ (h >> 32)) & self._shard_mask
        return self._shards[idx]

    def __len__(self) -> int:
        if self._native is not None:
            return len(self._native)
        return self._size.get()

    def __contains__(self, key: object) -> bool:
        if self._native is not None:
            return bool(self._native.contains(key))
        lock, bucket = self._shard_for(cast(K, key))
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
        lock, bucket = self._shard_for(key)
        with lock:
            is_new = key not in bucket
            bucket[key] = value
        if is_new:
            self._size.inc(1)

    def __delitem__(self, key: K) -> None:
        if self._native is not None:
            self._native.pop(key, None, False)
            return
        lock, bucket = self._shard_for(key)
        with lock:
            del bucket[key]
        self._size.dec(1)

    def get(self, key: K, default: Any = None) -> Any:
        if self._native is not None:
            return self._native.get(key, default)
        lock, bucket = self._shard_for(key)
        with lock:
            return bucket.get(key, default)

    def pop(self, key: K, default: Any = _MISSING) -> Any:
        if self._native is not None:
            if default is _MISSING:
                return self._native.pop(key, None, False)
            return self._native.pop(key, default, True)
        lock, bucket = self._shard_for(key)
        with lock:
            if key in bucket:
                val = bucket.pop(key)
                removed = True
            else:
                if default is _MISSING:
                    raise KeyError(key)
                return default
        if removed:
            self._size.dec(1)
        return val

    def put_if_absent(self, key: K, value: V) -> bool:
        """Atomically insert `(key, value)` only if `key` is absent. Returns True if inserted."""
        if self._native is not None:
            return bool(self._native.put_if_absent(key, value))
        lock, bucket = self._shard_for(key)
        with lock:
            if key in bucket:
                return False
            bucket[key] = value
        self._size.inc(1)
        return True

    def get_or_insert(self, key: K, default: Union[V, Callable[[], V]]) -> V:
        """
        Return the existing value for `key`, or insert and return `default`
        (if callable, `default()` is invoked to construct the value).
        """
        existing = self.get(key, _MISSING)
        if existing is not _MISSING:
            return cast(V, existing)
        candidate = default() if callable(default) else default
        if self.put_if_absent(key, cast(V, candidate)):
            return cast(V, candidate)
        # Lost the race: return the winning value
        return self[key]

    def compare_and_swap(self, key: K, expected: V, new_value: V) -> bool:
        """Atomically replace `key`'s value with `new_value` iff current value == `expected`."""
        if self._native is not None:
            return bool(self._native.compare_and_swap(key, expected, new_value))
        lock, bucket = self._shard_for(key)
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
        lock, bucket = self._shard_for(key)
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
            self._size.inc(1)
        elif size_delta < 0:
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
        """
        if self._native is not None:

            def _adapter(cur: Optional[V]) -> V:
                if cur is None and key not in self:
                    if default is _MISSING:
                        raise KeyError(key)
                    return fn(cast(V, default))
                return fn(cast(V, cur))

            return cast(V, self._native.compute(key, _adapter, REMOVE))

        lock, bucket = self._shard_for(key)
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
            self._size.inc(1)
        return new_val

    def clear(self) -> None:
        if self._native is not None:
            self._native.clear()
            return
        removed = 0
        for lock, bucket in self._shards:
            with lock:
                removed += len(bucket)
                bucket.clear()
        if removed:
            self._size.dec(removed)

    def snapshot(self) -> Dict[K, V]:
        """Return a shallow dict copy across all shards (safe during concurrent mutations)."""
        if self._native is not None:
            return cast(Dict[K, V], self._native.snapshot())
        result: Dict[K, V] = {}
        for lock, bucket in self._shards:
            with lock:
                if bucket:
                    result.update(bucket)
        return result

    def __iter__(self) -> Iterator[K]:
        if self._native is not None:
            return iter(cast(List[K], self._native.keys_list()))
        keys: List[K] = []
        for lock, bucket in self._shards:
            with lock:
                keys.extend(bucket.keys())
        return iter(keys)

    def keys(self) -> Any:
        if self._native is not None:
            return cast(List[K], self._native.keys_list())
        return list(self.__iter__())

    def values(self) -> Any:
        if self._native is not None:
            return cast(List[V], self._native.values_list())
        vals: List[V] = []
        for lock, bucket in self._shards:
            with lock:
                vals.extend(bucket.values())
        return vals

    def items(self) -> Any:
        if self._native is not None:
            return cast(List[Tuple[K, V]], self._native.items_list())
        pairs: List[Tuple[K, V]] = []
        for lock, bucket in self._shards:
            with lock:
                pairs.extend(bucket.items())
        return pairs

    def __repr__(self) -> str:
        return f"ConcurrentDict({self.snapshot()!r})"


class _LRUShard(Generic[K, V]):
    __slots__ = ("lock", "capacity", "data")

    def __init__(self, capacity: int) -> None:
        self.lock = threading.Lock()
        self.capacity = capacity
        # key -> (value, expire_monotonic_or_none)
        self.data: OrderedDict[K, Tuple[V, Optional[float]]] = OrderedDict()


class ThreadSafeLRUCache(Generic[K, V]):
    """
    Sharded Thread-Safe LRU Cache with optional TTL and lock-free hit/miss telemetry.

    Eliminates the single global lock bottleneck of `functools.lru_cache` under
    Python 3.13t / 3.14t Free-Threading by partitioning entries across power-of-2
    LRU shards while maintaining exact total capacity.
    """

    __slots__ = (
        "_maxsize",
        "_default_ttl",
        "_shards",
        "_shard_mask",
        "_hits",
        "_misses",
        "_evictions",
        "_expirations",
    )

    def __init__(
        self,
        maxsize: int = 1024,
        *,
        ttl: Optional[float] = None,
        num_shards: int = 16,
    ) -> None:
        if maxsize <= 0:
            raise ValueError("maxsize must be positive")
        if num_shards <= 0 or (num_shards & (num_shards - 1)) != 0:
            raise ValueError("num_shards must be a positive power of two")
        if ttl is not None and ttl <= 0:
            raise ValueError("ttl must be positive when specified")

        # Clamp effective shard count to largest power-of-two <= min(num_shards, maxsize)
        eff_shards = 1
        while (eff_shards << 1) <= min(num_shards, maxsize):
            eff_shards <<= 1

        base_cap, rem = divmod(maxsize, eff_shards)
        self._maxsize = maxsize
        self._default_ttl = ttl
        self._shard_mask = eff_shards - 1
        self._shards: Tuple[_LRUShard[K, V], ...] = tuple(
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
        shard = self._shard_for(key)
        now = time.monotonic() if self._default_ttl is not None else 0.0
        with shard.lock:
            entry = shard.data.get(key)
            if entry is None:
                self._misses.inc(1)
                return default
            val, expires_at = entry
            if expires_at is not None:
                if now == 0.0:
                    now = time.monotonic()
                if now >= expires_at:
                    del shard.data[key]
                    self._expirations.inc(1)
                    self._misses.inc(1)
                    return default
            shard.data.move_to_end(key)
            self._hits.inc(1)
            return val

    def put(self, key: K, value: V, *, ttl: Optional[float] = None) -> None:
        eff_ttl = ttl if ttl is not None else self._default_ttl
        expires_at = (time.monotonic() + eff_ttl) if eff_ttl is not None else None
        shard = self._shard_for(key)
        evicted = False
        with shard.lock:
            if key in shard.data:
                shard.data[key] = (value, expires_at)
                shard.data.move_to_end(key)
            else:
                if len(shard.data) >= shard.capacity:
                    shard.data.popitem(last=False)
                    evicted = True
                shard.data[key] = (value, expires_at)
        if evicted:
            self._evictions.inc(1)

    def get_or_compute(
        self,
        key: K,
        factory: Callable[[], V],
        *,
        ttl: Optional[float] = None,
    ) -> V:
        """Lookup `key`; on miss compute via `factory()` outside shard lock and cache it."""
        found = self.get(key, _MISSING)
        if found is not _MISSING:
            return cast(V, found)
        value = factory()
        self.put(key, value, ttl=ttl)
        return value

    def delete(self, key: K) -> bool:
        shard = self._shard_for(key)
        with shard.lock:
            return shard.data.pop(key, None) is not None

    def clear(self) -> None:
        for shard in self._shards:
            with shard.lock:
                shard.data.clear()

    def purge_expired(self) -> int:
        """Actively remove expired entries across all shards; returns count removed."""
        now = time.monotonic()
        removed = 0
        for shard in self._shards:
            with shard.lock:
                expired_keys = [
                    k
                    for k, (_, exp) in shard.data.items()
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
        return self.get(cast(K, key), _MISSING) is not _MISSING

    def __len__(self) -> int:
        total = 0
        for shard in self._shards:
            with shard.lock:
                total += len(shard.data)
        return total

    def stats(self) -> Dict[str, Any]:
        hits = self._hits.get()
        misses = self._misses.get()
        total = hits + misses
        return {
            "maxsize": self._maxsize,
            "size": len(self),
            "shards": len(self._shards),
            "hits": hits,
            "misses": misses,
            "hit_rate": (hits / total) if total > 0 else 0.0,
            "evictions": self._evictions.get(),
            "expirations": self._expirations.get(),
        }
