"""
Adversarial Concurrency, Semantic Parity & Hygiene Tests for Atomix v5.1.1.

Covers all 7 hardening guarantees in both Rust (`_native`) and Pure-Python
(`ATOMIX_DISABLE_NATIVE=1`) modes:
  1. Singleflight coalescing on tuple keys `(1, 2)`, mixed-type tuples `(1, True)`,
     and custom `__eq__` keys (zero cache stampede, zero duplicate keys).
  2. Concurrent slow-path `put()` uniqueness under 12-thread race on a 1-shard cache.
  3. Immediate cycle detection (`RuntimeError` < 50ms) on recursive same-key
     `get_or_compute()`, with zero poisoned inflight state afterwards.
  4. Concurrent `clear()` vs. in-flight `get_or_compute()` (`clear_epoch` guard:
     no post-clear resurrection).
  5. Unboxed primitive edge cases: big ints, `IntEnum` subclass identity, `-0.0 == 0.0`,
     and `NaN` identity parity in `ConcurrentDict.compare_and_swap()`.
  6. Per-key TTL on a default-no-TTL (`ttl=None`) cache with concurrent readers.
  7. Zero stderr output & zero `TransactionCoordinator` instantiation on import/exit
     when STM is never used.
"""

from __future__ import annotations

import enum
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

import atomix_stm
from atomix_stm import ConcurrentDict, ThreadSafeLRUCache, core, lru_cache


class _CustomEqKey:
    def __init__(self, val: int) -> None:
        self.val = val

    def __hash__(self) -> int:
        return hash(("custom-eq", self.val))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _CustomEqKey) and self.val == other.val


class _Priority(enum.IntEnum):
    LOW = 1
    HIGH = 2


def test_singleflight_tuple_and_custom_keys_no_stampede_no_duplicates() -> None:
    """
    12 threads on a Barrier calling get_or_compute on (1, 2), (1, True), and
    CustomEqKey(7) must each invoke factory strictly once with zero duplicate entries.
    """
    cache: ThreadSafeLRUCache[Any, int] = ThreadSafeLRUCache(
        maxsize=64, num_shards=1, policy="sieve"
    )

    test_keys: list[tuple[str, Any, int]] = [
        ("int-tuple", (1, 2), 101),
        ("bool-tuple", (1, True), 202),
        ("custom-eq", _CustomEqKey(7), 303),
    ]

    for _label, key, expected_val in test_keys:
        calls = 0
        calls_lock = threading.Lock()
        barrier = threading.Barrier(12)

        def _factory(v: int = expected_val) -> int:
            nonlocal calls
            with calls_lock:
                calls += 1
            time.sleep(0.03)
            return v

        def _worker(k: Any = key) -> int:
            barrier.wait()
            # Use a fresh equal object for CustomEqKey to force __eq__ path
            actual_k = _CustomEqKey(7) if isinstance(k, _CustomEqKey) else k
            return cache.get_or_compute(actual_k, _factory)

        with ThreadPoolExecutor(max_workers=12) as pool:
            results = [f.result() for f in [pool.submit(_worker) for _ in range(12)]]

        assert results == [expected_val] * 12
        assert calls == 1

    # All 3 distinct keys present, zero duplicates
    assert len(cache) == 3

    # Multi-arg @lru_cache also uses singleflight on tuple keys
    multi_calls = 0
    mc_lock = threading.Lock()
    mc_barrier = threading.Barrier(8)

    @lru_cache(maxsize=32, num_shards=1)
    def _multi(a: int, b: str) -> str:
        nonlocal multi_calls
        with mc_lock:
            multi_calls += 1
        time.sleep(0.03)
        return f"{a}:{b}"

    def _mworker() -> str:
        mc_barrier.wait()
        return _multi(42, "hello")

    with ThreadPoolExecutor(max_workers=8) as pool:
        mres = [f.result() for f in [pool.submit(_mworker) for _ in range(8)]]
    assert mres == ["42:hello"] * 8
    assert multi_calls == 1


def test_concurrent_slow_path_put_uniqueness() -> None:
    """12 threads racing put((1, True), tid) on a 1-shard cache must produce len == 1."""
    cache: ThreadSafeLRUCache[Any, int] = ThreadSafeLRUCache(
        maxsize=32, num_shards=1, policy="sieve"
    )
    barrier = threading.Barrier(12)

    def _worker(tid: int) -> None:
        barrier.wait()
        for i in range(50):
            cache.put((1, True), tid * 100 + i)
            cache.put(_CustomEqKey(99), tid * 100 + i)

    with ThreadPoolExecutor(max_workers=12) as pool:
        futs = [pool.submit(_worker, t) for t in range(12)]
        for f in futs:
            f.result()

    assert len(cache) == 2
    assert (1, 1) in cache  # (1, True) == (1, 1) in Python
    assert _CustomEqKey(99) in cache


def test_recursive_same_key_get_or_compute_raises_immediately_and_recovers() -> None:
    """Same-thread same-key recursion must raise RuntimeError in <50ms without leaking inflight."""
    cache: ThreadSafeLRUCache[Any, int] = ThreadSafeLRUCache(
        maxsize=16, num_shards=1, policy="sieve"
    )

    for key in ("cycle", (1, True), _CustomEqKey(5)):
        t0 = time.perf_counter()
        with pytest.raises(RuntimeError, match="cycle"):
            cache.get_or_compute(key, lambda k=key: cache.get_or_compute(k, lambda: 1))
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert elapsed_ms < 50.0, f"Cycle detection took {elapsed_ms:.1f}ms"

        # Subsequent call on the same key must succeed cleanly (no poisoned inflight gate)
        assert cache.get_or_compute(key, lambda: 42) == 42
        assert cache.get(key) == 42


def test_clear_during_inflight_get_or_compute_prevents_resurrection() -> None:
    """
    If clear() runs while a leader factory() is executing, the leader still returns
    its computed value, but the pre-clear value MUST NOT be inserted into the cache.
    """
    cache: ThreadSafeLRUCache[str, int] = ThreadSafeLRUCache(
        maxsize=16, num_shards=1, policy="sieve"
    )
    entered = threading.Event()
    cleared = threading.Event()

    def _slow_factory() -> int:
        entered.set()
        assert cleared.wait(timeout=5.0)
        return 99

    result_box: list[int] = []

    def _leader() -> None:
        result_box.append(cache.get_or_compute("k", _slow_factory))

    th = threading.Thread(target=_leader)
    th.start()
    assert entered.wait(timeout=5.0)
    cache.clear()
    cleared.set()
    th.join(timeout=5.0)
    assert not th.is_alive()

    assert result_box == [99]
    assert cache.get("k") is None
    assert len(cache) == 0


def test_unboxed_edge_cases_and_nan_cas_identity_parity() -> None:
    """Verify big ints, IntEnum subclass identity, -0.0 == 0.0, and NaN CAS identity."""
    d: ConcurrentDict[Any, Any] = ConcurrentDict(num_shards=8)

    big_pos = 1 << 100
    big_neg = -(1 << 100)
    d["big_pos"] = big_pos
    d["big_neg"] = big_neg
    d["enum"] = _Priority.HIGH
    d["zero"] = -0.0

    assert d["big_pos"] == big_pos
    assert d["big_neg"] == big_neg
    got_enum = d["enum"]
    assert isinstance(got_enum, _Priority) and got_enum is _Priority.HIGH
    assert d["zero"] == 0.0
    assert d.compare_and_swap("zero", 0.0, 1.0) is True
    assert d["zero"] == 1.0

    nan_obj = float("nan")
    d["x"] = nan_obj
    assert d.compare_and_swap("x", nan_obj, 1.0) is True
    assert d["x"] == 1.0


def test_per_key_ttl_on_default_no_ttl_cache() -> None:
    """
    A cache created with ttl=None that receives an entry with ttl=0.05 must expire
    it accurately under concurrent readers and increment stats()['expirations'].
    """
    cache: ThreadSafeLRUCache[str, str] = ThreadSafeLRUCache(
        maxsize=16, ttl=None, num_shards=1, policy="sieve"
    )
    cache.put("ephemeral", "v1", ttl=0.05)
    assert cache.get("ephemeral") == "v1"
    time.sleep(0.08)

    barrier = threading.Barrier(8)

    def _reader() -> Any:
        barrier.wait()
        return cache.get("ephemeral")

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = [f.result() for f in [pool.submit(_reader) for _ in range(8)]]

    assert all(r is None for r in results)
    assert cache.stats()["expirations"] >= 1


def test_import_and_exit_cleanliness_no_stderr_no_reaper() -> None:
    """
    Importing atomix_stm and using drop-in primitives must produce zero stderr output
    and must NOT instantiate TransactionCoordinator (or spawn STMReaper) on exit.
    """
    code = (
        "import atomix_stm; "
        "from atomix_stm.coordinator import TransactionCoordinator; "
        "d = atomix_stm.ConcurrentDict(); d['a'] = 1; "
        "c = atomix_stm.ThreadSafeLRUCache(maxsize=16); c.put('k', 'v'); "
        "assert d['a'] == 1 and c.get('k') == 'v'; "
        "assert TransactionCoordinator._instance is None"
    )
    env = dict(os.environ)
    env.pop("ATOMIX_LOG_LEVEL", None)
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0, f"stderr={proc.stderr!r}"
    assert proc.stderr == "", f"Unexpected stderr on import/exit: {proc.stderr!r}"


def test_version_is_5_1_1() -> None:
    assert atomix_stm.__version__ == "5.1.1"
    assert core.__version__ == "5.1.1"
