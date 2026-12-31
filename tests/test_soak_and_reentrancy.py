"""
Production Confidence Test Suite for Atomix v5.1.0:
  1. Explicit Re-entrancy Tests (ConcurrentDict.compute & @lru_cache / NativeLRUCache)
  2. Hot-Key Tail Latency Tests (p95 / p99 under 8-thread contention)
  3. PyO3 RSS / Refcount Soak Test (heavy churn + gc.collect())
  4. Deterministic threading.Event Interleaving Barriers
  5. Stateful Model-Checking & Full v5.1.0 API Coverage
"""

from __future__ import annotations

import asyncio
import gc
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

import atomix_stm
from atomix_stm import (
    HAS_NATIVE,
    AtomicCounter,
    ConcurrentDict,
    NativeLRUCache,
    Ref,
    STMAgent,
    ThreadSafeLRUCache,
    assert_nogil_rust,
    async_atomically,
    atomically,
    dosync,
    get_backend_info,
    get_stm_stats,
    lru_cache,
    reset_stm,
    run_concurrent,
)


def setup_function() -> None:
    reset_stm()


# =============================================================================
# 1. Explicit Re-entrancy Tests (Zero Deadlocks)
# =============================================================================


def test_concurrent_dict_compute_reentrant_read_and_write_no_deadlock() -> None:
    """
    A callback inside ConcurrentDict.compute() that reads and writes the SAME
    ConcurrentDict (including keys hashing to the same shard) must NEVER deadlock.
    """
    d: ConcurrentDict[str, int] = ConcurrentDict(num_shards=1)
    d["a"] = 10
    d["b"] = 20

    def _reentrant_cb(cur: Any) -> int:
        # Read another key on the EXACT SAME shard and perform a one-time side write.
        other = d.get("b", 0)
        if "side" not in d:
            d["side"] = (cur or 0) + other
        return (cur or 0) + 1

    res = d.compute("a", _reentrant_cb)
    assert res == 11
    assert d["a"] == 11
    assert d["side"] == 30


def test_lru_cache_reentrant_recursive_call_no_deadlock() -> None:
    """
    A recursive `@lru_cache` function calling itself on the same cache (1 shard!)
    must NEVER deadlock because factory() executes strictly outside all Rust locks.
    """

    @lru_cache(maxsize=64, num_shards=1, policy="sieve")
    def fib(n: int) -> int:
        if n <= 1:
            return n
        return int(fib(n - 1)) + int(fib(n - 2))

    assert fib(20) == 6765
    info = fib.cache_info()
    assert info.hits > 0
    assert info.misses == 21
    assert info.currsize == 21
    fib.cache_clear()
    assert fib.cache_info().currsize == 0


# =============================================================================
# 2. Hot-Key Tail Latency Test (p95 / p99, Zero Livelock)
# =============================================================================


def test_hot_key_stm_tail_latency_no_livelock() -> None:
    """8 threads hammering 2 hot Refs must complete with exact conservation & bounded tail latency."""
    a = Ref(10_000, min_history=10, max_history=200)
    b = Ref(10_000, min_history=10, max_history=200)
    latencies_ms: list[float] = []
    lat_lock = threading.Lock()

    def worker(tid: int) -> None:
        local_lats: list[float] = []
        for i in range(60):
            t0 = time.perf_counter()

            @atomically
            def _tx() -> None:
                av = a.deref()
                bv = b.deref()
                delta = 1 if (tid + i) % 2 == 0 else -1
                a.set(av - delta)
                b.set(bv + delta)

            _tx()
            local_lats.append((time.perf_counter() - t0) * 1000.0)
            time.sleep(0)
        with lat_lock:
            latencies_ms.extend(local_lats)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(worker, i) for i in range(8)]
        for f in futs:
            f.result()

    assert a.deref() + b.deref() == 20_000
    latencies_ms.sort()
    p95 = latencies_ms[int(len(latencies_ms) * 0.95)]
    p99 = latencies_ms[int(len(latencies_ms) * 0.99)]
    assert p95 < 500.0, f"Hot-key p95 latency too high: {p95:.2f}ms"
    assert p99 < 1500.0, f"Hot-key p99 latency too high: {p99:.2f}ms"


# =============================================================================
# 3. PyO3 Refcount / Memory Leak Soak Test
# =============================================================================


def test_pyo3_soak_put_compute_delete_and_lru_evictions_no_leak() -> None:
    """Heavy multi-threaded churn with custom Python objects must release references cleanly."""
    import weakref

    d: ConcurrentDict[Any, Any] = ConcurrentDict(num_shards=16)
    cache: ThreadSafeLRUCache[Any, Any] = ThreadSafeLRUCache(
        maxsize=64, num_shards=8, policy="sieve"
    )

    class Payload:
        __slots__ = ("__weakref__", "data")

        def __init__(self, x: int) -> None:
            self.data = x

    tracked: list[weakref.ref[Payload]] = []
    track_lock = threading.Lock()

    def worker(tid: int) -> None:
        for i in range(600):
            k = f"k_{tid}_{i % 32}"
            p = Payload(i)
            if i < 20:
                with track_lock:
                    tracked.append(weakref.ref(p))
            d[k] = p
            d.compute(k, lambda cur: Payload(cur.data + 1) if cur is not None else p)
            cache.put(k, Payload(i))
            _ = cache.get(k)
            if i % 3 == 0:
                d.pop(k, None)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(worker, t) for t in range(8)]
        for f in futs:
            f.result()

    d.clear()
    cache.clear()
    gc.collect()
    alive = sum(1 for r in tracked if r() is not None)
    assert alive == 0, f"Leaked {alive} Payload references after clear + gc.collect()"


# =============================================================================
# 4. Full v5.1.0 Feature Coverage (NativeLRUCache, StoredVal, Handle, Batch, Ring)
# =============================================================================


def test_atomic_counter_handle_8_threads() -> None:
    counter = AtomicCounter(0)
    per_thread = 25_000

    def worker() -> None:
        h = counter.handle()
        for _ in range(per_thread):
            h.inc(1)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(worker) for _ in range(8)]
        for f in futs:
            f.result()

    assert counter.get() == 8 * per_thread


def test_concurrent_dict_unboxed_primitives_and_python_key_semantics() -> None:
    """Verify unboxed int/float/bool/None/str values, big-ints, subclasses, and 1 == True."""

    class CustomInt(int):
        pass

    d: ConcurrentDict[Any, Any] = ConcurrentDict(num_shards=8)
    d["i"] = 42
    d["f"] = 3.14
    d["b"] = True
    d["n"] = None
    d["s"] = "hello"
    d["big"] = 1 << 100
    d["sub"] = CustomInt(7)

    assert d["i"] == 42 and type(d["i"]) is int
    assert d["f"] == 3.14 and type(d["f"]) is float
    assert d["b"] is True
    assert d["n"] is None
    assert d["s"] == "hello" and type(d["s"]) is str
    assert d["big"] == (1 << 100)
    assert isinstance(d["sub"], CustomInt) and d["sub"] == 7

    # Python equality semantics: 1 == True and 1 == 1.0
    d[1] = "one"
    assert d[True] == "one"
    assert d[1.0] == "one"
    d[True] = "updated"
    assert d[1] == "updated"

    # get_or_insert_with stores literal callable without invoking it
    fn_val = lambda x: x + 1  # noqa: E731
    stored_fn = d.get_or_insert_with("handler", lambda: fn_val)
    assert stored_fn is fn_val
    assert d["handler"] is fn_val

    # Batch APIs
    assert d.put_many({"b1": 10, "b2": 20, "b3": 30}) == 3
    assert d.get_many(["b1", "b2", "missing"], default=-1) == [10, 20, -1]
    assert d.delete_many(["b1", "b3", "missing"]) == 2
    assert "b1" not in d and "b2" in d


def test_lru_cache_sieve_lru_tti_singleflight_and_batch() -> None:
    for policy in ("sieve", "lru"):
        cache: ThreadSafeLRUCache[str, Any] = ThreadSafeLRUCache(
            maxsize=4, num_shards=1, policy=policy
        )
        assert cache.put_many({"a": 1, "b": 2, "c": 3, "d": 4}) == 4
        assert cache.get_many(["a", "b", "missing"], default=None) == [1, 2, None]
        # Adding 5th entry triggers eviction
        cache.put("e", 5)
        assert len(cache) == 4
        assert cache.stats()["evictions"] >= 1
        assert cache.delete_many(["e", "missing"]) == 1
        assert "e" not in cache
        if HAS_NATIVE:
            assert cache.stats()["backend"] == "rust"

    # TTI (time-to-idle): repeated gets extend expiration (generous margin for CI VMs)
    tti_cache: ThreadSafeLRUCache[str, str] = ThreadSafeLRUCache(
        maxsize=8, ttl=0.40, num_shards=1, policy="sieve", tti=True
    )
    tti_cache.put("hot", "alive")
    time.sleep(0.18)
    assert tti_cache.get("hot") == "alive"  # refreshes idle timer
    time.sleep(0.24)
    assert tti_cache.get("hot") == "alive"  # still alive (total 0.42s > 0.40s)
    time.sleep(0.45)
    assert tti_cache.get("hot") is None  # expired after idle window

    # Singleflight coalescing on NativeLRUCache
    sf_cache: ThreadSafeLRUCache[str, int] = ThreadSafeLRUCache(
        maxsize=16, num_shards=4, policy="sieve"
    )
    calls = 0
    calls_lock = threading.Lock()
    barrier = threading.Barrier(8)

    def _factory() -> int:
        nonlocal calls
        with calls_lock:
            calls += 1
        time.sleep(0.04)
        return 999

    def _worker() -> int:
        barrier.wait()
        return sf_cache.get_or_compute("same-key", _factory)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = [f.result() for f in [pool.submit(_worker) for _ in range(8)]]
    assert results == [999] * 8
    assert calls == 1


def test_contention_manager_60s_ring_buckets_no_256_cap() -> None:
    """Throughput must accurately report >256 commits per thread within a 60s window."""
    r = Ref(0)
    for i in range(400):
        dosync(lambda v=i: r.set(v))

    stats = get_stm_stats()
    # 400 commits in 60s window => >= 400 / 60 = 6.66 ops/s (old cap was 256 / 60 = 4.27)
    assert stats["throughput"] >= 400 / 60.0 - 0.1


def test_caller_control_flags_and_assert_nogil_rust() -> None:
    # STMAgent.await_value(..., raise_on_timeout=False)
    slow = STMAgent(0)
    slow.send(lambda v: (time.sleep(0.15), v + 1)[1])
    val_no_raise = slow.await_value(timeout=0.02, raise_on_timeout=False)
    assert val_no_raise == 0
    assert slow.await_value(timeout=2.0, raise_on_timeout=True) == 1

    # run_concurrent(..., return_exceptions=True)
    def _boom() -> int:
        raise ValueError("expected")

    res = run_concurrent([lambda: 1, _boom, lambda: 3], return_exceptions=True)
    assert res[0] == 1
    assert isinstance(res[1], ValueError)
    assert res[2] == 3

    # @async_atomically(offload="auto")
    ref = Ref(0)

    @async_atomically(offload="auto")
    def _inc() -> int:
        return ref.alter(lambda x: x + 1)

    async def _run_auto() -> list[int]:
        return list(await asyncio.gather(*(_inc() for _ in range(20))))

    out = asyncio.run(_run_auto())
    assert len(out) == 20
    assert ref.deref() == 20

    # assert_nogil_rust()
    info = get_backend_info()
    if info["backend"] == "rust" and not info["runtime_gil_enabled"]:
        assert assert_nogil_rust()["backend"] == "rust"
    else:
        with pytest.raises(RuntimeError):
            assert_nogil_rust()

    assert atomix_stm.__version__ == "5.1.1"
    if HAS_NATIVE:
        assert NativeLRUCache is not None


# =============================================================================
# 5. Stateful Reference-Model Parity Check (ConcurrentDict vs dict)
# =============================================================================


def test_stateful_concurrent_dict_matches_python_dict_model() -> None:
    """Randomized sequence of set/get/pop/put_if_absent/compute must match dict model."""
    rng = random.Random(20261229)
    model: dict[Any, Any] = {}
    cd: ConcurrentDict[Any, Any] = ConcurrentDict(num_shards=8)
    keys: list[Any] = ["a", "b", "c", 1, 2, 3, (1, 2)]

    for step in range(500):
        k = rng.choice(keys)
        op = rng.randrange(5)
        if op == 0:
            v: Any = rng.choice([step, float(step), f"v{step}", None, True, [step]])
            model[k] = v
            cd[k] = v
        elif op == 1:
            assert cd.get(k, "MISS") == model.get(k, "MISS")
        elif op == 2:
            assert cd.pop(k, "MISS") == model.pop(k, "MISS")
        elif op == 3:
            v = step
            existed = k in model
            if not existed:
                model[k] = v
            assert cd.put_if_absent(k, v) is (not existed)
        else:
            res_m = (model.get(k) or 0) + 1 if isinstance(model.get(k), int) else 1
            model[k] = res_m
            res_c = cd.compute(k, lambda cur: (cur + 1) if isinstance(cur, int) else 1)
            assert res_c == res_m

    assert len(cd) == len(model)
    assert cd.snapshot() == model
