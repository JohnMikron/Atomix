"""
Targeted Regression & Concurrency Stress Tests for Atomix v5.0.2 Fixes (P0-P3).
"""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import sys
import threading
import time
import pytest

import atomix_stm
from atomix_stm import (
    AsyncSTMChannel,
    ConcurrentDict,
    FastPersistentHashMap,
    FastTransientHashMap,
    HAS_NATIVE,
    PersistentHashMap,
    PersistentVector,
    Ref,
    STMAgent,
    STMException,
    STMVar,
    ThreadSafeLRUCache,
    TimeoutException,
    TransactionCoordinator,
    async_atomically,
    atomically,
    dosync,
    get_backend_info,
    get_history,
    get_snapshot_at,
    get_stm_stats,
    reset_stm,
    run_concurrent,
    transaction,
)
from atomix_stm import core


def setup_function() -> None:
    reset_stm()


# =============================================================================
# P0: Read-Only Snapshot Isolation (Non-Repeatable & Torn Reads)
# =============================================================================


def test_read_only_repeatable_read_within_same_transaction() -> None:
    """Reading the same Ref twice in one transaction must always return the same value."""
    r = Ref(10)
    seen = []

    with transaction():
        v1 = r.deref()
        # Concurrent writer commits a new version while reader transaction is open
        t = threading.Thread(target=lambda: dosync(lambda: r.set(99)))
        t.start()
        t.join()
        v2 = r.deref()
        seen.append((v1, v2))

    assert seen == [(10, 10)]
    assert r.deref() == 99


def test_read_only_no_cross_ref_torn_reads_under_heavy_writers() -> None:
    """
    Stress test P0: Concurrent read-only transactions observing two Refs updated
    atomically by writers must NEVER observe a torn state (a + b != 1000).
    """
    a = Ref(500, min_history=10, max_history=200)
    b = Ref(500, min_history=10, max_history=200)
    stop = threading.Event()
    torn_reads = []

    def writer(delta: int) -> None:
        while not stop.is_set():

            @atomically
            def _transfer() -> None:
                av = a.deref()
                bv = b.deref()
                if av >= delta:
                    a.set(av - delta)
                    b.set(bv + delta)
                else:
                    a.set(av + delta)
                    b.set(bv - delta)

            _transfer()
            time.sleep(0)

    def reader() -> None:
        for _ in range(400):

            @atomically
            def _check() -> int:
                va = a.deref()
                vb = b.deref()
                return va + vb

            total = _check()
            if total != 1000:
                torn_reads.append(total)

    writers = [threading.Thread(target=writer, args=(i + 1,)) for i in range(4)]
    readers = [threading.Thread(target=reader) for _ in range(4)]
    for w in writers:
        w.start()
    for r in readers:
        r.start()
    for r in readers:
        r.join()
    stop.set()
    for w in writers:
        w.join()

    assert torn_reads == [], f"Observed torn read totals: {torn_reads[:5]}"


def test_read_only_deterministic_torn_read_window_detected() -> None:
    """
    Deterministically simulate the exact P0 window where a reader's snapshot_version
    is >= a writer's commit_version while only one of two Refs has been committed.
    """
    from atomix_stm.exceptions import ConflictException
    from atomix_stm.transaction import Transaction

    coord = TransactionCoordinator()
    a = Ref(100)
    b = Ref(100)

    # Writer mints commit_version = next logical time BEFORE writing a and b
    commit_ver = coord.create_version_stamp(9999)

    # Read-only reader starts right now and captures snapshot_version == commit_ver
    ro_tx = Transaction(coord)
    coord.register_transaction(ro_tx)
    try:
        # Reader reads b BEFORE writer writes b (sees old value 100)
        vb = ro_tx._read_ref(b)
        assert vb == 100

        # Writer finishes committing a=150, b=50 at commit_ver (<= ro_tx.snapshot_version)
        a._commit_value(150, commit_ver)
        b._commit_value(50, commit_ver)

        # Reader now reads a (sees new value 150 at commit_ver)
        va = ro_tx._read_ref(a)
        assert va == 150

        # Committing ro_tx MUST detect the torn snapshot and raise ConflictException!
        with pytest.raises(ConflictException):
            ro_tx._commit()
    finally:
        coord.unregister_transaction(ro_tx.id)


# =============================================================================
# P1: ConcurrentDict.update_atomic() TOCTOU & None Semantics
# =============================================================================


def test_concurrent_dict_update_atomic_none_vs_missing() -> None:
    """update_atomic() must accurately distinguish absent keys from keys mapped to None."""
    d: ConcurrentDict[str, object] = ConcurrentDict()

    # Absent without default -> KeyError
    with pytest.raises(KeyError):
        d.update_atomic("absent", lambda x: x)

    # Absent with default -> calls fn(default)
    res = d.update_atomic("absent_def", lambda x: f"val:{x}", default="init")
    assert res == "val:init"
    assert d["absent_def"] == "val:init"

    # Present with value None -> MUST call fn(None), NOT raise KeyError or use default!
    d["none_key"] = None
    res_none = d.update_atomic(
        "none_key",
        lambda x: "was_none" if x is None else f"other:{x}",
        default="should_not_use",
    )
    assert res_none == "was_none"
    assert d["none_key"] == "was_none"

    # Present with None and no default -> still succeeds!
    d["none_key2"] = None
    res_none2 = d.update_atomic("none_key2", lambda x: 1 if x is None else 2)
    assert res_none2 == 1


def test_concurrent_dict_update_atomic_concurrent_none_stress() -> None:
    """Multi-threaded stress test toggling None, ints, and deletions on update_atomic()."""
    d: ConcurrentDict[str, object] = ConcurrentDict()
    errors: list[Exception] = []

    def worker(tid: int) -> None:
        try:
            for i in range(300):
                key = f"k{i % 8}"
                if (tid + i) % 3 == 0:
                    d[key] = None
                elif (tid + i) % 3 == 1:
                    d.pop(key, None)
                else:
                    d.update_atomic(
                        key,
                        lambda cur: 0 if cur is None else (int(cur) + 1),  # type: ignore[arg-type]
                        default=0,
                    )
        except Exception as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(worker, i) for i in range(6)]
        for f in futs:
            f.result()

    assert errors == []


# =============================================================================
# P1: AsyncSTMChannel Lost-Wakeup Cascade on Cancellation / Timeout
# =============================================================================


def test_async_channel_cancel_does_not_lose_wakeup_for_other_getter() -> None:
    """Cancelling G1 right when an item arrives must forward the wakeup to G2."""

    async def _run() -> int:
        ch: AsyncSTMChannel[int] = AsyncSTMChannel(maxsize=2)

        async def getter() -> int:
            return await ch.receive(timeout=2.0)

        g1 = asyncio.create_task(getter())
        g2 = asyncio.create_task(getter())
        await asyncio.sleep(0.02)

        # Producer commits an item (pops G1 and schedules call_soon_threadsafe)
        assert await ch.send(42) is True
        # Immediately cancel G1 before the event loop processes G1's wakeup
        g1.cancel()
        try:
            await g1
        except asyncio.CancelledError:
            pass

        # G2 MUST receive 42 via wakeup cascade (not hang until timeout!)
        return await asyncio.wait_for(g2, timeout=1.5)

    assert asyncio.run(_run()) == 42


def test_async_channel_cancel_does_not_lose_wakeup_for_other_putter() -> None:
    """Cancelling P1 right when space opens must forward the wakeup to P2."""

    async def _run() -> list[int]:
        ch: AsyncSTMChannel[int] = AsyncSTMChannel(maxsize=1)
        assert await ch.send(1) is True

        p1 = asyncio.create_task(ch.send(2, timeout=2.0))
        p2 = asyncio.create_task(ch.send(3, timeout=2.0))
        await asyncio.sleep(0.02)

        # Consumer frees a slot (pops P1) and we immediately cancel P1
        got1 = await ch.receive(timeout=1.0)
        p1.cancel()
        try:
            await p1
        except asyncio.CancelledError:
            pass

        # P2 MUST wake up and send 3 without hanging!
        sent2 = await asyncio.wait_for(p2, timeout=1.5)
        assert sent2 is True
        got2 = await ch.receive(timeout=1.0)
        return [got1, got2]

    assert asyncio.run(_run()) == [1, 3]


# =============================================================================
# P1: NativeTransientHashMap Concurrent Lost-Update Fix & Key Identity
# =============================================================================


def test_fast_transient_hashmap_concurrent_assoc_no_lost_updates() -> None:
    """Concurrent assoc() on FastTransientHashMap must never lose updates or corrupt len."""
    if not HAS_NATIVE:
        pytest.skip("Rust native backend not active")

    tm = FastTransientHashMap()
    n_threads = 4
    per_thread = 150

    def worker(tid: int) -> None:
        base = tid * per_thread
        for i in range(per_thread):
            tm.assoc(f"k-{base + i}", base + i)

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        futs = [pool.submit(worker, t) for t in range(n_threads)]
        for f in futs:
            f.result()

    pm = tm.persistent()
    assert len(pm) == n_threads * per_thread
    for t in range(n_threads):
        base = t * per_thread
        for i in range(per_thread):
            assert pm[f"k-{base + i}"] == base + i


def test_hashmap_preserves_original_key_identity_on_equal_update() -> None:
    """Updating key 1 with True (1 == True) preserves original key 1 (Python dict semantics)."""
    pm = PersistentHashMap().assoc(1, "a").assoc(True, "b")
    keys = list(pm.keys())
    assert len(keys) == 1
    assert type(keys[0]) is int and keys[0] == 1
    assert pm[1] == "b"

    fpm = FastPersistentHashMap().assoc(1, "a").assoc(True, "b")
    fkeys = list(fpm.keys())
    assert len(fkeys) == 1
    assert type(fkeys[0]) is int and fkeys[0] == 1
    assert fpm[1] == "b"


# =============================================================================
# P2: Telemetry Accuracy (throughput & read-only total_commits) + Reaper
# =============================================================================


def test_stats_throughput_and_read_only_commits() -> None:
    """throughput must reflect commits/sec (>0 with 0 conflicts) and include read-only commits."""
    r = Ref(1)
    # 5 read-only commits + 3 read-write commits (zero conflicts)
    for _ in range(5):
        dosync(lambda: r.deref())
    for i in range(3):
        dosync(lambda v=i: r.set(v))

    stats = get_stm_stats()
    assert stats["total_conflicts"] == 0
    assert stats["total_commits"] >= 8
    assert stats["commits"] == stats["total_commits"]
    assert stats["throughput"] > 0.0


def test_reaper_respects_long_running_transaction_timeout() -> None:
    """cleanup_stale_snapshots() must not evict an active transaction within its timeout."""
    coord = TransactionCoordinator()
    from atomix_stm.transaction import Transaction

    long_tx = Transaction(coord, timeout=180.0)
    coord.register_transaction(long_tx)
    try:
        # Even if cleanup_stale_snapshots(timeout=0.0) is called, deadline is 180+30s away
        removed = coord.history.cleanup_stale_snapshots(timeout=0.0)
        assert removed == 0
        assert (
            coord.history.get_retention_bound() == long_tx.snapshot_version.logical_time
        )
    finally:
        coord.unregister_transaction(long_tx.id)


# =============================================================================
# P2: ThreadSafeLRUCache TTL Eviction, Validation & First-Writer-Wins
# =============================================================================


def test_lru_cache_purges_expired_before_evicting_live_entries() -> None:
    """When a shard is full, expired entries must be purged before evicting live items."""
    cache: ThreadSafeLRUCache[str, int] = ThreadSafeLRUCache(
        maxsize=2, ttl=0.10, num_shards=1
    )
    cache.put("old1", 1, ttl=0.10)
    cache.put("live", 2, ttl=5.0)
    time.sleep(0.18)

    # Adding a new item should expire "old1", NOT evict "live"
    cache.put("new", 3, ttl=5.0)
    assert cache.get("live") == 2
    assert cache.get("new") == 3
    st = cache.stats()
    assert st["evictions"] == 0
    assert st["expirations"] >= 1
    assert len(cache) == 2


def test_lru_cache_ttl_validation_and_first_writer_wins() -> None:
    cache: ThreadSafeLRUCache[str, int] = ThreadSafeLRUCache(maxsize=16)
    with pytest.raises(ValueError):
        cache.put("a", 1, ttl=0)
    with pytest.raises(ValueError):
        cache.put("a", 1, ttl=-5.0)
    with pytest.raises(ValueError):
        cache.get_or_compute("a", lambda: 1, ttl=0)

    # Singleflight coalescing: 12 concurrent callers missing simultaneously
    # invoke factory() EXACTLY ONCE (zero cache stampede).
    call_count = 0
    call_lock = threading.Lock()
    entered = threading.Barrier(12)

    def expensive_factory() -> int:
        nonlocal call_count
        with call_lock:
            call_count += 1
        time.sleep(0.05)
        return 777

    def caller() -> int:
        entered.wait()
        return cache.get_or_compute("shared", expensive_factory)

    with ThreadPoolExecutor(max_workers=12) as pool:
        results = [f.result() for f in [pool.submit(caller) for _ in range(12)]]

    assert results == [777] * 12
    assert call_count == 1
    assert cache.get("shared") == 777


def test_lru_cache_contains_is_pure_read_only() -> None:
    """`key in cache` must not alter LRU eviction order or inflate hits/misses."""
    cache: ThreadSafeLRUCache[str, int] = ThreadSafeLRUCache(maxsize=2, num_shards=1)
    cache.put("a", 1)
    cache.put("b", 2)
    before = cache.stats()

    assert "a" in cache
    assert "missing" not in cache
    after = cache.stats()
    assert after["hits"] == before["hits"]
    assert after["misses"] == before["misses"]

    # Because `"a" in cache` did NOT touch LRU order, `"a"` is still oldest and evicted next
    cache.put("c", 3)
    assert "a" not in cache
    assert "b" in cache
    assert "c" in cache


def test_concurrent_dict_get_or_insert_concurrent_pop_no_keyerror() -> None:
    """get_or_insert() must never raise spurious KeyError under concurrent pop()."""
    d: ConcurrentDict[str, int] = ConcurrentDict()
    errors: list[Exception] = []

    def inserter() -> None:
        try:
            for i in range(400):
                val = d.get_or_insert(f"k{i % 4}", lambda v=i: v)
                assert isinstance(val, int)
        except Exception as exc:
            errors.append(exc)

    def popper() -> None:
        try:
            for i in range(400):
                d.pop(f"k{i % 4}", None)
        except Exception as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(inserter) for _ in range(4)] + [
            pool.submit(popper) for _ in range(2)
        ]
        for f in futs:
            f.result()

    assert errors == []


# =============================================================================
# P2/P3: API, Primitives, Persistent, Backend Info & Child-Task Guard
# =============================================================================


def test_run_concurrent_propagates_exceptions() -> None:
    def boom() -> int:
        raise ValueError("task failed")

    with pytest.raises(ValueError, match="task failed"):
        run_concurrent([lambda: 1, boom, lambda: 3])


def test_get_snapshot_at_and_get_history_limit_zero() -> None:
    r = Ref("v0")
    t0 = r._version.logical_time
    snap = get_snapshot_at(r, t0)
    assert snap is not None
    assert snap.value == "v0"

    dosync(lambda: r.set("v1"))
    t1 = r._version.logical_time
    snap1 = get_snapshot_at(r, t1)
    assert snap1 is not None
    assert snap1.value == "v1"
    assert get_history(r, limit=0) == []


def test_async_child_task_cannot_mutate_parent_transaction() -> None:
    r = Ref(0)

    @async_atomically
    async def parent_tx() -> None:
        r.set(1)

        async def child() -> None:
            r.set(2)

        task = asyncio.create_task(child())
        await task

    with pytest.raises(STMException, match="child asyncio.Tasks"):
        asyncio.run(parent_tx())

    assert r.deref() == 0


def test_stm_var_isolates_concurrent_asyncio_tasks() -> None:
    var = STMVar("root")

    async def worker(val: str) -> tuple[str, str]:
        with var.binding(val):
            before = var.deref()
            await asyncio.sleep(0.02)
            after = var.deref()
            return before, after

    async def _run() -> list[tuple[str, str]]:
        return list(await asyncio.gather(worker("taskA"), worker("taskB")))

    assert asyncio.run(_run()) == [("taskA", "taskA"), ("taskB", "taskB")]
    assert var.deref() == "root"


def test_stm_agent_fifo_order_and_await_timeout() -> None:
    agent: STMAgent[list[int]] = STMAgent([])
    for i in range(25):
        agent.send(lambda lst, x=i: lst + [x])
    result = agent.await_value(timeout=5.0)
    assert result == list(range(25))

    slow_agent = STMAgent(0)
    slow_agent.send(lambda v: (time.sleep(0.25), v + 1)[1])
    with pytest.raises(TimeoutException):
        slow_agent.await_value(timeout=0.03)
    assert slow_agent.await_value(timeout=2.0) == 1


def test_persistent_preserves_json_encoder() -> None:
    enc = lambda x: f"ENC:{x}"  # noqa: E731
    pm = PersistentHashMap(json_encoder=enc).assoc("a", 1).assoc("b", 2).dissoc("b")
    assert json.loads(pm.to_json()) == {"a": "ENC:1"}

    pv = PersistentVector([10], json_encoder=enc).pop().conj(20)
    assert json.loads(pv.to_json()) == ["ENC:20"]


def test_backend_info_and_core_exports() -> None:
    info = get_backend_info()
    assert info["extension_gil_used"] is False
    expected_runtime_gil = bool(getattr(sys, "_is_gil_enabled", lambda: True)())
    assert info["runtime_gil_enabled"] is expected_runtime_gil
    assert core.FastPersistentHashMap is atomix_stm.FastPersistentHashMap
    assert core.FastTransientHashMap is atomix_stm.FastTransientHashMap
    assert atomix_stm.__version__ == "5.0.2"
    assert core.__version__ == "5.0.2"
