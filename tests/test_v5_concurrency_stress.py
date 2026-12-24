"""
Atomix STM v5.0 — Comprehensive Concurrency Stress, Bug-Regression & Feature Tests
==================================================================================

Designed to run cleanly under BOTH standard CPython 3.13/3.14 AND free-threaded
CPython 3.13t/3.14t (`PYTHON_GIL=0`), with BOTH Pure-Python and Rust `_native`.
"""

import asyncio
import gc
import random
import threading
import time
import unittest
from typing import List

from atomix_stm import (
    AsyncSTMChannel,
    AsyncSTMPromise,
    AtomicBool,
    AtomicCounter,
    AtomicInt,
    BACKEND_NAME,
    ConcurrentDict,
    FastPersistentHashMap,
    HAS_NATIVE,
    QueueClosedException,
    REMOVE,
    Ref,
    STMQueue,
    ThreadSafeLRUCache,
    TimeoutException,
    async_atomically,
    atomically,
    dosync,
    get_backend_info,
    get_stm_stats,
    io,
    reset_stm,
)


class _CollidingKey:
    """Custom key with forced hash collisions to stress bucket equality outside locks."""

    def __init__(self, value: int, bucket_hash: int = 42) -> None:
        self.value = value
        self._h = bucket_hash

    def __hash__(self) -> int:
        return self._h

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _CollidingKey) and self.value == other.value


class _ReentrantEqKey:
    """Custom key whose `__eq__` re-enters the ConcurrentDict (must NEVER deadlock)."""

    def __init__(self, key_id: int, target_dict: ConcurrentDict) -> None:
        self.key_id = key_id
        self._dict = target_dict

    def __hash__(self) -> int:
        return 777  # Force same shard & hash bucket

    def __eq__(self, other: object) -> bool:
        # Re-entrant read of the SAME ConcurrentDict during equality comparison!
        _ = self._dict.get("probe", None)
        return isinstance(other, _ReentrantEqKey) and self.key_id == other.key_id


class TestV5CoreConcurrencyBugFixes(unittest.TestCase):
    def setUp(self) -> None:
        reset_stm()

    def test_crossed_read_write_sets_no_deadlock_and_no_write_skew(self) -> None:
        """
        Regression test for Bug #1 (CRITICAL):
        Tx1 reads R1 and writes R2; Tx2 reads R2 and writes R1.
        In v4.4.0 fine-grained mode, this caused an AB-BA deadlock inside `_commit()`.
        In v5.0 TL2 non-blocking validation, it completes rapidly with ZERO deadlocks
        and prevents write skew (invariant r1 + r2 >= 199 always holds).
        """
        r1 = Ref(100)
        r2 = Ref(100)
        iterations = 400
        errors: List[BaseException] = []
        barrier = threading.Barrier(2)

        def worker_a() -> None:
            try:
                barrier.wait()
                for _ in range(iterations):

                    def _tx() -> None:
                        v1 = r1.deref()
                        v2 = r2.deref()
                        if v1 + v2 >= 200:
                            r2.set(v2 - 1)
                        else:
                            r2.set(v2 + 1)

                    dosync(_tx)
            except BaseException as exc:
                errors.append(exc)

        def worker_b() -> None:
            try:
                barrier.wait()
                for _ in range(iterations):

                    def _tx() -> None:
                        v2 = r2.deref()
                        v1 = r1.deref()
                        if v1 + v2 >= 200:
                            r1.set(v1 - 1)
                        else:
                            r1.set(v1 + 1)

                    dosync(_tx)
            except BaseException as exc:
                errors.append(exc)

        t1 = threading.Thread(target=worker_a)
        t2 = threading.Thread(target=worker_b)
        t1.start()
        t2.start()
        t1.join(timeout=15.0)
        t2.join(timeout=15.0)

        self.assertFalse(t1.is_alive(), "Deadlock detected in worker_a!")
        self.assertFalse(t2.is_alive(), "Deadlock detected in worker_b!")
        self.assertEqual(errors, [])
        self.assertGreaterEqual(r1.value + r2.value, 199)

    def test_seqlock_converges_to_exact_committed_value_under_heavy_writes(
        self,
    ) -> None:
        """Regression test for Bug #2: `_seqlock.write` executes inside `Ref._lock`."""
        r = Ref(0)
        stop = threading.Event()
        errors: List[BaseException] = []

        def writer(wid: int) -> None:
            try:
                for i in range(1, 501):
                    if i % 5 == 0:
                        r.reset(wid * 10_000 + i)
                    else:
                        dosync(lambda v=wid * 10_000 + i: r.set(v))
            except BaseException as exc:
                errors.append(exc)

        def reader() -> None:
            try:
                while not stop.is_set():
                    val = r.read()
                    self.assertIsInstance(val, int)
                    time.sleep(0)
            except BaseException as exc:
                errors.append(exc)

        writers = [threading.Thread(target=writer, args=(w,)) for w in range(4)]
        readers = [threading.Thread(target=reader) for _ in range(4)]
        for t in readers + writers:
            t.start()
        for t in writers:
            t.join(timeout=15.0)
        stop.set()
        for t in readers:
            t.join(timeout=5.0)

        self.assertEqual(errors, [])
        self.assertEqual(r.read(), r._read_raw())

    def test_reset_preserves_mvcc_history_monotonicity(self) -> None:
        """Regression test for Bug #3: concurrent Ref.reset() & dosync keep history monotonic."""
        r = Ref(0, min_history=1, max_history=500)
        errors: List[BaseException] = []

        def do_resets() -> None:
            try:
                for i in range(200):
                    r.reset(i)
            except BaseException as exc:
                errors.append(exc)

        def do_txs() -> None:
            try:
                for i in range(200):
                    dosync(lambda v=1000 + i: r.set(v))
            except BaseException as exc:
                errors.append(exc)

        t1 = threading.Thread(target=do_resets)
        t2 = threading.Thread(target=do_txs)
        t1.start()
        t2.start()
        t1.join(timeout=10.0)
        t2.join(timeout=10.0)
        self.assertEqual(errors, [])

        with r._lock:
            times = [v.logical_time for v, _ in r._history] + [r._version.logical_time]
        self.assertEqual(times, sorted(times))
        self.assertEqual(len(times), len(set(times)))

    def test_post_commit_hook_exception_does_not_abort_or_retry_committed_tx(
        self,
    ) -> None:
        """Regression test for Bug #6: hook exception must not corrupt COMMITTED state."""
        r = Ref(0)
        tx_runs = [0]

        @io
        def failing_hook() -> None:
            raise RuntimeError("downstream webhook failed")

        @atomically
        def update_and_notify() -> None:
            tx_runs[0] += 1
            r.alter(lambda x: x + 1)
            failing_hook()

        with self.assertRaises(RuntimeError):
            update_and_notify()

        self.assertEqual(r.value, 1)
        self.assertEqual(tx_runs[0], 1)
        stats = get_stm_stats()
        self.assertEqual(stats["total_commits"], 1)
        self.assertEqual(stats["total_aborts"], 0)

    def test_weakref_gc_during_active_transaction_stays_safe(self) -> None:
        """Regression test for Bug #4: active transaction holds strong ref until commit."""
        observed = []

        @atomically
        def tx_with_ephemeral_ref() -> int:
            local_ref = Ref(10)
            local_ref.add_watcher("w", lambda old, new: observed.append((old, new)))
            local_ref.set(42)
            del local_ref
            gc.collect()
            return 42

        self.assertEqual(tx_with_ephemeral_ref(), 42)
        self.assertEqual(observed, [(10, 42)])

    def test_multi_thread_bank_transfer_conservation_stress(self) -> None:
        """8-thread, 50-account concurrent transfer stress test."""
        accounts = [Ref(1000) for _ in range(50)]
        expected_total = 50 * 1000
        errors: List[BaseException] = []
        barrier = threading.Barrier(8)

        def worker(tid: int) -> None:
            try:
                rng = random.Random(500 + tid)
                barrier.wait()
                for _ in range(250):
                    a, b = rng.sample(range(50), 2)
                    amt = rng.randint(1, 20)

                    def _xfer() -> None:
                        if accounts[a].deref() >= amt:
                            accounts[a].alter(lambda x: x - amt)
                            accounts[b].alter(lambda x: x + amt)

                    dosync(_xfer)
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=20.0)
            self.assertFalse(t.is_alive())

        self.assertEqual(errors, [])
        self.assertEqual(sum(acc.value for acc in accounts), expected_total)

    def test_stm_queue_o1_throughput_and_no_lost_wakeup(self) -> None:
        """Regression test for Bug #7: O(1) persistent queue + lost-wakeup-free MPMC."""
        q: STMQueue[int] = STMQueue(maxsize=64)
        total_items = 2000
        produced = AtomicCounter(0)
        consumed: List[int] = []
        consumed_lock = threading.Lock()
        errors: List[BaseException] = []

        def producer(pid: int) -> None:
            try:
                base = pid * 500
                for i in range(500):
                    ok = q.put(base + i, timeout=5.0)
                    self.assertTrue(ok)
                    produced.inc(1)
            except BaseException as exc:
                errors.append(exc)

        def consumer() -> None:
            try:
                while True:
                    try:
                        item = q.get(timeout=5.0)
                        with consumed_lock:
                            consumed.append(item)  # type: ignore[arg-type]
                    except QueueClosedException:
                        return
            except BaseException as exc:
                errors.append(exc)

        prods = [threading.Thread(target=producer, args=(p,)) for p in range(4)]
        cons = [threading.Thread(target=consumer) for _ in range(4)]
        for t in cons + prods:
            t.start()
        for t in prods:
            t.join(timeout=15.0)
        q.close()
        for t in cons:
            t.join(timeout=15.0)
            self.assertFalse(t.is_alive(), "Lost wakeup in STMQueue consumer!")

        self.assertEqual(errors, [])
        self.assertEqual(produced.get(), total_items)
        self.assertEqual(sorted(consumed), list(range(total_items)))


class TestV5DropInConcurrentPrimitives(unittest.TestCase):
    def test_atomic_int_counter_and_bool_stress(self) -> None:
        counter = AtomicCounter(0)
        ai = AtomicInt(0)
        ab = AtomicBool(False)
        toggles = AtomicCounter(0)
        barrier = threading.Barrier(8)

        def worker() -> None:
            barrier.wait()
            for _ in range(2500):
                counter.inc(1)
                ai.update(lambda x: x + 2)
                ab.toggle()
                toggles.inc(1)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15.0)

        self.assertEqual(counter.get(), 20_000)
        self.assertEqual(ai.get(), 40_000)
        self.assertEqual(toggles.get(), 20_000)
        self.assertFalse(ab.get())
        self.assertTrue(ab.compare_and_swap(False, True))
        self.assertFalse(ab.compare_and_swap(False, False))
        self.assertTrue(ab.get())

    def test_concurrent_dict_stress_collisions_and_reentrant_eq(self) -> None:
        cd: ConcurrentDict[object, int] = ConcurrentDict(num_shards=32)

        self.assertTrue(cd.put_if_absent("a", 1))
        self.assertFalse(cd.put_if_absent("a", 2))
        self.assertEqual(cd["a"], 1)
        self.assertTrue(cd.compare_and_swap("a", 1, 10))
        self.assertFalse(cd.compare_and_swap("a", 1, 20))
        self.assertEqual(cd["a"], 10)
        self.assertEqual(cd.get_or_insert("b", lambda: 99), 99)
        self.assertEqual(cd.get_or_insert("b", lambda: 123), 99)
        self.assertEqual(cd.compute("a", lambda v: (v or 0) + 5), 15)
        self.assertIsNone(cd.compute("a", lambda _: REMOVE))
        self.assertNotIn("a", cd)

        for i in range(50):
            cd[_CollidingKey(i)] = i * 10
        for i in range(50):
            self.assertEqual(cd[_CollidingKey(i)], i * 10)

        k1 = _ReentrantEqKey(1, cd)
        k2 = _ReentrantEqKey(1, cd)
        k3 = _ReentrantEqKey(2, cd)
        cd["probe"] = 123
        cd[k1] = 100
        self.assertEqual(cd[k2], 100)
        self.assertTrue(cd.compare_and_swap(k2, 100, 200))
        self.assertEqual(cd.get(k3, -1), -1)

        cd.clear()
        barrier = threading.Barrier(8)
        errors: List[BaseException] = []

        def worker(tid: int) -> None:
            try:
                barrier.wait()
                for i in range(500):
                    k = f"hot_{i % 16}"
                    cd.compute(k, lambda cur: (cur or 0) + 1)
                    if i % 50 == 0:
                        _ = cd.snapshot()
                        _ = list(cd.keys())
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15.0)

        self.assertEqual(errors, [])
        self.assertEqual(sum(cd.snapshot().values()), 8 * 500)

    def test_thread_safe_lru_cache_eviction_ttl_and_concurrency(self) -> None:
        cache: ThreadSafeLRUCache[str, int] = ThreadSafeLRUCache(
            maxsize=64, ttl=0.15, num_shards=8
        )
        for i in range(200):
            cache.put(f"k_{i}", i)
        self.assertLessEqual(len(cache), 64)
        self.assertGreater(cache.stats()["evictions"], 0)

        cache.put("ephemeral", 999, ttl=0.2)
        self.assertEqual(cache.get("ephemeral"), 999)
        time.sleep(0.25)
        self.assertIsNone(cache.get("ephemeral"))
        self.assertGreaterEqual(cache.stats()["expirations"], 1)

        lru: ThreadSafeLRUCache[int, int] = ThreadSafeLRUCache(
            maxsize=128, num_shards=16
        )
        barrier = threading.Barrier(8)
        errors: List[BaseException] = []

        def worker(tid: int) -> None:
            try:
                rng = random.Random(900 + tid)
                barrier.wait()
                for _ in range(1000):
                    k = rng.randrange(256)
                    if rng.random() < 0.7:
                        lru.get_or_compute(k, lambda key=k: key * 2)
                    else:
                        lru.put(k, k * 2)
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15.0)

        self.assertEqual(errors, [])
        self.assertLessEqual(len(lru), 128)
        st = lru.stats()
        self.assertGreater(st["hits"] + st["misses"], 0)

    def test_fast_persistent_hashmap_parity(self) -> None:
        m = FastPersistentHashMap()
        for i in range(200):
            m = m.assoc(f"k{i}", i)
        self.assertEqual(len(m), 200)
        self.assertEqual(m["k199"], 199)
        m2 = m.dissoc("k50")
        self.assertEqual(len(m), 200)
        self.assertEqual(len(m2), 199)
        self.assertFalse(m2.contains("k50"))

        tm = m2.as_transient()
        for i in range(200, 300):
            tm.assoc(f"k{i}", i * 3)
        frozen = tm.persistent()
        self.assertEqual(len(frozen), 299)
        self.assertEqual(frozen["k250"], 750)
        self.assertEqual(len(m2), 199)


class TestV5AsyncSTMBridge(unittest.TestCase):
    def setUp(self) -> None:
        reset_stm()

    def test_async_dosync_and_offloaded_worker_threads(self) -> None:
        async def _run() -> None:
            r = Ref(0)

            @async_atomically
            def inc_sync() -> int:
                return r.alter(lambda x: x + 1)

            @async_atomically
            async def inc_async() -> int:
                val = r.deref()
                await asyncio.sleep(0)
                r.set(val + 1)
                return val + 1

            @async_atomically(offload=True)
            def inc_offloaded() -> int:
                return r.alter(lambda x: x + 1)

            tasks = (
                [inc_sync() for _ in range(25)]
                + [inc_async() for _ in range(25)]
                + [inc_offloaded() for _ in range(25)]
            )
            await asyncio.gather(*tasks)
            self.assertEqual(r.value, 75)

        asyncio.run(_run())

    def test_async_stm_promise_rollback_and_cross_thread_delivery(self) -> None:
        async def _run() -> None:
            p: AsyncSTMPromise[str] = AsyncSTMPromise("job_result")

            @atomically
            def aborting_tx() -> None:
                self.assertTrue(p.deliver("rolled_back"))
                raise ValueError("abort")

            with self.assertRaises(ValueError):
                aborting_tx()
            self.assertFalse(p.is_realized())

            def bg_worker() -> None:
                time.sleep(0.05)
                dosync(lambda: p.deliver("from_worker_thread"))

            t = threading.Thread(target=bg_worker)
            t.start()
            val = await p.deref(timeout=3.0)
            t.join(timeout=3.0)
            self.assertEqual(val, "from_worker_thread")

            p2: AsyncSTMPromise[int] = AsyncSTMPromise()
            with self.assertRaises(TimeoutException):
                await p2.deref(timeout=0.05)

        asyncio.run(_run())

    def test_async_stm_channel_thread_to_asyncio_bridge_and_backpressure(self) -> None:
        async def _run() -> None:
            ch: AsyncSTMChannel[int] = AsyncSTMChannel(maxsize=8)
            received: List[int] = []

            def sync_producer() -> None:
                for i in range(100):
                    self.assertTrue(ch.send_sync(i, timeout=5.0))
                ch.close()

            t = threading.Thread(target=sync_producer)
            t.start()

            async for item in ch:
                received.append(item)

            t.join(timeout=5.0)
            self.assertEqual(received, list(range(100)))

            ch2: AsyncSTMChannel[int] = AsyncSTMChannel(maxsize=2)
            ticks = [0]

            async def heartbeat() -> None:
                for _ in range(5):
                    await asyncio.sleep(0.01)
                    ticks[0] += 1

            async def producer_async() -> None:
                for i in range(20):
                    await ch2.send(i, timeout=2.0)
                ch2.close()

            async def consumer_async() -> List[int]:
                out = []
                async for x in ch2:
                    await asyncio.sleep(0.002)
                    out.append(x)
                return out

            hb_task = asyncio.create_task(heartbeat())
            prod_task = asyncio.create_task(producer_async())
            out = await consumer_async()
            await asyncio.gather(hb_task, prod_task)
            self.assertEqual(out, list(range(20)))
            self.assertEqual(ticks[0], 5)

        asyncio.run(_run())

    def test_backend_info_metadata(self) -> None:
        info = get_backend_info()
        self.assertEqual(info["backend"], BACKEND_NAME)
        self.assertIn("free_threading_safe", info)
        self.assertTrue(info["free_threading_safe"])
        self.assertEqual(info["backend"] == "rust", HAS_NATIVE)


if __name__ == "__main__":
    unittest.main()
