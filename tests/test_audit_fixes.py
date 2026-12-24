"""
Atomix STM — Comprehensive Regression Suite for Audit Fixes
===========================================================

Verifies:
1. Default MVCC snapshot isolation (Ref records history by default)
2. Zero Ref memory leak via WeakValueDictionary
3. Deferred post-commit @io and on_commit (no duplicate I/O on retry/abort/savepoint)
4. Truly transactional STMPromise & STMQueue/STMChannel rollback safety
5. 32-way Bit-Partitioned Trie PersistentVector & TransientVector across all boundaries
6. Structural-sharing O(1) TransientHashMap isolation
7. README get_stm_stats() keys (commits, *_latency_ms)
8. Read-only transaction fast path (no unnecessary clock bump)
"""

import gc
import threading
import unittest

from atomix_stm import (
    PersistentHashMap,
    PersistentVector,
    Ref,
    STMChannel,
    STMPromise,
    SavepointRollbackException,
    TransactionCoordinator,
    atomically,
    dosync,
    get_stm_stats,
    io,
    on_commit,
    reset_stm,
    retry,
    savepoint,
    transaction,
)


class TestMVCCDefaultSnapshotIsolation(unittest.TestCase):
    def setUp(self) -> None:
        reset_stm()

    def test_default_ref_preserves_mvcc_snapshot_for_concurrent_reader(self) -> None:
        r = Ref(10)
        reader_started = threading.Event()
        writer_done = threading.Event()
        observed = []

        def reader() -> None:
            with transaction():
                # Read initial value first to establish snapshot
                v1 = r.deref()
                reader_started.set()
                writer_done.wait(timeout=5.0)
                # Read again from same snapshot — must still see 10, not crash
                v2 = r.deref()
                observed.append((v1, v2))

        def writer() -> None:
            reader_started.wait(timeout=5.0)
            for i in range(1, 6):
                dosync(lambda val=i * 100: r.set(val))
            writer_done.set()

        t_r = threading.Thread(target=reader)
        t_w = threading.Thread(target=writer)
        t_r.start()
        t_w.start()
        t_r.join(timeout=5.0)
        t_w.join(timeout=5.0)

        self.assertEqual(observed, [(10, 10)])
        self.assertEqual(r.value, 500)

    def test_late_read_of_unmodified_ref_in_older_snapshot_uses_history(self) -> None:
        r1 = Ref("v0")
        r2 = Ref("initial")
        tx_started = threading.Event()
        writer_done = threading.Event()
        observed = []

        def reader() -> None:
            with transaction():
                _ = r1.deref()
                tx_started.set()
                writer_done.wait(timeout=5.0)
                # r2 was modified AFTER this transaction started; MVCC history must serve "initial"
                observed.append(r2.deref())

        def writer() -> None:
            tx_started.wait(timeout=5.0)
            dosync(lambda: r2.set("updated_1"))
            dosync(lambda: r2.set("updated_2"))
            writer_done.set()

        t_r = threading.Thread(target=reader)
        t_w = threading.Thread(target=writer)
        t_r.start()
        t_w.start()
        t_r.join(timeout=5.0)
        t_w.join(timeout=5.0)

        self.assertEqual(observed, ["initial"])
        self.assertEqual(r2.value, "updated_2")


class TestRefWeakValueNoMemoryLeak(unittest.TestCase):
    def setUp(self) -> None:
        reset_stm()

    def test_unused_refs_are_garbage_collected(self) -> None:
        import weakref

        coord = TransactionCoordinator()
        self.assertIsInstance(coord._refs, weakref.WeakValueDictionary)
        baseline = len(coord._refs)
        weak_refs = []

        def create_ephemeral_refs() -> None:
            refs = [Ref(i) for i in range(200)]
            weak_refs.extend(weakref.ref(r) for r in refs)
            self.assertGreaterEqual(len(coord._refs), baseline + 200)
            del refs

        create_ephemeral_refs()
        # Allow any in-flight reaper batch to finish and flush deferred refcounts
        for _ in range(5):
            gc.collect()
            if all(w() is None for w in weak_refs):
                break
            import time

            time.sleep(0.01)
        alive = sum(1 for w in weak_refs if w() is not None)
        self.assertEqual(alive, 0, f"{alive} ephemeral Refs were not garbage collected")


class TestDeferredIOAndOnCommit(unittest.TestCase):
    def setUp(self) -> None:
        reset_stm()

    def test_io_runs_once_even_after_retries(self) -> None:
        r = Ref(0)
        attempts = [0]
        side_effects = []

        @io
        def log_effect(msg: str) -> None:
            side_effects.append(msg)

        @atomically
        def flaky_tx() -> None:
            attempts[0] += 1
            r.alter(lambda x: x + 1)
            log_effect(f"attempt_{attempts[0]}")
            if attempts[0] < 3:
                retry()

        flaky_tx()
        self.assertEqual(attempts[0], 3)
        self.assertEqual(r.value, 1)
        # Side effect must have fired strictly ONCE, for the committing attempt
        self.assertEqual(side_effects, ["attempt_3"])

    def test_io_and_on_commit_do_not_run_on_abort_or_savepoint_rollback(self) -> None:
        r = Ref(0)
        fired = []

        @io
        def record(tag: str) -> None:
            fired.append(tag)

        @atomically
        def aborted_tx() -> None:
            r.set(1)
            record("aborted")
            on_commit(fired.append, "aborted_hook")
            raise ValueError("boom")

        with self.assertRaises(ValueError):
            aborted_tx()
        self.assertEqual(fired, [])
        self.assertEqual(r.value, 0)

        @atomically
        def savepoint_tx() -> None:
            r.set(10)
            record("outer")
            with savepoint():
                r.set(999)
                record("rolled_back")
                on_commit(fired.append, "rolled_back_hook")
                raise SavepointRollbackException("undo")

        savepoint_tx()
        self.assertEqual(r.value, 10)
        self.assertEqual(fired, ["outer"])


class TestTransactionalPrimitivesRollback(unittest.TestCase):
    def setUp(self) -> None:
        reset_stm()

    def test_promise_delivery_rolls_back_on_abort_and_savepoint(self) -> None:
        p = STMPromise[str]("tx_promise")

        @atomically
        def aborting_deliver() -> None:
            self.assertTrue(p.deliver("ghost"))
            self.assertTrue(p.is_realized())
            raise RuntimeError("abort")

        with self.assertRaises(RuntimeError):
            aborting_deliver()
        self.assertFalse(p.is_realized())
        self.assertIsNone(p.value)

        @atomically
        def savepoint_deliver() -> None:
            with savepoint():
                p.deliver("speculative")
                raise SavepointRollbackException("cancel")

        savepoint_deliver()
        self.assertFalse(p.is_realized())

        # Committing delivery succeeds and wakes waiters
        received = []
        t = threading.Thread(target=lambda: received.append(p.deref(timeout=2.0)))
        t.start()
        dosync(lambda: p.deliver("real_value"))
        t.join(timeout=2.0)
        self.assertEqual(received, ["real_value"])
        self.assertTrue(p.is_realized())

    def test_channel_send_rolls_back_on_abort(self) -> None:
        ch = STMChannel[int](maxsize=5, name="tx_chan")

        @atomically
        def aborting_send() -> None:
            ch.send(42)
            raise RuntimeError("abort send")

        with self.assertRaises(RuntimeError):
            aborting_send()
        self.assertTrue(ch.empty())


class TestPersistentVector32WayTrie(unittest.TestCase):
    def test_conj_assoc_pop_across_multi_level_boundaries(self) -> None:
        # Crosses 32, 33, 64, 65, 1024, 1056, 1057 (3-level trie)
        n = 1200
        v = PersistentVector.empty()
        for i in range(n):
            v = v.conj(i)
        self.assertEqual(len(v), n)
        self.assertEqual(v[0], 0)
        self.assertEqual(v[31], 31)
        self.assertEqual(v[32], 32)
        self.assertEqual(v[1023], 1023)
        self.assertEqual(v[1024], 1024)
        self.assertEqual(v[1056], 1056)
        self.assertEqual(v[-1], n - 1)

        # Structural sharing: assoc creates new version without mutating original
        v2 = v.assoc(500, -500).assoc(1199, -1199)
        self.assertEqual(v[500], 500)
        self.assertEqual(v[1199], 1199)
        self.assertEqual(v2[500], -500)
        self.assertEqual(v2[1199], -1199)

        # Pop all the way back to 0 verifying every boundary
        cur = v
        for expected_len in range(n - 1, -1, -1):
            cur = cur.pop()
            self.assertEqual(len(cur), expected_len)
            if expected_len in (1057, 1056, 1024, 64, 33, 32, 1):
                self.assertEqual(cur[-1], expected_len - 1)
                self.assertEqual(cur[0], 0)

    def test_transient_vector_structural_sharing_and_freeze(self) -> None:
        base = PersistentVector.from_seq(range(100))
        tv = base.as_transient()
        for i in range(100, 1200):
            tv.conj(i)
        tv.assoc(0, -1)
        tv.assoc(500, -500)
        tv.pop()
        frozen = tv.persistent()

        # Original base vector is untouched
        self.assertEqual(len(base), 100)
        self.assertEqual(base[0], 0)
        self.assertEqual(base[99], 99)

        # Frozen vector has all batch updates
        self.assertEqual(len(frozen), 1199)
        self.assertEqual(frozen[0], -1)
        self.assertEqual(frozen[500], -500)
        self.assertEqual(frozen[-1], 1198)


class TestTransientHashMapStructuralSharing(unittest.TestCase):
    def test_transient_hashmap_isolation_and_batch_mutations(self) -> None:
        base = PersistentHashMap.from_dict({f"k{i}": i for i in range(200)})
        tm = base.as_transient()
        for i in range(200, 600):
            tm.assoc(f"k{i}", i * 2)
        for i in range(0, 50):
            tm.dissoc(f"k{i}")
        tm.assoc("k100", -100)
        updated = tm.persistent()

        # Original map completely untouched
        self.assertEqual(len(base), 200)
        self.assertEqual(base["k0"], 0)
        self.assertEqual(base["k100"], 100)
        self.assertFalse(base.contains("k500"))

        # Updated map reflects all mutations
        self.assertEqual(len(updated), 550)
        self.assertFalse(updated.contains("k0"))
        self.assertEqual(updated["k100"], -100)
        self.assertEqual(updated["k500"], 1000)


class TestStatsReadmeCompatibilityAndReadOnlyFastPath(unittest.TestCase):
    def setUp(self) -> None:
        reset_stm()

    def test_readme_stats_keys_present(self) -> None:
        r = Ref(0)
        dosync(lambda: r.alter(lambda x: x + 1))
        stats = get_stm_stats()
        for key in (
            "commits",
            "total_commits",
            "total_aborts",
            "avg_latency_ms",
            "p50_latency_ms",
            "p99_latency_ms",
            "latency_avg",
            "latency_p50",
            "latency_p99",
        ):
            self.assertIn(key, stats)
            self.assertIsInstance(stats[key], (int, float))

    def test_readonly_transaction_does_not_bump_clock_at_commit(self) -> None:
        r = Ref(42)
        coord = TransactionCoordinator()

        with transaction() as tx:
            clock_after_start = coord.get_logical_time()
            self.assertEqual(r.deref(), 42)
            _ = tx

        # Commit of read-only tx should not advance global logical clock
        self.assertEqual(coord.get_logical_time(), clock_after_start)


if __name__ == "__main__":
    unittest.main()
