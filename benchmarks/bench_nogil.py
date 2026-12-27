#!/usr/bin/env python3
"""
Atomix STM v5.0 — Honest Free-Threading Benchmark Suite (Python 3.13t / 3.14t)
==============================================================================

Run examples:
    python3.13t benchmarks/bench_nogil.py
    PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends
    python benchmarks/bench_nogil.py --quick --json-out results.json
"""

from __future__ import annotations

import argparse
import functools
import json
import os
import platform
import random
import subprocess
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Tuple

import atomix_stm
from atomix_stm import (
    AtomicCounter,
    BACKEND_NAME,
    ConcurrentDict,
    FastPersistentHashMap,
    HAS_NATIVE,
    PersistentHashMap,
    PersistentVector,
    RWLock,
    Ref,
    ThreadSafeLRUCache,
    dosync,
    get_backend_info,
    reset_stm,
)


def _gil_enabled() -> bool:
    fn = getattr(sys, "_is_gil_enabled", None)
    return bool(fn()) if fn is not None else True


def _run_threaded(
    n_threads: int,
    worker_fn: Callable[[int, threading.Barrier], int],
) -> Tuple[float, int]:
    """Run `worker_fn(tid, barrier)` across `n_threads` synchronized by a Barrier."""
    barrier = threading.Barrier(n_threads)
    counts = [0] * n_threads
    errors: List[BaseException] = []

    def _target(tid: int) -> None:
        try:
            counts[tid] = worker_fn(tid, barrier)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_target, args=(i,)) for i in range(n_threads)]
    t0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - t0
    if errors:
        raise errors[0]
    return elapsed, sum(counts)


def _print_header(title: str) -> None:
    print(f"\n{'=' * 78}")
    print(f"  {title}")
    print(f"{'=' * 78}")


def bench_bank_transfers(
    thread_counts: List[int], ops_per_thread: int
) -> Dict[str, Any]:
    """
    Scenario 1: 1,000-Account Bank Transfers (2-Ref Atomic Transfers).
    Compares:
      - Atomix STM (dosync)
      - Ordered Per-Account Locks (hand-written deadlock-free baseline)
      - Single Global threading.Lock (naive baseline)
    Verifies exact conservation of funds after every run.
    """
    _print_header(
        f"1. Multi-Account Bank Transfers (1,000 accounts, {ops_per_thread:,} ops/thread)"
    )
    num_accounts = 1000
    initial_balance = 10_000
    expected_total = num_accounts * initial_balance

    print(
        f"{'Threads':>7} | {'STM ops/s':>12} | {'OrderedLock ops/s':>17} | "
        f"{'GlobalLock ops/s':>16} | {'STM vs Global':>13}"
    )
    print("-" * 78)

    results: Dict[str, Any] = {}

    for nt in thread_counts:
        # Pre-generate deterministic transfer pairs per thread to avoid measuring RNG overhead
        pairs_by_tid: List[List[Tuple[int, int]]] = []
        for tid in range(nt):
            rng = random.Random(10_000 + tid)
            pairs = []
            for _ in range(ops_per_thread):
                a = rng.randrange(num_accounts)
                b = rng.randrange(num_accounts - 1)
                if b >= a:
                    b += 1
                pairs.append((a, b))
            pairs_by_tid.append(pairs)

        # --- A. Atomix STM ---
        reset_stm()
        stm_accounts = [Ref(initial_balance) for _ in range(num_accounts)]

        def _stm_worker(tid: int, barrier: threading.Barrier) -> int:
            local_pairs = pairs_by_tid[tid]
            barrier.wait()
            for a, b in local_pairs:
                ra = stm_accounts[a]
                rb = stm_accounts[b]

                def _xfer() -> None:
                    va = ra.deref()
                    vb = rb.deref()
                    ra.set(va - 1)
                    rb.set(vb + 1)

                dosync(_xfer)
            return len(local_pairs)

        t_stm, ops_stm = _run_threaded(nt, _stm_worker)
        assert sum(r.value for r in stm_accounts) == expected_total, (
            "STM conservation bug!"
        )
        stm_tps = ops_stm / t_stm

        # --- B. Hand-crafted Ordered Per-Account Locks ---
        ord_balances = [initial_balance] * num_accounts
        ord_locks = [threading.Lock() for _ in range(num_accounts)]

        def _ord_worker(tid: int, barrier: threading.Barrier) -> int:
            local_pairs = pairs_by_tid[tid]
            barrier.wait()
            for a, b in local_pairs:
                lo, hi = (a, b) if a < b else (b, a)
                with ord_locks[lo]:
                    with ord_locks[hi]:
                        ord_balances[a] -= 1
                        ord_balances[b] += 1
            return len(local_pairs)

        t_ord, ops_ord = _run_threaded(nt, _ord_worker)
        assert sum(ord_balances) == expected_total
        ord_tps = ops_ord / t_ord

        # --- C. Single Global Lock ---
        glob_balances = [initial_balance] * num_accounts
        glob_lock = threading.Lock()

        def _glob_worker(tid: int, barrier: threading.Barrier) -> int:
            local_pairs = pairs_by_tid[tid]
            barrier.wait()
            for a, b in local_pairs:
                with glob_lock:
                    glob_balances[a] -= 1
                    glob_balances[b] += 1
            return len(local_pairs)

        t_glob, ops_glob = _run_threaded(nt, _glob_worker)
        assert sum(glob_balances) == expected_total
        glob_tps = ops_glob / t_glob

        ratio = stm_tps / glob_tps if glob_tps > 0 else 0.0
        print(
            f"{nt:>7} | {stm_tps:>12,.0f} | {ord_tps:>17,.0f} | "
            f"{glob_tps:>16,.0f} | {ratio:>12.2f}x"
        )
        results[str(nt)] = {
            "stm_ops_s": stm_tps,
            "ordered_lock_ops_s": ord_tps,
            "global_lock_ops_s": glob_tps,
            "stm_vs_global": ratio,
        }

    return results


def bench_read_heavy_mvcc(
    thread_counts: List[int], ops_per_thread: int
) -> Dict[str, Any]:
    """
    Scenario 2: 90% Consistent Multi-Key Reads / 10% Multi-Key Writes.
    Reads 4 related config entries atomically (must observe consistent version).
    Compares Atomix STM MVCC Read-Only Fast Path vs RWLock vs Global Lock.
    """
    _print_header(
        f"2. 90% Reads / 10% Writes Consistent 4-Key State ({ops_per_thread:,} ops/thread)"
    )
    print(
        f"{'Threads':>7} | {'STM MVCC ops/s':>14} | {'RWLock ops/s':>13} | "
        f"{'GlobalLock ops/s':>16} | {'STM Scale vs 1T':>15}"
    )
    print("-" * 78)

    results: Dict[str, Any] = {}
    stm_1t = 0.0

    for nt in thread_counts:
        # --- A. Atomix STM MVCC ---
        reset_stm()
        refs = [Ref(0) for _ in range(4)]

        def _stm_worker(tid: int, barrier: threading.Barrier) -> int:
            barrier.wait()
            for i in range(ops_per_thread):
                if (i + tid) % 10 == 0:

                    def _write() -> None:
                        v = refs[0].deref() + 1
                        for r in refs:
                            r.set(v)

                    dosync(_write)
                else:

                    def _read() -> None:
                        v0 = refs[0].deref()
                        v1 = refs[1].deref()
                        v2 = refs[2].deref()
                        v3 = refs[3].deref()
                        assert v0 == v1 == v2 == v3, "Snapshot inconsistency!"

                    dosync(_read)
            return ops_per_thread

        t_stm, n_stm = _run_threaded(nt, _stm_worker)
        stm_tps = n_stm / t_stm
        if nt == thread_counts[0]:
            stm_1t = stm_tps

        # --- B. RWLock ---
        rw_state = [0, 0, 0, 0]
        rw = RWLock()

        def _rw_worker(tid: int, barrier: threading.Barrier) -> int:
            barrier.wait()
            for i in range(ops_per_thread):
                if (i + tid) % 10 == 0:
                    rw.acquire_write()
                    try:
                        v = rw_state[0] + 1
                        rw_state[0] = rw_state[1] = rw_state[2] = rw_state[3] = v
                    finally:
                        rw.release_write()
                else:
                    rw.acquire_read()
                    try:
                        assert rw_state[0] == rw_state[1] == rw_state[2] == rw_state[3]
                    finally:
                        rw.release_read()
            return ops_per_thread

        t_rw, n_rw = _run_threaded(nt, _rw_worker)
        rw_tps = n_rw / t_rw

        # --- C. Global Lock ---
        gl_state = [0, 0, 0, 0]
        gl = threading.Lock()

        def _gl_worker(tid: int, barrier: threading.Barrier) -> int:
            barrier.wait()
            for i in range(ops_per_thread):
                if (i + tid) % 10 == 0:
                    with gl:
                        v = gl_state[0] + 1
                        gl_state[0] = gl_state[1] = gl_state[2] = gl_state[3] = v
                else:
                    with gl:
                        assert gl_state[0] == gl_state[1] == gl_state[2] == gl_state[3]
            return ops_per_thread

        t_gl, n_gl = _run_threaded(nt, _gl_worker)
        gl_tps = n_gl / t_gl

        scale = stm_tps / stm_1t if stm_1t > 0 else 1.0
        print(
            f"{nt:>7} | {stm_tps:>14,.0f} | {rw_tps:>13,.0f} | "
            f"{gl_tps:>16,.0f} | {scale:>14.2f}x"
        )
        results[str(nt)] = {
            "stm_mvcc_ops_s": stm_tps,
            "rwlock_ops_s": rw_tps,
            "global_lock_ops_s": gl_tps,
            "stm_scale_vs_1t": scale,
        }

    return results


def bench_concurrent_dict(
    thread_counts: List[int], ops_per_thread: int, write_pct: int
) -> Dict[str, Any]:
    """
    Scenario 3: ConcurrentDict vs dict + threading.Lock (80/20 and 50/50 mixes).
    """
    read_pct = 100 - write_pct
    _print_header(
        f"3. ConcurrentDict vs Locked dict ({read_pct}% Read / {write_pct}% Write, "
        f"{ops_per_thread:,} ops/thread, 10k keys)"
    )
    print(
        f"{'Threads':>7} | {'ConcurrentDict ops/s':>20} | {'dict+Lock ops/s':>15} | "
        f"{'Speedup':>9} | {'CD Scale vs 1T':>14}"
    )
    print("-" * 78)

    keyspace = 10_000
    keys = [f"key_{i}" for i in range(keyspace)]
    results: Dict[str, Any] = {}
    cd_1t = 0.0

    for nt in thread_counts:
        patterns: List[List[Tuple[bool, str]]] = []
        for tid in range(nt):
            rng = random.Random(20_000 + tid)
            pat = [
                (rng.randrange(100) < write_pct, keys[rng.randrange(keyspace)])
                for _ in range(ops_per_thread)
            ]
            patterns.append(pat)

        # --- A. ConcurrentDict ---
        cd: ConcurrentDict[str, int] = ConcurrentDict(
            {k: i for i, k in enumerate(keys)}, num_shards=64
        )

        def _cd_worker(tid: int, barrier: threading.Barrier) -> int:
            local = patterns[tid]
            barrier.wait()
            for is_write, k in local:
                if is_write:
                    cd[k] = tid
                else:
                    _ = cd.get(k)
            return len(local)

        t_cd, n_cd = _run_threaded(nt, _cd_worker)
        cd_tps = n_cd / t_cd
        if nt == thread_counts[0]:
            cd_1t = cd_tps

        # --- B. Plain dict + threading.Lock ---
        plain = {k: i for i, k in enumerate(keys)}
        lock = threading.Lock()

        def _dict_worker(tid: int, barrier: threading.Barrier) -> int:
            local = patterns[tid]
            barrier.wait()
            for is_write, k in local:
                if is_write:
                    with lock:
                        plain[k] = tid
                else:
                    with lock:
                        _ = plain.get(k)
            return len(local)

        t_dl, n_dl = _run_threaded(nt, _dict_worker)
        dl_tps = n_dl / t_dl

        speedup = cd_tps / dl_tps if dl_tps > 0 else 0.0
        scale = cd_tps / cd_1t if cd_1t > 0 else 1.0
        print(
            f"{nt:>7} | {cd_tps:>20,.0f} | {dl_tps:>15,.0f} | "
            f"{speedup:>8.2f}x | {scale:>13.2f}x"
        )
        results[str(nt)] = {
            "concurrent_dict_ops_s": cd_tps,
            "locked_dict_ops_s": dl_tps,
            "speedup": speedup,
            "cd_scale_vs_1t": scale,
        }

    return results


def bench_atomic_counter(
    thread_counts: List[int], ops_per_thread: int
) -> Dict[str, Any]:
    """
    Bonus Scenario: AtomicCounter vs Lock-guarded int counter under contention.
    """
    _print_header(f"3b. AtomicCounter vs Lock Counter ({ops_per_thread:,} ops/thread)")
    print(
        f"{'Threads':>7} | {'AtomicCounter ops/s':>19} | {'Lock int ops/s':>15} | {'Speedup':>9}"
    )
    print("-" * 78)
    results: Dict[str, Any] = {}

    for nt in thread_counts:
        ac = AtomicCounter(0)

        def _ac_worker(tid: int, barrier: threading.Barrier) -> int:
            barrier.wait()
            for _ in range(ops_per_thread):
                ac.inc(1)
            return ops_per_thread

        t_ac, n_ac = _run_threaded(nt, _ac_worker)
        assert ac.get() == nt * ops_per_thread
        ac_tps = n_ac / t_ac

        val = [0]
        lk = threading.Lock()

        def _lk_worker(tid: int, barrier: threading.Barrier) -> int:
            barrier.wait()
            for _ in range(ops_per_thread):
                with lk:
                    val[0] += 1
            return ops_per_thread

        t_lk, n_lk = _run_threaded(nt, _lk_worker)
        assert val[0] == nt * ops_per_thread
        lk_tps = n_lk / t_lk

        sp = ac_tps / lk_tps if lk_tps > 0 else 0.0
        print(f"{nt:>7} | {ac_tps:>19,.0f} | {lk_tps:>15,.0f} | {sp:>8.2f}x")
        results[str(nt)] = {
            "atomic_counter_ops_s": ac_tps,
            "lock_int_ops_s": lk_tps,
            "speedup": sp,
        }
    return results


def bench_lru_cache(thread_counts: List[int], ops_per_thread: int) -> Dict[str, Any]:
    """
    Scenario 3c: ThreadSafeLRUCache (16 shards) vs functools.lru_cache under contention.
    """
    _print_header(
        f"3c. ThreadSafeLRUCache vs functools.lru_cache ({ops_per_thread:,} ops/thread, 2,048 maxsize)"
    )
    print(
        f"{'Threads':>7} | {'ThreadSafeLRU ops/s':>19} | {'functools.lru ops/s':>19} | {'Speedup':>9}"
    )
    print("-" * 78)
    results: Dict[str, Any] = {}

    for nt in thread_counts:
        plans: List[List[int]] = []
        for tid in range(nt):
            rng = random.Random(30_000 + tid)
            plans.append([rng.randrange(1500) for _ in range(ops_per_thread)])

        @functools.lru_cache(maxsize=2048)
        def _std_lru(k: int) -> int:
            return k * 2

        for i in range(1500):
            _std_lru(i)

        def _std_worker(tid: int, barrier: threading.Barrier) -> int:
            local = plans[tid]
            barrier.wait()
            for k in local:
                _ = _std_lru(k)
            return len(local)

        t_std, n_std = _run_threaded(nt, _std_worker)
        std_tps = n_std / t_std

        ts_lru: ThreadSafeLRUCache[int, int] = ThreadSafeLRUCache(
            maxsize=2048, num_shards=16
        )
        for i in range(1500):
            ts_lru.put(i, i * 2)

        def _ts_worker(tid: int, barrier: threading.Barrier) -> int:
            local = plans[tid]
            barrier.wait()
            for k in local:
                v = ts_lru.get(k)
                if v is None:
                    ts_lru.put(k, k * 2)
            return len(local)

        t_ts, n_ts = _run_threaded(nt, _ts_worker)
        ts_tps = n_ts / t_ts

        speedup = ts_tps / std_tps if std_tps > 0 else 0.0
        print(f"{nt:>7} | {ts_tps:>19,.0f} | {std_tps:>19,.0f} | {speedup:>8.2f}x")
        results[str(nt)] = {
            "threadsafe_lru_ops_s": ts_tps,
            "functools_lru_ops_s": std_tps,
            "speedup": speedup,
        }

    return results


def bench_persistent_structures(sizes: List[int]) -> Dict[str, Any]:
    """
    Scenario 4: PersistentVector / TransientVector & PersistentHashMap / TransientHashMap
    scaling at 10,000 and 100,000 operations vs Python list/dict baseline.
    """
    _print_header("4. Persistent & Transient Collections Scaling (10k & 100k ops)")
    print(
        f"{'Structure':<30} | {'N':>8} | {'Elapsed (ms)':>12} | {'Throughput (ops/s)':>18}"
    )
    print("-" * 78)

    results: Dict[str, Any] = {}
    for n in sizes:
        res_n: Dict[str, float] = {}

        # Python list baseline
        t0 = time.perf_counter()
        lst = []
        for i in range(n):
            lst.append(i)
        dt = time.perf_counter() - t0
        res_n["python_list_ops_s"] = n / dt
        print(
            f"{'Python list.append':<30} | {n:>8,} | {dt * 1000:>12.2f} | {n / dt:>18,.0f}"
        )

        # PersistentVector step-by-step conj
        t0 = time.perf_counter()
        pv: PersistentVector[int] = PersistentVector.empty()
        for i in range(n):
            pv = pv.conj(i)
        dt = time.perf_counter() - t0
        assert len(pv) == n
        res_n["persistent_vector_ops_s"] = n / dt
        print(
            f"{'PersistentVector.conj':<30} | {n:>8,} | {dt * 1000:>12.2f} | {n / dt:>18,.0f}"
        )

        # TransientVector batch conj + persistent()
        t0 = time.perf_counter()
        tv = PersistentVector.empty().as_transient()
        for i in range(n):
            tv.conj(i)
        pv2 = tv.persistent()
        dt = time.perf_counter() - t0
        assert len(pv2) == n
        res_n["transient_vector_ops_s"] = n / dt
        print(
            f"{'TransientVector.conj+freeze':<30} | {n:>8,} | {dt * 1000:>12.2f} | {n / dt:>18,.0f}"
        )

        # Python dict baseline
        keys = [f"k{i}" for i in range(n)]
        t0 = time.perf_counter()
        d: Dict[str, int] = {}
        for i, k in enumerate(keys):
            d[k] = i
        dt = time.perf_counter() - t0
        res_n["python_dict_ops_s"] = n / dt
        print(
            f"{'Python dict[k] = v':<30} | {n:>8,} | {dt * 1000:>12.2f} | {n / dt:>18,.0f}"
        )

        # PersistentHashMap step-by-step assoc
        t0 = time.perf_counter()
        pm: PersistentHashMap[str, int] = PersistentHashMap()
        for i, k in enumerate(keys):
            pm = pm.assoc(k, i)
        dt = time.perf_counter() - t0
        assert len(pm) == n
        res_n["persistent_hashmap_ops_s"] = n / dt
        print(
            f"{'PersistentHashMap.assoc':<30} | {n:>8,} | {dt * 1000:>12.2f} | {n / dt:>18,.0f}"
        )

        # TransientHashMap batch assoc + persistent()
        t0 = time.perf_counter()
        tm = PersistentHashMap().as_transient()
        for i, k in enumerate(keys):
            tm.assoc(k, i)
        pm2 = tm.persistent()
        dt = time.perf_counter() - t0
        assert len(pm2) == n
        res_n["transient_hashmap_ops_s"] = n / dt
        print(
            f"{'TransientHashMap.assoc+freeze':<30} | {n:>8,} | {dt * 1000:>12.2f} | {n / dt:>18,.0f}"
        )

        # FastPersistentHashMap (Rust NativePersistentHashMap when available)
        if HAS_NATIVE:
            t0 = time.perf_counter()
            fm = FastPersistentHashMap()
            for i, k in enumerate(keys):
                fm = fm.assoc(k, i)
            dt = time.perf_counter() - t0
            assert len(fm) == n
            res_n["native_hamt_ops_s"] = n / dt
            print(
                f"{'NativePersistentHashMap.assoc':<30} | {n:>8,} | {dt * 1000:>12.2f} | {n / dt:>18,.0f}"
            )

        results[str(n)] = res_n
        print("-" * 78)

    return results


def run_backend_comparison(thread_counts: List[int], quick: bool) -> None:
    """
    Scenario 5: Direct side-by-side Pure-Python vs Rust `_native` comparison
    via isolated subprocesses using ATOMIX_DISABLE_NATIVE=1 vs 0.
    """
    _print_header("5. Pure-Python vs Rust `_native` Backend Side-by-Side Comparison")
    if not HAS_NATIVE:
        print(
            "  [INFO] Rust `_native` extension is not compiled in this environment.\n"
            "  Build it with:\n"
            "      maturin develop --release\n"
            "  Then re-run with:\n"
            "      python benchmarks/bench_nogil.py --compare-backends"
        )
        return

    script = os.path.abspath(__file__)
    outputs: Dict[str, Dict[str, Any]] = {}
    for label, disable in (("python", "1"), ("rust", "0")):
        env = dict(os.environ)
        env["ATOMIX_DISABLE_NATIVE"] = disable
        cmd = [
            sys.executable,
            script,
            "--threads",
            ",".join(str(t) for t in thread_counts),
            "--json-stdout",
        ]
        if quick:
            cmd.append("--quick")
        proc = subprocess.run(cmd, env=env, capture_output=True, text=True, check=True)
        outputs[label] = json.loads(proc.stdout)

    py_res = outputs["python"]
    rs_res = outputs["rust"]

    print(
        f"{'Workload (max threads)':<38} | {'Pure Python':>14} | {'Rust _native':>14} | {'Speedup':>9}"
    )
    print("-" * 78)
    max_t = str(max(thread_counts))
    rows = [
        (
            "Bank Transfer STM (ops/s)",
            py_res["bank"][max_t]["stm_ops_s"],
            rs_res["bank"][max_t]["stm_ops_s"],
        ),
        (
            "90R/10W MVCC STM (ops/s)",
            py_res["mvcc_90_10"][max_t]["stm_mvcc_ops_s"],
            rs_res["mvcc_90_10"][max_t]["stm_mvcc_ops_s"],
        ),
        (
            "ConcurrentDict 80/20 (ops/s)",
            py_res["cdict_80_20"][max_t]["concurrent_dict_ops_s"],
            rs_res["cdict_80_20"][max_t]["concurrent_dict_ops_s"],
        ),
        (
            "ConcurrentDict 50/50 (ops/s)",
            py_res["cdict_50_50"][max_t]["concurrent_dict_ops_s"],
            rs_res["cdict_50_50"][max_t]["concurrent_dict_ops_s"],
        ),
        (
            "AtomicCounter (ops/s)",
            py_res["atomic_counter"][max_t]["atomic_counter_ops_s"],
            rs_res["atomic_counter"][max_t]["atomic_counter_ops_s"],
        ),
        (
            "ThreadSafeLRUCache (ops/s)",
            py_res["lru_cache"][max_t]["threadsafe_lru_ops_s"],
            rs_res["lru_cache"][max_t]["threadsafe_lru_ops_s"],
        ),
    ]
    for name, pv, rv in rows:
        sp = rv / pv if pv > 0 else 0.0
        print(f"{name:<38} | {pv:>14,.0f} | {rv:>14,.0f} | {sp:>8.2f}x")

    _print_header(f"6. Atomix Rust vs. Python stdlib Summary ({max_t} Threads)")
    print(
        f"{'Workload':<38} | {'Python stdlib':>14} | {'Atomix Rust':>14} | {'Speedup':>9}"
    )
    print("-" * 78)
    std_rows = [
        (
            "AtomicCounter vs Lock+int",
            rs_res["atomic_counter"][max_t]["lock_int_ops_s"],
            rs_res["atomic_counter"][max_t]["atomic_counter_ops_s"],
        ),
        (
            "ConcurrentDict 80R/20W vs Lock+dict",
            rs_res["cdict_80_20"][max_t]["locked_dict_ops_s"],
            rs_res["cdict_80_20"][max_t]["concurrent_dict_ops_s"],
        ),
        (
            "ConcurrentDict 50R/50W vs Lock+dict",
            rs_res["cdict_50_50"][max_t]["locked_dict_ops_s"],
            rs_res["cdict_50_50"][max_t]["concurrent_dict_ops_s"],
        ),
        (
            "ThreadSafeLRUCache vs functools.lru",
            rs_res["lru_cache"][max_t]["functools_lru_ops_s"],
            rs_res["lru_cache"][max_t]["threadsafe_lru_ops_s"],
        ),
    ]
    for name, sv, av in std_rows:
        sp = av / sv if sv > 0 else 0.0
        print(f"{name:<38} | {sv:>14,.0f} | {av:>14,.0f} | {sp:>8.2f}x")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Atomix STM v5.0 No-GIL Benchmark Suite"
    )
    parser.add_argument(
        "--threads",
        default="1,2,4,8,16",
        help="Comma-separated thread counts (default: 1,2,4,8,16)",
    )
    parser.add_argument(
        "--quick", action="store_true", help="Run shorter iteration counts"
    )
    parser.add_argument(
        "--compare-backends",
        action="store_true",
        help="Run automated Pure Python vs Rust `_native` comparison",
    )
    parser.add_argument("--json-out", default=None, help="Write JSON report to path")
    parser.add_argument("--json-stdout", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()

    thread_counts = [int(x.strip()) for x in args.threads.split(",") if x.strip()]

    if args.compare_backends:
        run_backend_comparison(thread_counts, args.quick)
        return

    meta = {
        "atomix_version": atomix_stm.__version__,
        "backend": BACKEND_NAME,
        "backend_info": get_backend_info(),
        "python_version": platform.python_version(),
        "gil_enabled": _gil_enabled(),
        "cpu_count": os.cpu_count(),
        "platform": platform.platform(),
    }

    if args.json_stdout:
        orig_stdout = sys.stdout
        sys.stdout = sys.stderr
    else:
        orig_stdout = sys.stdout

    print("Atomix STM v5.0 — Free-Threading Benchmark Suite")
    print(
        f"  Python      : {meta['python_version']} (GIL enabled: {meta['gil_enabled']})"
    )
    print(f"  Backend     : {meta['backend']} (HAS_NATIVE={HAS_NATIVE})")
    print(f"  CPU Cores   : {meta['cpu_count']} ({meta['platform']})")
    if meta["gil_enabled"]:
        print("  [NOTE] GIL is currently ENABLED. For true multi-core scaling run with")
        print(
            "         free-threaded Python (python3.13t / python3.14t / PYTHON_GIL=0)."
        )

    bank_ops = 500 if args.quick else 3_000
    mvcc_ops = 1_000 if args.quick else 5_000
    dict_ops = 5_000 if args.quick else 50_000
    counter_ops = 10_000 if args.quick else 100_000
    lru_ops = 10_000 if args.quick else 60_000
    struct_sizes = [10_000] if args.quick else [10_000, 100_000]

    report: Dict[str, Any] = {"meta": meta}
    report["bank"] = bench_bank_transfers(thread_counts, bank_ops)
    report["mvcc_90_10"] = bench_read_heavy_mvcc(thread_counts, mvcc_ops)
    report["cdict_80_20"] = bench_concurrent_dict(thread_counts, dict_ops, write_pct=20)
    report["cdict_50_50"] = bench_concurrent_dict(thread_counts, dict_ops, write_pct=50)
    report["atomic_counter"] = bench_atomic_counter(thread_counts, counter_ops)
    report["lru_cache"] = bench_lru_cache(thread_counts, lru_ops)
    report["persistent"] = bench_persistent_structures(struct_sizes)

    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print(f"\nBenchmark report saved to {args.json_out}")

    if args.json_stdout:
        sys.stdout = orig_stdout
        print(json.dumps(report))


if __name__ == "__main__":
    main()
