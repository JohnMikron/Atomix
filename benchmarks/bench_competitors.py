#!/usr/bin/env python3
"""
Atomix v5.1.1 — Head-to-Head Competitor Benchmark Suite (Python 3.13t / 3.14t)
==============================================================================

Automatically benchmarks Atomix against any installed free-threading libraries:
  - `ft_utils` (Meta C11 free-threading utilities)
  - `cereggii` (CPython community AtomicDict / AtomicInt64 + Handle)
  - `moka_py` / `cachebox` (Rust caches)

Uses 1 warmup round + 3-round median with zero list-comprehension allocation bias.

Install optional competitors to compare locally:
    pip install ft_utils cereggii moka-py cachebox
    PYTHON_GIL=0 python3.14t benchmarks/bench_competitors.py --threads 8
"""

from __future__ import annotations

import argparse
import functools
import random
import statistics
import subprocess
import sys
import threading
import time
from typing import Any, Callable

from atomix_stm import (
    AtomicCounter,
    ConcurrentDict,
    ThreadSafeLRUCache,
    get_backend_info,
)


def _run_mt_once(
    n_threads: int, fn_factory: Callable[[int], Callable[[], int]]
) -> float:
    barrier = threading.Barrier(n_threads)
    t0 = [0.0]
    counts = [0] * n_threads

    def _worker(tid: int) -> None:
        fn = fn_factory(tid)
        barrier.wait()
        if tid == 0:
            t0[0] = time.perf_counter()
        counts[tid] = fn()

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - t0[0]
    return sum(counts) / elapsed


def _run_mt(
    n_threads: int,
    fn_factory: Callable[[int], Callable[[], int]],
    rounds: int = 3,
) -> float:
    # 1 warmup round followed by `rounds` measured runs; report median.
    _run_mt_once(n_threads, fn_factory)
    samples = [_run_mt_once(n_threads, fn_factory) for _ in range(rounds)]
    return statistics.median(samples)


def bench_counters(n_threads: int, ops: int) -> list[tuple[str, float]]:
    rows: list[tuple[str, float]] = []

    ac = AtomicCounter(0)

    def _shared_worker(_: int) -> Callable[[], int]:
        def _run() -> int:
            for _ in range(ops):
                ac.inc(1)
            return ops

        return _run

    rows.append(("Atomix AtomicCounter (shared)", _run_mt(n_threads, _shared_worker)))

    ac_h = AtomicCounter(0)

    def _handle_worker(_: int) -> Callable[[], int]:
        h = ac_h.handle()

        def _run() -> int:
            for _ in range(ops):
                h.inc(1)
            return ops

        return _run

    rows.append(("Atomix AtomicCounter.handle()", _run_mt(n_threads, _handle_worker)))

    try:
        import ft_utils  # type: ignore[import-not-found]

        ft_c = ft_utils.AtomicInt64(0)

        def _ft_w(_: int) -> Callable[[], int]:
            def _run() -> int:
                for _ in range(ops):
                    ft_c.incr()
                return ops

            return _run

        rows.append(("ft_utils.AtomicInt64", _run_mt(n_threads, _ft_w)))
    except Exception:
        rows.append(("ft_utils.AtomicInt64 (not installed)", 0.0))

    try:
        import cereggii  # type: ignore[import-not-found]

        cg_c = cereggii.AtomicInt64(0)

        def _cg_w(_: int) -> Callable[[], int]:
            h = cg_c.get_handle()

            def _run() -> int:
                for _ in range(ops):
                    h.increment_and_get()
                return ops

            return _run

        rows.append(("cereggii.AtomicInt64 (Handle)", _run_mt(n_threads, _cg_w)))
    except Exception:
        rows.append(("cereggii.AtomicInt64 (not installed)", 0.0))

    return rows


def bench_maps(n_threads: int, ops: int, write_pct: int) -> list[tuple[str, float]]:
    rows: list[tuple[str, float]] = []
    keys = [f"k_{i}" for i in range(4096)]
    plans = [
        [
            (keys[rng.randrange(4096)], rng.randrange(100) < write_pct)
            for _ in range(ops)
        ]
        for rng in (random.Random(5000 + t) for t in range(n_threads))
    ]

    # Bare 3.14t dict
    bare = {k: i for i, k in enumerate(keys)}

    def _bare_w(tid: int) -> Callable[[], int]:
        p = plans[tid]

        def _run() -> int:
            for k, is_w in p:
                if is_w:
                    bare[k] = tid
                else:
                    _ = bare.get(k)
            return len(p)

        return _run

    rows.append(("Bare Python 3.14t dict", _run_mt(n_threads, _bare_w)))

    # Atomix ConcurrentDict
    cd = ConcurrentDict({k: i for i, k in enumerate(keys)}, num_shards=64)

    def _cd_w(tid: int) -> Callable[[], int]:
        p = plans[tid]

        def _run() -> int:
            for k, is_w in p:
                if is_w:
                    cd[k] = tid
                else:
                    _ = cd.get(k)
            return len(p)

        return _run

    rows.append(("Atomix ConcurrentDict (Rust)", _run_mt(n_threads, _cd_w)))

    try:
        import ft_utils  # type: ignore[import-not-found]

        ft_d = ft_utils.ConcurrentDict()
        for i, k in enumerate(keys):
            ft_d[k] = i
        ft_has_get = hasattr(ft_d, "get")

        def _ft_dw(tid: int) -> Callable[[], int]:
            p = plans[tid]

            def _run() -> int:
                for k, is_w in p:
                    if is_w:
                        ft_d[k] = tid
                    elif ft_has_get:
                        _ = ft_d.get(k)
                    else:
                        _ = ft_d[k]
                return len(p)

            return _run

        rows.append(("ft_utils.ConcurrentDict", _run_mt(n_threads, _ft_dw)))
    except Exception:
        rows.append(("ft_utils.ConcurrentDict (not installed)", 0.0))

    try:
        import cereggii  # type: ignore[import-not-found]

        probe = subprocess.run(
            [
                sys.executable,
                "-c",
                "import cereggii; d = cereggii.AtomicDict({'k': 1}); assert d['k'] == 1",
            ],
            capture_output=True,
            check=False,
        )
        if probe.returncode != 0:
            code_hex = probe.returncode & 0xFFFFFFFF
            rows.append((f"cereggii.AtomicDict (CPU ISA fault 0x{code_hex:08x})", 0.0))
        else:
            cg_d = cereggii.AtomicDict({k: i for i, k in enumerate(keys)})

            def _cg_dw(tid: int) -> Callable[[], int]:
                p = plans[tid]

                def _run() -> int:
                    for k, is_w in p:
                        if is_w:
                            cg_d[k] = tid
                        else:
                            _ = cg_d.get(k)
                    return len(p)

                return _run

            rows.append(("cereggii.AtomicDict", _run_mt(n_threads, _cg_dw)))
    except Exception:
        rows.append(("cereggii.AtomicDict (not installed)", 0.0))

    return rows


def bench_caches(n_threads: int, ops: int) -> list[tuple[str, float]]:
    rows: list[tuple[str, float]] = []
    plans = [
        [rng.randrange(1500) for _ in range(ops)]
        for rng in (random.Random(9000 + t) for t in range(n_threads))
    ]

    @functools.lru_cache(maxsize=2048)
    def _std_lru(k: int) -> int:
        return k * 2

    for i in range(1500):
        _std_lru(i)

    def _std_w(tid: int) -> Callable[[], int]:
        p = plans[tid]

        def _run() -> int:
            for k in p:
                _ = _std_lru(k)
            return len(p)

        return _run

    rows.append(("stdlib functools.lru_cache", _run_mt(n_threads, _std_w)))

    ac: ThreadSafeLRUCache[int, int] = ThreadSafeLRUCache(
        maxsize=2048, num_shards=16, policy="sieve"
    )
    for i in range(1500):
        ac.put(i, i * 2)

    def _ac_w(tid: int) -> Callable[[], int]:
        p = plans[tid]

        def _run() -> int:
            for k in p:
                _ = ac.get(k)
            return len(p)

        return _run

    rows.append(("Atomix ThreadSafeLRUCache (SIEVE)", _run_mt(n_threads, _ac_w)))

    try:
        import moka_py  # type: ignore[import-not-found]

        mc: Any = moka_py.Moka(2048)
        for i in range(1500):
            mc.set(i, i * 2)

        def _mc_w(tid: int) -> Callable[[], int]:
            p = plans[tid]

            def _run() -> int:
                for k in p:
                    _ = mc.get(k)
                return len(p)

            return _run

        rows.append(("moka-py (Rust Moka)", _run_mt(n_threads, _mc_w)))
    except Exception:
        rows.append(("moka-py (not installed)", 0.0))

    try:
        import cachebox  # type: ignore[import-not-found]

        cb: Any = cachebox.LRUCache(2048)
        for i in range(1500):
            cb[i] = i * 2

        def _cb_w(tid: int) -> Callable[[], int]:
            p = plans[tid]

            def _run() -> int:
                for k in p:
                    _ = cb.get(k)
                return len(p)

            return _run

        rows.append(("cachebox.LRUCache (Rust)", _run_mt(n_threads, _cb_w)))
    except Exception:
        rows.append(("cachebox.LRUCache (not installed)", 0.0))

    return rows


def _print_table(title: str, rows: list[tuple[str, float]]) -> None:
    print(f"\n=== {title} ===")
    print(f"{'Library / Primitive':<42} | {'Throughput (ops/s)':>18}")
    print("-" * 64)
    for name, ops_s in rows:
        val = f"{ops_s:,.0f}" if ops_s > 0 else "N/A"
        print(f"{name:<42} | {val:>18}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Atomix v5.1.1 Competitor Benchmark")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--ops", type=int, default=60_000)
    args = parser.parse_args()

    gil = getattr(sys, "_is_gil_enabled", lambda: True)()
    print(
        f"Python {sys.version.split()[0]} | GIL={gil} | Threads={args.threads} | "
        f"Atomix={get_backend_info()}"
    )
    _print_table(f"Counters ({args.threads}T)", bench_counters(args.threads, args.ops))
    _print_table(
        f"Concurrent Maps 50R/50W ({args.threads}T)",
        bench_maps(args.threads, args.ops, write_pct=50),
    )
    _print_table(f"Hot Caches ({args.threads}T)", bench_caches(args.threads, args.ops))


if __name__ == "__main__":
    main()
