# Atomix v5.0 Benchmarks

This directory contains reproducible benchmarks for Atomix v5.0 under both standard Python (`3.13`/`3.14`) and free-threaded Python (`3.13t`/`3.14t`, `PYTHON_GIL=0`), comparing Pure Python vs. the optional Rust `_native` backend.

## How to Run

1. **Primary Free-Threading & Backend Comparison Suite (Recommended):**
   ```bash
   # Quick run (1, 2, 4, 8 threads)
   python benchmarks/bench_nogil.py --quick --threads 1,2,4,8

   # Side-by-side Pure Python vs Rust `_native` comparison on 3.14t
   PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends --json-out bench_v5.json
   ```
   Measures:
   - 1,000-account atomic bank transfers (STM vs. ordered per-account locks vs. global lock)
   - 90% Read / 10% Write 4-key consistent state (MVCC STM vs. RWLock vs. global lock)
   - `ConcurrentDict` vs. `dict + threading.Lock` (80/20 and 50/50 mixes)
   - `AtomicCounter` vs. locked `int` counter
   - `PersistentVector` / `TransientVector` and `PersistentHashMap` / `TransientHashMap` scaling

2. **Legacy STM Microbenchmarks:**
   ```bash
   python benchmarks/compare_locks_vs_stm.py
   python benchmarks/benchmark_stm.py
   ```

## Understanding the Results Honestly

- **Drop-In Primitives (`AtomicCounter`, `ConcurrentDict`)**: Under free-threaded `python3.14t` (`PYTHON_GIL=0`) with the Rust `_native` backend, `AtomicCounter` achieves **~15x** higher throughput than a lock-guarded counter at 8 threads (~2.26M vs ~146k ops/s), and `ConcurrentDict` reaches **~1.9M ops/s**.
- **STM Overhead vs. Correctness**: Software Transactional Memory tracks read sets, write sets, MVCC versions, and retry/rollback logs. Hand-crafted ordered `threading.Lock`s will always beat Python-level STM on raw ops/sec for simple 2-object updates. Use STM when you want **deadlock-free composability, consistent multi-key snapshots, savepoints, and automatic rollback** across complex in-memory invariants.
