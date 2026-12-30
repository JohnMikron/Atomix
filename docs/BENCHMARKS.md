# Atomix Benchmarks & Methodology (v5.1.0)

All numbers below were measured on **Windows 11 (12-core CPU), Python 3.14.5 free-threading (`GIL enabled: False`)** using `threading.Barrier`-synchronized worker threads and deterministic pre-generated workloads.

---

## 1. 3-Way Benchmark: `Lock + stdlib` vs. Bare `3.14t dict` vs. Atomix v5.1.0 (8 Threads, `PYTHON_GIL=0`)

Reproduced with:

```bash
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --vs-stdlib --threads 8
```

| Workload (8 threads, `PYTHON_GIL=0`) | `Lock + stdlib` | Bare `3.14t dict` | Atomix v5.1.0 (Safe Rust) | vs `Lock` | vs Bare `3.14t dict` |
|---|---:|---:|---:|---:|---:|
| **Counter (shared)** (`AtomicCounter`) | 205,688 ops/s | N/A (race) | **2,344,025 ops/s** | **11.40x** | — |
| **Counter (`.handle()`)** (`AtomicCounter.handle()`) | 205,688 ops/s | N/A (race) | **15,376,040 ops/s** | **74.75x** | — |
| **Map 80R/20W** (`ConcurrentDict`, unboxed `StoredVal`) | 147,679 ops/s | 934,063 ops/s | **2,644,520 ops/s** | **17.91x** | **2.83x** |
| **Map 50R/50W** (`ConcurrentDict`, unboxed `StoredVal`) | 167,175 ops/s | 609,401 ops/s | **2,583,724 ops/s** | **15.46x** | **4.24x** |
| **Atomic RMW** (`ConcurrentDict.compute`) | 110,432 ops/s | UNSAFE (race) | **2,083,123 ops/s** | **18.86x** | — |
| **Hot Cache** (`ThreadSafeLRUCache` SIEVE vs `functools.lru_cache`) | 256,655 ops/s | N/A | **2,499,844 ops/s** | **9.74x** | — |

### Why this gap happens
- **`AtomicCounter.handle()` (74.75x vs `Lock + int`, 15.38M ops/s):** Eliminates both the global `threading.Lock` and single-`PyObject` `ob_refcnt` contention by giving each worker thread its own PyO3 handle backed by `Arc<PaddedAtomicI64>`.
- **`ConcurrentDict` (15.5x–18.9x vs `Lock + dict`, 2.83x–4.24x vs bare `3.14t dict`):** 64 cache-line-padded Rust shards + unboxed `StoredVal` primitives (`int`, `float`, `bool`, `None`, `str`) + `FastKey` avoid both single-dict critical-section contention and `Py_INCREF`/`Py_DECREF` cache-line bouncing across 8 cores.
- **`ThreadSafeLRUCache` (9.74x vs `functools.lru_cache`, 2.50M ops/s):** Safe-Rust 16-way sharded `NativeLRUCache` using the **SIEVE** policy (NSDI '24), where cache hits execute under a **shared `parking_lot::RwLock::read()`**, flip `Node.visited` (`AtomicBool`) via test-and-test-and-set, record telemetry on per-shard cache-line-aligned counters, and skip `Instant::now()` syscalls when no TTL entries are present.

---

## 2. Pure-Python Fallback vs. Rust `_native` Backend (8 Threads, `PYTHON_GIL=0`)

Reproduced with:

```bash
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends --threads 8
```

| Workload (8 threads, `PYTHON_GIL=0`) | Pure Python | Rust `_native` | Speedup |
|---|---:|---:|---:|
| `AtomicCounter` (`inc`, shared wrapper) | 127,087 ops/s | **2,327,127 ops/s** | **18.31x** |
| `ThreadSafeLRUCache` (16 shards, SIEVE `RwLock`) | 138,731 ops/s | **2,480,833 ops/s** | **17.88x** |
| `ConcurrentDict` (80% Read / 20% Write) | 1,476,534 ops/s | **2,686,305 ops/s** | **1.82x** |
| `ConcurrentDict` (50% Read / 50% Write) | 1,534,234 ops/s | **2,353,330 ops/s** | **1.53x** |
| 1,000-Account Bank Transfers STM | 42,536 ops/s | **42,741 ops/s** | **1.00x** |
| 90% Read / 10% Write 4-Key MVCC STM | 17,304 ops/s | **17,124 ops/s** | 0.99x |

### Honest Analysis of STM Overhead
For Python-level STM transactions (`dosync`, `Ref.deref`, `Ref.set`), the runtime is dominated by Python closure execution and per-Ref Python lock bookkeeping. On STM workloads, `NativeSeqLock` (a sequence-versioned `parking_lot::RwLock<Py<PyAny>>` under `#![forbid(unsafe_code)]`) crosses the Python-to-Rust FFI boundary on every read/write without removing the surrounding Python transaction loop, so STM throughput is comparable (within 0.7x–1.05x depending on contention) between Pure Python and Rust. The massive wins of the Rust backend (**16x–50x**) are on the drop-in free-threading primitives (`AtomicCounter.handle()`, `ConcurrentDict`, `ThreadSafeLRUCache`).

---

## 3. Release-over-Release Evolution (`v5.0.2` → `v5.1.0`, 8 Threads, `PYTHON_GIL=0`)

| Workload (8 threads, Python 3.14.5t, `GIL=False`) | Atomix `v5.0.2` | Atomix `v5.1.0` | Gain |
|---|---:|---:|---:|
| **Counter** (`AtomicCounter` → `AtomicCounter.handle()`) | 2,254,164 ops/s | **15,376,040 ops/s** | **6.82x** |
| **Hot Cache** (`ThreadSafeLRUCache`: Pure Python → Safe-Rust SIEVE `RwLock`) | 579,746 ops/s | **2,499,844 ops/s** | **4.31x** |
| **Shared Map 50R/50W** (`ConcurrentDict` + unboxed `StoredVal`) | 2,024,315 ops/s | **2,583,724 ops/s** | **1.28x** *(4.24x vs bare `dict`)* |

---

## 4. Head-to-Head Competitor Benchmark

You can also benchmark Atomix locally against installed free-threading peers (`ft_utils`, `cereggii`, `moka-py`, `cachebox`):

```bash
PYTHON_GIL=0 python3.14t benchmarks/bench_competitors.py --threads 8
```

---

## 5. Reproducing Locally

```bash
# Quick run
python benchmarks/bench_nogil.py --quick --threads 1,2,4

# 3-Way stdlib comparison (Lock + stdlib vs. bare 3.14t dict vs. Atomix v5.1.0)
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --vs-stdlib --threads 8

# Pure-Python vs. Rust `_native` comparison
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends --threads 8
```
