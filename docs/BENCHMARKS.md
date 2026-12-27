# Atomix Benchmarks & Methodology (v5.0.2)

All numbers in Tables 1 and 2 below were measured in a **single unified run** of:

```bash
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends --threads 8
```

on **Windows 11 (12-core CPU), Python 3.14.5 free-threading (`GIL enabled: False`)** using `threading.Barrier`-synchronized worker threads and deterministic pre-generated workloads.

---

## 1. Atomix v5.0.2 vs. Python Standard Library (8 Threads, `PYTHON_GIL=0`)

Comparing standard single-lock Python baselines against Atomix v5.0.2 (`rust` backend loaded, `extension_gil_used = False`):

| Workload (8 threads, `PYTHON_GIL=0`) | Python stdlib Baseline | Atomix v5.0.2 | Speedup |
|---|---:|---:|---:|
| **Shared Counter** (`threading.Lock` + `int` vs `AtomicCounter`) | 190,433 ops/s | **2,254,164 ops/s** | **11.84x** |
| **Shared Map 80R/20W** (`threading.Lock` + `dict` vs `ConcurrentDict`) | 195,303 ops/s | **2,671,206 ops/s** | **13.68x** |
| **Shared Map 50R/50W** (`threading.Lock` + `dict` vs `ConcurrentDict`) | 145,636 ops/s | **2,024,315 ops/s** | **13.90x** |
| **Hot LRU Cache** (`functools.lru_cache` vs `ThreadSafeLRUCache`, 16 shards) | 364,124 ops/s | **579,746 ops/s** | **1.59x** |

### Why this gap happens
Under free-threaded Python (`3.13t`/`3.14t`), a single `threading.Lock` (or `functools.lru_cache`'s single global lock) serializes all 8 cores onto one cache line. `AtomicCounter` executes a single hardware atomic instruction, `ConcurrentDict` partitions across 64 cache-line-padded Rust shards, and `ThreadSafeLRUCache` partitions across 16 independent shards while also providing TTL and per-key singleflight coalescing.

---

## 2. Pure-Python Fallback vs. Rust `_native` Backend (Same Unified Run, 8 Threads)

Comparing Atomix with `ATOMIX_DISABLE_NATIVE=1` (Pure Python) vs. `ATOMIX_DISABLE_NATIVE=0` (Rust `_native`):

| Workload (8 threads, `PYTHON_GIL=0`) | Pure Python | Rust `_native` | Speedup |
|---|---:|---:|---:|
| `AtomicCounter` (`inc`) | 148,463 ops/s | **2,254,164 ops/s** | **15.18x** |
| `ConcurrentDict` (80% Read / 20% Write) | 1,615,153 ops/s | **2,671,206 ops/s** | **1.65x** |
| `ConcurrentDict` (50% Read / 50% Write) | 1,004,700 ops/s | **2,024,315 ops/s** | **2.01x** |
| `ThreadSafeLRUCache` (16 shards, Rust atomic telemetry) | 145,061 ops/s | **579,746 ops/s** | **4.00x** |
| 1,000-Account Bank Transfers STM | 41,144 ops/s | **43,541 ops/s** | **1.06x** |
| 90% Read / 10% Write 4-Key MVCC STM | 16,938 ops/s | **17,786 ops/s** | **1.05x** |

### Honest Analysis of STM Overhead
For STM transactions, most of the per-operation time is spent executing the user's Python transaction closure (`dosync`, `Ref.deref`, `Ref.set`). That is why STM scales ~3x from GIL to 8-thread No-GIL, while the Rust clock/SeqLock speedup on STM is modest (~5–6%) compared to the massive **11.8x–13.9x** speedup of the drop-in primitives against stdlib locks.

---

## 3. Single-Thread Persistent & Transient Collections (10,000 Ops)

| Structure / Operation | Throughput | Elapsed |
|---|---:|---:|
| `TransientVector.conj` + `persistent()` | **3,295,870 ops/s** | 3.03 ms |
| `PersistentVector.conj` | **976,849 ops/s** | 10.24 ms |
| `TransientHashMap.assoc` + `persistent()` | **226,848 ops/s** | 44.08 ms |

---

## 4. Reproducing Locally

```bash
# Quick run
python benchmarks/bench_nogil.py --quick --threads 1,2,4

# Full Pure-Python vs. Rust `_native` + stdlib comparison on free-threaded Python
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends --threads 8
```
