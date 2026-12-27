# Atomix Benchmarks & Methodology (v5.0.1)

All benchmarks below were measured on **Windows 11 (12-core CPU), Python 3.14.5 free-threading (`GIL enabled: False`)** using `threading.Barrier`-synchronized worker threads and pre-generated deterministic workloads.

---

## 1. Atomix v5.0.1 vs. Python Standard Library (8 Threads, `PYTHON_GIL=0`)

Comparing standard single-lock Python baselines against Atomix v5.0.1 (`rust` backend loaded, `gil_used = False`):

| Workload (8 threads, `PYTHON_GIL=0`) | Python stdlib Baseline | Atomix v5.0.1 | Speedup |
|---|---:|---:|---:|
| **Shared Counter** (`threading.Lock` + `int` vs `AtomicCounter`) | 167,573 ops/s | **2,295,397 ops/s** | **13.70x** |
| **Shared Map 80R/20W** (`threading.Lock` + `dict` vs `ConcurrentDict`) | 137,210 ops/s | **2,111,558 ops/s** | **15.39x** |
| **Shared Map 50R/50W** (`threading.Lock` + `dict` vs `ConcurrentDict`) | 139,593 ops/s | **2,396,013 ops/s** | **17.16x** |
| **Hot LRU Cache** (`functools.lru_cache` vs `ThreadSafeLRUCache`, 16 shards) | 286,566 ops/s | **595,470 ops/s** | **2.08x** |

### Why this gap happens
Under free-threaded Python (`3.13t`/`3.14t`), a single `threading.Lock` (or `functools.lru_cache`'s single global lock) serializes all 8 cores onto one cache line. `AtomicCounter` executes a single hardware atomic instruction, `ConcurrentDict` partitions across 64 cache-line-padded Rust shards, and `ThreadSafeLRUCache` partitions across 16 independent shards while also providing TTL and per-key singleflight coalescing.

---

## 2. Pure-Python Fallback vs. Rust `_native` Backend (8 Threads, `PYTHON_GIL=0`)

Comparing Atomix with `ATOMIX_DISABLE_NATIVE=1` (Pure Python) vs. `ATOMIX_DISABLE_NATIVE=0` (Rust `_native`):

| Workload (8 threads, `PYTHON_GIL=0`) | Pure Python | Rust `_native` | Speedup |
|---|---:|---:|---:|
| `AtomicCounter` (`inc`) | 146,507 ops/s | **2,263,276 ops/s** | **15.45x** |
| `ConcurrentDict` (80% Read / 20% Write) | 1,377,344 ops/s | **1,905,315 ops/s** | **1.38x** |
| `ConcurrentDict` (50% Read / 50% Write) | 1,543,853 ops/s | **1,728,213 ops/s** | **1.12x** |
| 1,000-Account Bank Transfers STM | 37,413 ops/s | **39,039 ops/s** | **1.04x** |
| 90% Read / 10% Write 4-Key MVCC STM | 28,511 ops/s | **28,547 ops/s** | **1.00x** |

### Honest Analysis of STM Overhead
For STM transactions, most of the per-operation time is spent executing the user's Python transaction closure (`dosync`, `Ref.deref`, `Ref.set`). That is why STM scales ~3x from GIL to 8-thread No-GIL (~13.5k -> ~39k ops/s), while the Rust clock/SeqLock speedup on STM is modest (~4%) compared to the massive **13.7x–17.2x** speedup of the drop-in primitives against stdlib locks.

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
# Quick pure-Python run
python benchmarks/bench_nogil.py --quick --threads 1,2,4

# Full Pure-Python vs. Rust `_native` comparison on free-threaded Python
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends --json-out bench_v5.json
```
