# Atomix Benchmarks & Methodology (v5.1.1)

All numbers below were measured on **Windows 11 (12-core CPU), Python 3.14.5 free-threading (`GIL enabled: False`)** using `threading.Barrier`-synchronized worker threads and deterministic pre-generated workloads.

---

## 1. 3-Way Benchmark: `Lock + stdlib` vs. Bare `3.14t dict` vs. Atomix v5.1.1 (8 Threads, `PYTHON_GIL=0`)

Reproduced with:

```bash
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --vs-stdlib --threads 8
```

| Workload (8 threads, `PYTHON_GIL=0`) | `Lock + stdlib` | Bare `3.14t dict` | Atomix v5.1.1 (Safe Rust) | vs `Lock` | vs Bare `3.14t dict` |
|---|---:|---:|---:|---:|---:|
| **Counter (shared)** (`AtomicCounter`) | 169,108 ops/s | N/A (race) | **5,684,022 ops/s** | **33.61x** | — |
| **Counter (`.handle()`)** (`AtomicCounter.handle()`) | 169,108 ops/s | N/A (race) | **28,684,528 ops/s** | **169.62x** | — |
| **Map 80R/20W** (`ConcurrentDict`, unboxed `StoredVal`) | 165,091 ops/s | 986,004 ops/s | **4,875,615 ops/s** | **29.53x** | **4.94x** |
| **Map 50R/50W** (`ConcurrentDict`, unboxed `StoredVal`) | 164,289 ops/s | 700,501 ops/s | **4,020,159 ops/s** | **24.47x** | **5.74x** |
| **Atomic RMW** (`ConcurrentDict.compute`) | 118,821 ops/s | UNSAFE (race) | **2,301,011 ops/s** | **19.37x** | — |
| **Hot Cache** (`ThreadSafeLRUCache` SIEVE vs `functools.lru_cache`) | 287,155 ops/s | N/A | **5,159,668 ops/s** | **17.97x** | — |

### Why this gap happens
- **`AtomicCounter.handle()` (169.62x vs `Lock + int`, 28.68M ops/s — and `AtomicCounter` shared 33.61x at 5.68M ops/s):** Eliminates the global `threading.Lock`, single-`PyObject` `ob_refcnt` contention (`Arc<PaddedAtomicI64>`), and intermediate Python wrapper frames via direct PyO3 C-method binding.
- **`ConcurrentDict` (19.4x–29.5x vs `Lock + dict`, 4.94x–5.74x vs bare `3.14t dict`):** 64 cache-line-padded Rust shards + unboxed `StoredVal` primitives (`int`, `float`, `bool`, `None`, `str`) + `FastKey` + direct PyO3 C-method binding avoid single-dict critical-section contention, `Py_INCREF`/`Py_DECREF` cache-line bouncing, and intermediate Python wrapper frames across 8 cores.
- **`ThreadSafeLRUCache` (17.97x–19.68x vs `functools.lru_cache`, 5.16M–5.59M ops/s):** Safe-Rust 16-way sharded `NativeLRUCache` using the **SIEVE** policy (NSDI '24), where cache hits execute under a **shared `parking_lot::RwLock::read()`**, flip `Node.visited` (`AtomicBool`) via test-and-test-and-set, record telemetry on per-shard cache-line-aligned counters, call `Instant::now()` lazily only for entries with a TTL, and dispatch directly to the PyO3 C method with zero intermediate Python stack frame.

---

## 2. Pure-Python Fallback vs. Rust `_native` Backend (8 Threads, `PYTHON_GIL=0`)

Reproduced with:

```bash
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends --threads 8
```

| Workload (8 threads, `PYTHON_GIL=0`) | Pure Python | Rust `_native` | Speedup |
|---|---:|---:|---:|
| `AtomicCounter` (`inc`, shared wrapper) | 134,202 ops/s | **5,596,793 ops/s** | **41.70x** |
| `ThreadSafeLRUCache` (16 shards, SIEVE `RwLock`) | 145,166 ops/s | **5,590,626 ops/s** | **38.51x** |
| `ConcurrentDict` (80% Read / 20% Write) | 2,276,454 ops/s | **4,668,349 ops/s** | **2.05x** |
| `ConcurrentDict` (50% Read / 50% Write) | 2,251,977 ops/s | **3,764,777 ops/s** | **1.67x** |
| 1,000-Account Bank Transfers STM | 43,608 ops/s | **46,097 ops/s** | **1.06x** |
| 90% Read / 10% Write 4-Key MVCC STM | 17,759 ops/s | 17,668 ops/s | 0.99x |

### Honest Analysis of STM Overhead
For Python-level STM transactions (`dosync`, `Ref.deref`, `Ref.set`), the runtime is dominated by Python closure execution and per-Ref Python lock bookkeeping. On STM workloads, `NativeSeqLock` (a sequence-versioned `parking_lot::RwLock<Py<PyAny>>` under `#![forbid(unsafe_code)]`) crosses the Python-to-Rust FFI boundary on every read/write without removing the surrounding Python transaction loop, so STM throughput is comparable (within 0.7x–1.05x depending on contention) between Pure Python and Rust. The massive wins of the Rust backend (**16x–50x**) are on the drop-in free-threading primitives (`AtomicCounter.handle()`, `ConcurrentDict`, `ThreadSafeLRUCache`).

---

## 3. Release-over-Release Evolution (`v5.0.2` → `v5.1.0` → `v5.1.1`, 8 Threads, `PYTHON_GIL=0`)

| Workload (8 threads, Python 3.14.5t, `GIL=False`) | Atomix `v5.0.2` | Atomix `v5.1.0` | Atomix `v5.1.1` | Total Gain |
|---|---:|---:|---:|---:|
| **Counter** (`AtomicCounter` → `.handle()` Direct C Dispatch) | 2,254,164 ops/s | 15,376,040 ops/s | **28,684,528 ops/s** | **12.73x** |
| **Hot Cache** (`ThreadSafeLRUCache`: Pure Py → Rust SIEVE → Direct C Dispatch) | 579,746 ops/s | 2,499,844 ops/s | **5,159,668 ops/s** | **8.90x** |
| **Shared Map 80R/20W** (`ConcurrentDict` + unboxed `StoredVal` + Direct C Dispatch) | 2,671,206 ops/s | 2,644,520 ops/s | **4,875,615 ops/s** | **1.83x** *(4.94x vs bare `dict`)* |
| **Shared Map 50R/50W** (`ConcurrentDict` + unboxed `StoredVal` + Direct C Dispatch) | 2,024,315 ops/s | 2,583,724 ops/s | **4,020,159 ops/s** | **1.99x** *(5.74x vs bare `dict`)* |

---

## 4. Head-to-Head Competitor Benchmark (8 Threads, Python 3.14.5t, `GIL=False`)

Measured with 1 warmup round + 3-round median in an isolated Python `3.14.5t` (`GIL=False`) environment:

| Category / Workload (8T, `PYTHON_GIL=0`) | Atomix `v5.1.1` (Safe Rust) | Peer / Baseline | Atomix vs. Peer |
|---|---:|---:|---:|
| **Counter (Handle)** | **`32,149,603 ops/s`** (`AtomicCounter.handle()`) | `5,633,776 ops/s` (`cereggii 1.0.1` `AtomicInt64.get_handle()`) | **5.71x faster** |
| **Counter (Shared)** | **`5,721,881 ops/s`** (`AtomicCounter`) | `188,742 ops/s` (`Lock + int`) | **30.32x faster** |
| **Hot Cache (100% Hit, `maxsize=2048`)** | **`5,749,811 ops/s`** (`ThreadSafeLRUCache` SIEVE) | `5,064,990 ops/s` (`moka-py 0.5.0`) / `812,330 ops/s` (`cachebox 6.2.12`) / `314,217 ops/s` (`functools.lru_cache`) | **1.14x vs `moka-py`**, **7.08x vs `cachebox`**, **18.30x vs stdlib** |
| **Cache Churn (80R/20W, 8,192-key space)** | **`4,811,532 ops/s`** (`ThreadSafeLRUCache` SIEVE) | `3,883,111 ops/s` (`moka-py 0.5.0`) | **1.24x faster** |
| **Map 80R/20W & 50R/50W** | **`4,962,004` / `3,982,844 ops/s`** (`ConcurrentDict`) | `1,042,516` / `729,262 ops/s` (Bare `3.14t dict`) | **4.76x / 5.46x faster** |

> **Single-thread (`1T`) parity:** Even with 1 thread (`--threads 1`), direct PyO3 C-method dispatch reaches **`8,724,938 ops/s`** on `AtomicCounter.handle()` (`8,191,149 ops/s` shared) vs `5,542,101 ops/s` for `cereggii 1.0.1` (**1.57x faster**), and **`3,380,937 ops/s`** on `ThreadSafeLRUCache` (SIEVE) vs `1,918,900 ops/s` for `moka-py 0.5.0` (**1.76x faster**).

> **Portability notes:** On baseline x86-64 CPUs/VMs without AVX2, `cereggii 1.0.1`'s `AtomicDict` emits unguarded AVX2 instructions (`0xC000001D` illegal instruction — safely probed in a child process by `bench_competitors.py`), and `ft_utils 0.2.0` ships sdist-only without prebuilt Windows `cp314t` wheels. Atomix ships portable `gil_used=false` Rust wheels across Linux `x86_64`/`aarch64`, macOS `arm64`, and Windows `amd64`.

```bash
PYTHON_GIL=0 python3.14t benchmarks/bench_competitors.py --threads 8
```

---

## 5. Reproducing Locally

```bash
# Quick run
python benchmarks/bench_nogil.py --quick --threads 1,2,4

# 3-Way stdlib comparison (Lock + stdlib vs. bare 3.14t dict vs. Atomix v5.1.1)
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --vs-stdlib --threads 8

# Pure-Python vs. Rust `_native` comparison
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends --threads 8
```
