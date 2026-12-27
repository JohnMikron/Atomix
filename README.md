# Atomix v5.0.1

**Free-Threading Concurrency Primitives (`ConcurrentDict`, `AtomicCounter`, Sharded LRU, `asyncio` Bridge) + Deadlock-Free TL2/MVCC Software Transactional Memory for Python 3.13+ / 3.14+ (No-GIL Ready)**

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.13+](https://img.shields.io/badge/python-3.13%20%7C%203.13t%20%7C%203.14%20%7C%203.14t-blue.svg)](https://www.python.org/downloads/)
[![Free Threading](https://img.shields.io/badge/free--threading-gil__used%3Dfalse-brightgreen.svg)](https://peps.python.org/pep-0703/)

Atomix gives Python 3.13t/3.14t developers two layers of concurrency tools in one zero-dependency package (with an optional Rust/PyO3 `gil_used=false` native accelerator and automatic pure-Python fallback):

1. **Drop-In Free-Threading Primitives** for existing codebases migrating to No-GIL: `ConcurrentDict`, `AtomicCounter` / `AtomicInt` / `AtomicBool`, `ThreadSafeLRUCache`, and a non-blocking `asyncio` bridge (`async_dosync`, `AsyncSTMChannel`, `AsyncSTMPromise`).
2. **Composable, Deadlock-Free STM** (Clojure-inspired): `Ref`, `dosync`, `@atomically`, `savepoint()`, deferred post-commit `@io` / `on_commit()`, `Atom`, `STMPromise`, `STMChannel`, `STMQueue`, `STMAgent`, and structural-sharing `PersistentVector` / `PersistentHashMap` + $O(1)$ transients.

---

## Installation

```bash
pip install atomix-stm
```

### Prebuilt Native Wheels (18 Release Files on PyPI)

Every release ships **16 prebuilt Rust/PyO3 native wheels** (`#[pymodule(gil_used = false)]` — never re-enabling the GIL on free-threaded Python), plus a universal pure-Python fallback wheel (`py3-none-any`) and source distribution (`sdist`):

| Platform | Architecture | Python Builds Covered | Wheel Tag |
|---|---|---|---|
| **Linux** (`manylinux_2_28`) | `x86_64` | `3.13`, `3.13t`, `3.14`, `3.14t` | `manylinux_2_28_x86_64` |
| **Linux** (`manylinux_2_28`) | `aarch64` (AWS Graviton / Mac Docker) | `3.13`, `3.13t`, `3.14`, `3.14t` | `manylinux_2_28_aarch64` |
| **macOS** (Apple Silicon) | `arm64` | `3.13`, `3.13t`, `3.14`, `3.14t` | `macosx_11_0_arm64` |
| **Windows** | `amd64` | `3.13`, `3.13t`, `3.14`, `3.14t` | `win_amd64` |
| **Universal Fallback** | Any | `>=3.13` (0 dependencies) | `py3-none-any` + `.tar.gz` |

Check the active backend and runtime GIL state:

```python
from atomix_stm import get_backend_info

print(get_backend_info())
# {'backend': 'rust', 'crate_version': '5.0.1', 'gil_used': False,
#  'extension_gil_used': False, 'runtime_gil_enabled': False,
#  'free_threading_safe': True, 'hardware_atomics': True}
```

Set `ATOMIX_DISABLE_NATIVE=1` to force the pure-Python backend for debugging or A/B benchmarking.

### What Runs in Rust vs. Pure Python (Backend Matrix)

| Primitive / Subsystem | Rust `_native` Backend | Pure-Python Fallback |
|---|---|---|
| `AtomicInt`, `AtomicCounter`, `AtomicBool` | Hardware `AtomicI64` / `AtomicBool` (`AcqRel`/`SeqCst`) | Per-instance `threading.Lock` |
| `ConcurrentDict` | 64-way cache-line padded Rust shards (`parking_lot::RwLock`, out-of-lock `__eq__`/callbacks) | 64-way sharded `threading.Lock` + `dict` |
| `SeqLock`, STM Logical Clock & Tx IDs | `NativeSeqLock` + cache-line padded `AtomicU64` | `threading.Lock` + sequence counter |
| `FastPersistentHashMap` / `FastTransientHashMap` | Rust 32-way bitmap HAMT (`Arc` structural sharing + `Arc::ptr_eq` CAS) | Pure-Python HAMT (`PersistentHashMap`) |
| `ThreadSafeLRUCache` | Pure Python (16-way sharded `OrderedDict` + per-key singleflight + TTL) | Same (uses Rust `AtomicCounter` for telemetry) |
| STM Core (`Ref`, `dosync`, `savepoint`), `asyncio` Bridge, `PersistentVector` | Pure Python (accelerated by Rust clock/SeqLock) | Same |

---

## Quick Start 1 — Drop-In No-GIL Primitives (5 Lines)

Most codebases testing `python3.13t` / `python3.14t` do not want to rewrite everything into transactions on day one. Start with thread-safe drop-ins:

```python
from atomix_stm import ConcurrentDict, AtomicCounter, ThreadSafeLRUCache, REMOVE

# 64-way sharded concurrent map (safe iteration, atomic compute/CAS)
sessions = ConcurrentDict(num_shards=64)
sessions.put_if_absent("user:1", {"hits": 0})
sessions.compute("user:1", lambda cur: {"hits": (cur["hits"] if cur else 0) + 1})
sessions.compute("expired", lambda _: REMOVE)

# Hardware-atomic counter (Rust AtomicI64 when native backend is loaded)
requests = AtomicCounter(0)
requests.inc()

# Sharded LRU cache with optional TTL (no single global lock)
cache = ThreadSafeLRUCache(maxsize=10_000, ttl=60.0, num_shards=16)
value = cache.get_or_compute("profile:42", lambda: {"name": "Ada"})
```

---

## Quick Start 2 — Deadlock-Free Multi-Object Transactions (STM)

When invariants span multiple objects (balances, order books, graph state, multi-key config snapshots), use STM without manual lock ordering:

```python
from atomix_stm import Ref, atomically, io, savepoint, SavepointRollbackException

balance_a = Ref(1000)
balance_b = Ref(500)


@io
def emit_audit_event(amount: int) -> None:
    # Deferred strictly until commit succeeds; never runs twice on retry or abort
    print(f"Committed transfer of {amount}")


@atomically
def transfer(amount: int) -> None:
    if balance_a.value < amount:
        raise ValueError("Insufficient funds")
    balance_a.alter(lambda x: x - amount)
    balance_b.alter(lambda x: x + amount)
    emit_audit_event(amount)


transfer(200)
print(balance_a.value, balance_b.value)  # 800 700
```

---

## Quick Start 3 — Native `asyncio` Bridge

Bridge FastAPI / `asyncio` tasks with worker threads and STM without blocking the event loop:

```python
import asyncio
from atomix_stm import Ref, async_atomically, AsyncSTMChannel, AsyncSTMPromise

counter = Ref(0)


@async_atomically(offload=True)
def increment_in_worker() -> int:
    # Runs in a thread pool; retries yield via `await asyncio.sleep(backoff)`
    return counter.alter(lambda x: x + 1)


async def main() -> None:
    await asyncio.gather(*(increment_in_worker() for _ in range(100)))
    print(counter.value)  # 100

    ch: AsyncSTMChannel[int] = AsyncSTMChannel(maxsize=16)
    p: AsyncSTMPromise[str] = AsyncSTMPromise()
    await ch.send(42)
    print(await ch.receive())  # 42
    p.deliver("done")
    print(await p.deref(timeout=1.0))  # "done"


asyncio.run(main())
```

---

## When to Use What (Honest Engineering Trade-Offs)

| Workload | Recommended Tool | Why |
|---|---|---|
| Single shared counter / flag | `AtomicCounter` / `AtomicBool` | Minimal overhead; STM is overkill for a single scalar. |
| Shared dictionary under concurrent R/W | `ConcurrentDict` | 64-way sharding, snapshot iteration, atomic `compute`/`CAS`. |
| Hot multi-threaded cache with TTL | `ThreadSafeLRUCache` | Sharded LRU avoids `functools.lru_cache`'s single global lock. |
| Multi-object invariants (e.g. transfers, multi-key snapshots) | `Ref` + `dosync` / `@atomically` | Deadlock-free TL2 commits + MVCC snapshots + automatic rollback & savepoints. |
| Simple 2-lock critical section needing absolute peak throughput | Ordered `threading.Lock` | Hand-crafted ordered per-object locks will always beat pure-Python STM on raw ops/sec. |
| Durable ACID across restarts/processes | SQLite / PostgreSQL / Redis | Atomix is strictly in-memory concurrency, not durable storage. |

---

## Key Features & Architecture (v5.0)

- **Deadlock-Free TL2 + MVCC Snapshot Isolation:**
  - Read-only transactions execute on a lock-free MVCC fast path without acquiring write locks or advancing the global logical clock.
  - Read-write transactions acquire per-`Ref` write locks in ascending ID order and validate read sets non-blockingly (`_commit_lock_owner`), eliminating AB-BA deadlocks and preventing write skew.
- **64-Way Sharded Coordinator & Zero Memory Leaks:**
  - Active transactions and MVCC snapshots are sharded across 64 buckets with lock-free $O(1)$ `get_retention_bound()`.
  - `Ref` registry uses `weakref.WeakValueDictionary` so unused `Ref` objects are garbage-collected cleanly.
  - Telemetry counters and latencies aggregate from lock-free per-thread ring buffers.
- **Optional Rust/PyO3 Accelerator (`atomix_stm._native`):**
  - Compiled with `#[pymodule(gil_used = false)]` so importing it never re-enables the GIL on `3.13t`/`3.14t`.
  - Hardware `AtomicU64` clock & ID generator, `AtomicI64`/`AtomicBool`, `NativeSeqLock`, `NativeConcurrentDict`, and `NativePersistentHashMap`.
  - Never invokes Python `__hash__`, `__eq__`, user callbacks, or `__del__` while holding any Rust lock.
- **True Persistent & $O(1)$ Transient Collections:**
  - `PersistentVector` / `TransientVector`: 32-way bit-partitioned vector trie with tail buffer ($O(1)$ amortized `conj`/`pop`, $O(1)$ `as_transient()`/`persistent()`).
  - `PersistentHashMap` / `TransientHashMap`: HAMT with path-owned copy-on-write $O(1)$ transient transitions.
  - `STMQueue` / `STMChannel`: Okasaki two-stack persistent queue ($O(1)$ enqueue/amortized dequeue) with lost-wakeup-free condition synchronization.
- **Safe Post-Commit Side Effects (`@io` & `on_commit`):**
  - Queued callbacks participate in `savepoint()` rollbacks, clear on retry/abort, and fire strictly once after durable commit.

---

## Telemetry & Latency Profiling

```python
from atomix_stm import get_stm_stats

stats = get_stm_stats()
print(f"Commits: {stats['commits']}")
print(f"Aborts: {stats['total_aborts']}")
print(f"Average Latency: {stats['avg_latency_ms']:.3f} ms")
print(f"P50 Latency: {stats['p50_latency_ms']:.3f} ms")
print(f"P99 Latency: {stats['p99_latency_ms']:.3f} ms")
print(f"Native Backend: {stats['native_backend']}")
```

---

## Honest Benchmarks & Reproduction

### 1. Atomix v5.0.1 vs. Python Standard Library (8 Threads, `PYTHON_GIL=0`)

Measured on **Windows 11 (12-core CPU), Python 3.14.5 free-threading (`GIL enabled: False`)** at **8 threads** comparing standard single-lock Python baselines against Atomix v5.0.1 (`rust` backend):

| Workload (8 threads, `PYTHON_GIL=0`) | Python stdlib Baseline | Atomix v5.0.1 | Speedup |
|---|---:|---:|---:|
| **Shared Counter** (`threading.Lock` + `int` vs `AtomicCounter`) | 167,573 ops/s | **2,295,397 ops/s** | **13.70x** |
| **Shared Map 80R/20W** (`threading.Lock` + `dict` vs `ConcurrentDict`) | 137,210 ops/s | **2,111,558 ops/s** | **15.39x** |
| **Shared Map 50R/50W** (`threading.Lock` + `dict` vs `ConcurrentDict`) | 139,593 ops/s | **2,396,013 ops/s** | **17.16x** |
| **Hot LRU Cache** (`functools.lru_cache` vs `ThreadSafeLRUCache`, 16 shards) | 286,566 ops/s | **595,470 ops/s** | **2.08x** |

> **Why such a large gap vs. stdlib?** Under free-threaded Python (`3.13t`/`3.14t`), a single `threading.Lock` (or `functools.lru_cache`'s single global lock) serializes all 8 cores onto one cache line. `AtomicCounter` uses a single hardware atomic instruction, `ConcurrentDict` spreads traffic across 64 cache-line-padded Rust shards, and `ThreadSafeLRUCache` partitions into 16 independent LRU shards with per-key singleflight coalescing and TTL support.

### 2. Pure-Python Fallback vs. Rust `_native` Backend (8 Threads, `PYTHON_GIL=0`)

Run the included benchmark suite on your machine (ideally on free-threaded `python3.13t` / `python3.14t` with `PYTHON_GIL=0` and the Rust backend installed):

```bash
# Quick pure-Python run
python benchmarks/bench_nogil.py --quick --threads 1,2,4

# Full Pure-Python vs Rust `_native` comparison on free-threaded Python
PYTHON_GIL=0 python3.14t benchmarks/bench_nogil.py --compare-backends --json-out bench_v5.json
```

Baseline reference on **Windows 11 (12-core CPU), Python 3.14.5t (`GIL enabled: False`)** comparing Atomix Pure Python vs. Atomix Rust `_native` (`gil_used = false`) at **8 threads**:

| Workload (8 threads, `PYTHON_GIL=0`) | Pure Python | Rust `_native` | Speedup |
|---|---:|---:|---:|
| `AtomicCounter` (`inc`) | 146,507 ops/s | **2,263,276 ops/s** | **15.45x** |
| `ConcurrentDict` (80% Read / 20% Write) | 1,377,344 ops/s | **1,905,315 ops/s** | **1.38x** |
| `ConcurrentDict` (50% Read / 50% Write) | 1,543,853 ops/s | **1,728,213 ops/s** | **1.12x** |
| 1,000-Account Bank Transfers STM | 37,413 ops/s | **39,039 ops/s** | **1.04x** |
| 90% Read / 10% Write 4-Key MVCC STM | 28,511 ops/s | **28,547 ops/s** | **1.00x** |

Single-thread persistent & transient collections (10k ops):
- `TransientVector.conj` + `persistent()`: **3,295,870 ops/s** (3.03 ms)
- `PersistentVector.conj`: **976,849 ops/s** (10.24 ms)
- `TransientHashMap.assoc` + `persistent()`: **226,848 ops/s**

> **Honest Note:** For STM transactions, most of the per-op time is spent executing the user's Python transaction body (`dosync` closure, `Ref.deref`/`set`), which is why STM scales ~3x from GIL to 8-thread No-GIL (~13.5k -> ~39k ops/s) while the Rust clock/SeqLock gain is modest (~4%) compared to the massive **15.45x** speedup on `AtomicCounter` and **1.38x** speedup (~1.9M ops/s) on `ConcurrentDict`.

---

## Licensing & Contributing

Licensed under the **MIT License** — see [LICENSE](LICENSE). Contributions welcome; see [CONTRIBUTING.md](CONTRIBUTING.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md), and [SECURITY.md](SECURITY.md).

© 2026 John Mikron.
