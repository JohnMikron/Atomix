# Atomix v5.1.1

**Safe-Rust (`#![forbid(unsafe_code)]`, `gil_used = false`) Free-Threading Concurrency Primitives (`ConcurrentDict`, `AtomicCounter` + `.handle()`, Sharded SIEVE/LRU Cache, `asyncio` Bridge) + Deadlock-Free TL2/MVCC STM for Python 3.13+ / 3.14+**

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.13+](https://img.shields.io/badge/python-3.13%20%7C%203.13t%20%7C%203.14%20%7C%203.14t-blue.svg)](https://www.python.org/downloads/)
[![Free Threading](https://img.shields.io/badge/free--threading-gil__used%3Dfalse-brightgreen.svg)](https://peps.python.org/pep-0703/)
[![PyPI Trusted Publishing](https://img.shields.io/badge/PyPI-PEP%20740%20Trusted%20Publishing-blue.svg)](https://pypi.org/project/atomix-stm/)

Atomix eliminates single-lock and refcount bottlenecks in free-threaded Python (`3.13t` / `3.14t`) with an optional 100% safe-Rust/PyO3 native accelerator (`#[pymodule(gil_used = false)]`, zero `unsafe`, zero background Rust threads) and a zero-dependency pure-Python fallback.

---

## 3-Way Benchmarks vs. Python Standard Library (8 Threads, `PYTHON_GIL=0`)

Measured on **Python 3.14.5t (`GIL enabled: False`)**, 8 threads — comparing `Lock + stdlib`, **bare `3.14t dict`**, and **Atomix v5.1.1** (full methodology & Pure-Python vs. Rust breakdown in [docs/BENCHMARKS.md](https://github.com/JohnMikron/Atomix/blob/main/docs/BENCHMARKS.md)):

| Workload (8 threads, `PYTHON_GIL=0`) | `Lock + stdlib` | Bare `3.14t dict` | Atomix v5.1.1 (Rust) | vs `Lock` |
|---|---:|---:|---:|---:|
| **Shared Counter** (`AtomicCounter`) | 169,108 ops/s | N/A (race) | **5,684,022 ops/s** | **33.61x** |
| **Per-Thread Counter Handle** (`AtomicCounter.handle()`) | 169,108 ops/s | N/A (race) | **28,684,528 ops/s** | **169.62x** |
| **Shared Map 80R/20W** (`ConcurrentDict`) | 165,091 ops/s | 986,004 ops/s | **4,875,615 ops/s** | **29.53x** (4.94x vs bare `dict`) |
| **Shared Map 50R/50W** (`ConcurrentDict`) | 164,289 ops/s | 700,501 ops/s | **4,020,159 ops/s** | **24.47x** (5.74x vs bare `dict`) |
| **Atomic RMW** (`ConcurrentDict.compute`) | 118,821 ops/s | UNSAFE (race) | **2,301,011 ops/s** | **19.37x** |
| **Hot Cache** (`ThreadSafeLRUCache` SIEVE vs `functools.lru_cache`) | 287,155 ops/s | N/A | **5,159,668 ops/s** | **17.97x** |

---

## Installation (17 Prebuilt Wheels + sdist on PyPI)

```bash
pip install atomix-stm
```

Ships **16 prebuilt `gil_used=false` native Rust wheels** covering `3.13`, `3.13t`, `3.14`, and `3.14t` across **Linux `x86_64`**, **Linux `aarch64` (AWS Graviton / Mac Docker)**, **macOS Apple Silicon (`arm64`)**, and **Windows (`amd64`)**, plus a universal `py3-none-any` fallback wheel and `.tar.gz` sdist — all published via **PEP 740 PyPI Trusted Publishing (OIDC)** with SHA-pinned GitHub Actions.

```python
from atomix_stm import assert_nogil_rust, get_backend_info

print(get_backend_info())
# {'backend': 'rust', 'crate_version': '5.1.1', 'extension_gil_used': False,
#  'runtime_gil_enabled': False, 'free_threading_safe': True, 'hardware_atomics': True}
assert_nogil_rust()  # Optional startup check for free-threaded production services
```

---

## Quick Start 1 — Drop-In No-GIL Primitives

Start scaling existing Python `3.13t`/`3.14t` codebases without rewriting into transactions:

```python
from atomix_stm import ConcurrentDict, AtomicCounter, ThreadSafeLRUCache, REMOVE

# 64-way sharded concurrent map (safe iteration, atomic compute/CAS, Rust-backed)
sessions = ConcurrentDict(num_shards=64)
sessions.put_if_absent("user:1", {"hits": 0})
sessions.compute("user:1", lambda cur: {"hits": (cur["hits"] if cur else 0) + 1})
sessions.compute("expired", lambda _: REMOVE)

# Hardware-atomic counter (Rust AtomicI64) + refcount-free per-thread handle
requests = AtomicCounter(0)
h = requests.handle()  # Give each worker its own handle for 11M+ ops/s scaling
h.inc()

# Safe-Rust sharded SIEVE/LRU cache with TTL/TTI & singleflight (zero cache stampedes)
cache = ThreadSafeLRUCache(maxsize=10_000, ttl=60.0, num_shards=16, policy="sieve")
profile = cache.get_or_compute("profile:42", lambda: {"name": "Ada"})
```

---

## Quick Start 2 — Deadlock-Free Multi-Object STM & `asyncio` Bridge

When invariants span multiple objects, compose updates atomically without manual lock ordering (with `savepoint()`, deferred post-commit `@io` / `on_commit()`, and non-blocking `async_dosync` / `@async_atomically(offload=True)`):

```python
from atomix_stm import Ref, atomically, io

balance_a, balance_b = Ref(1000), Ref(500)


@io
def emit_audit(amount: int) -> None:
    # Deferred strictly until durable commit; never runs twice on retry/abort
    print(f"Committed transfer of {amount}")


@atomically
def transfer(amount: int) -> None:
    if balance_a.value < amount:
        raise ValueError("Insufficient funds")
    balance_a.alter(lambda x: x - amount)
    balance_b.alter(lambda x: x + amount)
    emit_audit(amount)


transfer(200)  # 800, 700
```

---

## When to Use What (Honest Trade-Offs)

| Workload | Recommended Tool | Backend | Why |
|---|---|---|---|
| Shared counter / flag | `AtomicCounter` (`.handle()`) / `AtomicBool` | **Safe Rust** | Hardware atomics + direct C dispatch (**33.6x** shared, **169.6x** with `.handle()` vs `Lock + int`). |
| Concurrent dictionary | `ConcurrentDict` | **Safe Rust** | 64-way sharding, unboxed primitives, direct C dispatch, batch APIs, atomic `compute`/`CAS` (**19.4x–29.5x** vs `Lock + dict`, **4.9x–5.7x** vs bare `3.14t dict`). |
| Hot multi-threaded cache with TTL/TTI | `ThreadSafeLRUCache` / `@lru_cache` | **Safe Rust** | 16 shards + SIEVE `RwLock::read()` hits + direct C dispatch + singleflight + TTL/TTI (**18.0x–19.7x** vs `functools.lru_cache`). |
| Multi-object invariants | `Ref` + `@atomically` / `async_atomically` | Python + Rust clock | Deadlock-free TL2 + MVCC snapshots + rollback & savepoints. |
| Single 2-lock critical section needing peak raw ops/s | Ordered `threading.Lock` | stdlib | Manual locks beat Python-level STM closures on raw throughput. |
| Durable ACID across restarts/processes | SQLite / PostgreSQL / Redis | External | Atomix is strictly in-memory concurrency. |

---

## Documentation

- **Deep Internals & Concurrency Guarantees:** [docs/ARCHITECTURE.md](https://github.com/JohnMikron/Atomix/blob/main/docs/ARCHITECTURE.md)
- **Full Benchmarks & Reproduction:** [docs/BENCHMARKS.md](https://github.com/JohnMikron/Atomix/blob/main/docs/BENCHMARKS.md)
- **Technical Q&A (PEP 703 / PyO3 Internals):** [ATOMIX_QA.md](https://github.com/JohnMikron/Atomix/blob/main/ATOMIX_QA.md)
- **Tutorial & API Walkthrough:** [docs/TUTORIAL.md](https://github.com/JohnMikron/Atomix/blob/main/docs/TUTORIAL.md)
- **Design Comparison:** [docs/COMPARISON.md](https://github.com/JohnMikron/Atomix/blob/main/docs/COMPARISON.md)
- **Release History:** [CHANGELOG.md](https://github.com/JohnMikron/Atomix/blob/main/CHANGELOG.md)

## License

MIT License — see [LICENSE](https://github.com/JohnMikron/Atomix/blob/main/LICENSE). © 2026 John Mikron.
