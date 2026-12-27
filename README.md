# Atomix v5.0.2

**Rust-accelerated Free-Threading Concurrency Primitives (`ConcurrentDict`, `AtomicCounter`, Sharded Singleflight LRU, `asyncio` Bridge) + Deadlock-Free TL2/MVCC STM for Python 3.13+ / 3.14+ (`gil_used = false`)**

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.13+](https://img.shields.io/badge/python-3.13%20%7C%203.13t%20%7C%203.14%20%7C%203.14t-blue.svg)](https://www.python.org/downloads/)
[![Free Threading](https://img.shields.io/badge/free--threading-gil__used%3Dfalse-brightgreen.svg)](https://peps.python.org/pep-0703/)

Atomix eliminates single-lock bottlenecks in free-threaded Python (`3.13t` / `3.14t`) with an optional Rust/PyO3 native accelerator (`#[pymodule(gil_used = false)]`) and a zero-dependency pure-Python fallback.

---

## Benchmarks vs. Python Standard Library (8 Threads, `PYTHON_GIL=0`)

Measured on **Python 3.14.5t (`GIL enabled: False`)**, 8 threads (full methodology & Pure-Python vs. Rust breakdown in [docs/BENCHMARKS.md](https://github.com/JohnMikron/Atomix/blob/main/docs/BENCHMARKS.md)):

| Workload (8 threads, `PYTHON_GIL=0`) | Python stdlib | Atomix v5.0.2 | Speedup |
|---|---:|---:|---:|
| **Shared Counter** (`Lock + int` vs `AtomicCounter` Rust) | 190,433 ops/s | **2,254,164 ops/s** | **11.84x** |
| **Shared Map 80R/20W** (`Lock + dict` vs `ConcurrentDict` Rust) | 195,303 ops/s | **2,671,206 ops/s** | **13.68x** |
| **Shared Map 50R/50W** (`Lock + dict` vs `ConcurrentDict` Rust) | 145,636 ops/s | **2,024,315 ops/s** | **13.90x** |
| **Hot LRU Cache** (`functools.lru_cache` vs `ThreadSafeLRUCache`) | 364,124 ops/s | **579,746 ops/s** | **1.59x** |

---

## Installation (17 Prebuilt Wheels + sdist on PyPI)

```bash
pip install atomix-stm
```

Ships **16 prebuilt `gil_used=false` native Rust wheels** covering `3.13`, `3.13t`, `3.14`, and `3.14t` across **Linux `x86_64`**, **Linux `aarch64` (AWS Graviton / Mac Docker)**, **macOS Apple Silicon (`arm64`)**, and **Windows (`amd64`)**, plus a universal `py3-none-any` fallback wheel and `.tar.gz` sdist.

```python
from atomix_stm import get_backend_info

print(get_backend_info())
# {'backend': 'rust', 'crate_version': '5.0.2', 'extension_gil_used': False,
#  'runtime_gil_enabled': False, 'free_threading_safe': True, 'hardware_atomics': True}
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

# Hardware-atomic counter (Rust AtomicI64)
requests = AtomicCounter(0)
requests.inc()

# Sharded LRU cache with TTL & singleflight (prevents cache stampedes)
cache = ThreadSafeLRUCache(maxsize=10_000, ttl=60.0, num_shards=16)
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
| Shared counter / flag | `AtomicCounter` / `AtomicBool` | **Rust** | Hardware atomics (**11.84x** vs `Lock + int`). |
| Concurrent dictionary | `ConcurrentDict` | **Rust** | 64-way sharding, safe iteration, atomic `compute`/`CAS` (**13.7x–13.9x** vs `Lock + dict`). |
| Hot multi-threaded cache with TTL | `ThreadSafeLRUCache` | Pure Python + Rust atomics | 16 shards + singleflight + TTL (**1.59x** vs `functools.lru_cache`). |
| Multi-object invariants | `Ref` + `@atomically` / `async_atomically` | Python + Rust clock | Deadlock-free TL2 + MVCC snapshots + rollback & savepoints. |
| Single 2-lock critical section needing peak raw ops/s | Ordered `threading.Lock` | stdlib | Manual locks beat Python-level STM closures on raw throughput. |
| Durable ACID across restarts/processes | SQLite / PostgreSQL / Redis | External | Atomix is strictly in-memory concurrency. |

---

## Documentation

- **Deep Internals & Concurrency Guarantees:** [docs/ARCHITECTURE.md](https://github.com/JohnMikron/Atomix/blob/main/docs/ARCHITECTURE.md)
- **Full Benchmarks & Reproduction:** [docs/BENCHMARKS.md](https://github.com/JohnMikron/Atomix/blob/main/docs/BENCHMARKS.md)
- **Tutorial & API Walkthrough:** [docs/TUTORIAL.md](https://github.com/JohnMikron/Atomix/blob/main/docs/TUTORIAL.md)
- **Design Comparison:** [docs/COMPARISON.md](https://github.com/JohnMikron/Atomix/blob/main/docs/COMPARISON.md)
- **Release History:** [CHANGELOG.md](https://github.com/JohnMikron/Atomix/blob/main/CHANGELOG.md)

## License

MIT License — see [LICENSE](https://github.com/JohnMikron/Atomix/blob/main/LICENSE). © 2026 John Mikron.
