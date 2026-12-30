# Concurrency Models: Choosing the Right Tool in Atomix v5.0

Choosing the right concurrency primitive for your Python 3.13t / 3.14t application depends on the workload. Atomix v5.1 provides **both** high-throughput Safe-Rust drop-in primitives (`ConcurrentDict`, `AtomicCounter` + `.handle()`, `ThreadSafeLRUCache` / `@lru_cache`) **and** composable STM (`Ref`, `dosync`) plus an `asyncio` bridge.

## 1. STM vs. Locks (`threading.Lock`) vs. Drop-In Primitives

| Feature | `threading.Lock` | Atomix Drop-Ins (`ConcurrentDict` / `AtomicCounter`) | Atomix STM (`Ref` + `dosync`) |
| :--- | :--- | :--- | :--- |
| **Philosophy** | Pessimistic ("nobody enters until I finish") | Sharded / hardware-atomic lock-minimal primitives | Optimistic MVCC + deadlock-free TL2 commits |
| **Deadlocks** | High risk on multi-object lock ordering | **None** (single-key/scalar operations) | **None** (canonical lock order + non-blocking read validation) |
| **Multi-Object Composability** | Manual & error-prone | Single-object atomic ops | **Native** (arbitrary multi-`Ref` transactions & savepoints) |
| **Raw Single-Counter Speed** | Very fast (C-level) | **2.3M–15.4M ops/s** (Rust `AtomicI64` + `.handle()`, up to 74.8x faster than Lock under 8T No-GIL) | Slower (STM bookkeeping overhead — do not use STM for a single counter) |
| **Best For** | Simple, isolated critical sections | Shared dicts, counters, caches under `3.13t`/`3.14t` | Multi-object invariants (transfers, consistent multi-key snapshots, rollback/savepoints) |

## 2. STM + `asyncio` (Not "vs.")

In modern Python web apps (FastAPI, Starlette, aiohttp), `asyncio` handles I/O concurrency while worker threads under `3.13t`/`3.14t` handle CPU work and shared state. Atomix v5.0 bridges both via `async_dosync`, `@async_atomically(offload=True)`, `AsyncSTMChannel`, and `AsyncSTMPromise` (using `contextvars.ContextVar` and `loop.call_soon_threadsafe` so the event loop is never blocked).

## 3. STM vs. Actor Model (e.g., Ray, Pykka)

| Feature | Actor Model | Atomix v5.0 |
| :--- | :--- | :--- |
| **Data Locality** | State is private to each actor | Shared in-memory state (sharded or transactional) |
| **Multi-Machine Scaling** | Native (distributed message passing) | Single-process, multi-core shared memory |
| **Multi-Object Atomicity** | Eventual / saga-based | **Strict in-memory atomicity** (all-or-nothing rollback) |

**Conclusion**: Use Actors/queues for distributed systems, Atomix drop-in primitives (`ConcurrentDict`, `AtomicCounter`, `ThreadSafeLRUCache`) for fast single-structure No-GIL concurrency, and Atomix STM (`Ref` + `dosync`) when you need deadlock-free multi-object invariants with rollback and savepoints.
