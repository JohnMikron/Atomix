# Atomix v5.0.2 Tutorial

Welcome to **Atomix** — a Free-Threading Concurrency Toolkit and Deadlock-Free Software Transactional Memory (STM) library for Python 3.13+ / 3.14+ (`gil_used = false`).

This guide covers both layers of Atomix:
1. **Drop-In Free-Threading Primitives** (`ConcurrentDict`, `AtomicCounter`, `ThreadSafeLRUCache`) for immediate No-GIL scaling.
2. **Composable, Deadlock-Free STM** (`Ref`, `@atomically`, `savepoint()`, deferred `@io` / `on_commit()`, `STMChannel`, and the native `asyncio` bridge).

---

## 1. Drop-In No-GIL Primitives (Start Here)

If you are migrating an existing Python `3.13t` / `3.14t` codebase, you do not need to rewrite everything into transactions. Start with drop-in replacements for single-lock bottlenecks:

```python
from atomix_stm import (
    AtomicCounter,
    ConcurrentDict,
    ThreadSafeLRUCache,
    REMOVE,
    get_backend_info,
)

# Confirm active Rust native backend and runtime GIL state
print(get_backend_info())

# 1. Hardware-atomic 64-bit counter (Rust AtomicI64)
requests = AtomicCounter(0)
requests.inc()
requests.add_and_get(5)

# 2. 64-way sharded concurrent map (safe iteration, atomic compute & CAS)
sessions = ConcurrentDict(num_shards=64)
sessions.put_if_absent("user:1", {"hits": 0})
sessions.compute("user:1", lambda cur: {"hits": (cur["hits"] if cur else 0) + 1})
sessions.compute("expired", lambda _: REMOVE)  # atomic delete

# 3. Sharded LRU cache with TTL & per-key singleflight (prevents cache stampedes)
cache = ThreadSafeLRUCache(maxsize=10_000, ttl=60.0, num_shards=16)
profile = cache.get_or_compute("profile:42", lambda: {"name": "Ada"})
```

---

## 2. Multi-Object Transactions with `Ref` and `@atomically`

When invariants span **multiple objects** (such as transferring funds between two accounts or updating several configuration keys together), use **`Ref`** inside `@atomically` or `dosync`.

> **Important:** Always use **`Ref`** (not `Atom`) for multi-object STM transactions. `Ref` participates in MVCC snapshot isolation, conflict detection, and automatic rollback; `Atom` is for independent, uncoordinated single-value CAS updates.

```python
from atomix_stm import Ref, atomically

acc1 = Ref(1000, name="checking")
acc2 = Ref(500, name="savings")


@atomically
def transfer(from_acc: Ref[int], to_acc: Ref[int], amount: int) -> None:
    if from_acc.deref() < amount:
        raise ValueError("Insufficient funds")
    from_acc.alter(lambda x: x - amount)
    to_acc.alter(lambda x: x + amount)


transfer(acc1, acc2, 200)
print(acc1.deref(), acc2.deref())  # 800 700
```

If two threads transfer concurrently or an exception is raised midway, Atomix automatically rolls back and retries cleanly without deadlocks.

---

## 3. Safe Side Effects with `@io` and `on_commit()`

Because STM transactions may retry on conflict, **never perform raw I/O** (emails, HTTP calls, DB writes, metrics emits) directly inside a transaction body. Wrap side effects with `@io` or `on_commit()` so they execute **strictly once after the transaction durably commits**:

```python
from atomix_stm import Ref, atomically, io, on_commit

balance = Ref(500)


@io
def send_receipt(amount: int) -> None:
    print(f"Receipt sent for ${amount}")


@atomically
def charge(amount: int) -> None:
    balance.alter(lambda x: x - amount)
    send_receipt(amount)  # Deferred until commit; never runs twice on retry/abort
    on_commit(print, "Audit log persisted")


charge(100)
```

---

## 4. Partial Rollback with `savepoint()`

Use `savepoint()` to isolate speculative sub-operations without aborting the enclosing transaction (queued `@io` / `on_commit` hooks inside the rolled-back savepoint are also discarded):

```python
from atomix_stm import Ref, atomically, savepoint, SavepointRollbackException

primary = Ref(10)
optional_cache = Ref("cold")


@atomically
def update_with_fallback() -> None:
    primary.set(20)
    with savepoint():
        optional_cache.set("warm")
        raise SavepointRollbackException("Skip optional step")


update_with_fallback()
print(primary.deref(), optional_cache.deref())  # 20 'cold'
```

---

## 5. Independent Single-Value Updates with `Atom`

For a single independent value that does **not** need to coordinate with other `Ref`s, use `Atom.swap()` (sequence-versioned CAS loop):

```python
from atomix_stm import Atom

config = Atom({"debug": False})
config.swap(lambda cfg: {**cfg, "debug": True})
```

---

## 6. Transactional Channels & Native `asyncio` Bridge

Use `STMChannel` / `STMQueue` for blocking multi-threaded producer-consumer pipelines, or `AsyncSTMChannel`, `AsyncSTMPromise`, and `@async_atomically` to integrate with FastAPI / `asyncio` without blocking the event loop:

```python
import asyncio
from atomix_stm import Ref, async_atomically, AsyncSTMChannel, AsyncSTMPromise

counter = Ref(0)


@async_atomically(offload=True)
def increment_in_worker() -> int:
    # Runs in a worker thread; retries yield via `await asyncio.sleep(backoff)`
    return counter.alter(lambda x: x + 1)


async def main() -> None:
    await asyncio.gather(*(increment_in_worker() for _ in range(50)))
    print("Counter:", counter.deref())  # 50

    ch: AsyncSTMChannel[str] = AsyncSTMChannel(maxsize=8)
    await ch.send("job-1")
    print("Received:", await ch.receive(timeout=1.0))

    promise: AsyncSTMPromise[str] = AsyncSTMPromise()
    promise.deliver("ready")
    print("Promise:", await promise.deref(timeout=1.0))


asyncio.run(main())
```

---

## 7. Validators & Persistent Data Structures

Store **immutable** values inside `Ref`s (tuples, frozen dataclasses, or Atomix's structural-sharing `PersistentVector` / `PersistentHashMap` + $O(1)$ transients) and attach validators to enforce invariants:

```python
from atomix_stm import PersistentHashMap, Ref, atomically


def non_negative(val: int) -> bool:
    return val >= 0


stock = Ref(10, validator=non_negative)

# O(1) transient batch construction -> immutable PersistentHashMap
tm = PersistentHashMap().as_transient()
for i in range(100):
    tm.assoc(f"item-{i}", i)
inventory = tm.persistent()
```

---

## Further Reading

- [Architecture & Concurrency Internals](ARCHITECTURE.md)
- [Benchmarks & Reproduction](BENCHMARKS.md)
- [Design Comparison](COMPARISON.md)
- [Monitoring & Telemetry Example](../examples/ecosystem/monitoring.py)
