# Atomix Architecture & Concurrency Internals (v5.0.2)

This document explains the internal concurrency protocols, memory-safety guarantees, and Rust/Python design boundaries inside Atomix.

---

## 1. Two-Layer Design & Backend Matrix

Atomix is structured in two independent layers sharing a single optional Rust/PyO3 native accelerator (`atomix_stm._native`, declared `#[pymodule(gil_used = false)]` under PEP 703 / PEP 779):

| Primitive / Subsystem | Rust `_native` Backend | Pure-Python Fallback |
|---|---|---|
| `AtomicInt`, `AtomicCounter`, `AtomicBool` | Hardware `AtomicI64` / `AtomicBool` (`AcqRel` / `SeqCst`) | Per-instance `threading.Lock` |
| `ConcurrentDict` | 64-way cache-line padded Rust shards (`parking_lot::RwLock`, out-of-lock `__eq__`/callbacks) | 64-way sharded `threading.Lock` + `dict` |
| `SeqLock`, STM Logical Clock & Tx IDs | `NativeSeqLock` + cache-line padded `AtomicU64` | `threading.Lock` + sequence counter |
| `FastPersistentHashMap` / `FastTransientHashMap` | Rust 32-way bitmap HAMT (`Arc` structural sharing + `Arc::ptr_eq` CAS) | Pure-Python HAMT (`PersistentHashMap`) |
| `ThreadSafeLRUCache` | Pure Python (16-way sharded `OrderedDict` + per-key singleflight + TTL) | Same (uses Rust `AtomicCounter` for telemetry) |
| STM Core (`Ref`, `dosync`, `savepoint`), `asyncio` Bridge, `PersistentVector` | Pure Python (accelerated by Rust clock & `NativeSeqLock`) | Same |

Set `ATOMIX_DISABLE_NATIVE=1` to force the pure-Python fallback for A/B testing or debugging, and inspect runtime status via `get_backend_info()` (which distinguishes `extension_gil_used: False` from `runtime_gil_enabled: sys._is_gil_enabled()`).

---

## 2. Deadlock-Free TL2 + MVCC Snapshot Isolation

### Read-Only Transactions
- Start by capturing `snapshot_version = coordinator.get_snapshot_version()` **without** advancing the global logical clock.
- Repeated reads of the same `Ref` within a transaction return the cached value from `ReadLogEntry` (guaranteed **repeatable reads**).
- Reading a `Ref` currently locked for commit (`_commit_lock_owner != 0`) immediately raises `ConflictException` and retries.
- On commit, if more than one `Ref` was read, each entry is validated non-blockingly via `Ref._validate_snapshot_read()`:
  - Detects any concurrent writer that committed a version `<= snapshot_version` after the read (eliminating cross-Ref **torn reads**).
  - Never aborts on future commits (`> snapshot_version`), preserving full MVCC non-blocking reader concurrency.

### Read-Write Transactions (TL2 Protocol)
1. Acquire per-`Ref` write locks in strictly ascending `ref.id` order (eliminating circular lock-order deadlocks).
2. Stamp `ref._commit_lock_owner = tx.id` on every locked `Ref`.
3. Validate the entire read-set **non-blockingly** via `Ref._validate_read_version()` (checking `_commit_lock_owner` and `_version` without acquiring read-Ref locks), eliminating AB-BA deadlocks on crossed read/write sets and preventing **write skew**.
4. Advance the global logical clock once (`create_version_stamp`), apply commutes and writes (`_commit_value` updates `_value`, `_history`, and `_seqlock` atomically under `Ref._lock`), and release all locks in `finally:`.
5. Execute watcher notifications and `@io` / `on_commit()` hooks strictly **after** `state = COMMITTED` and outside the commit `try/except`, so a failing hook never corrupts committed state or triggers duplicate retries.

---

## 3. Sharded Coordinator, Memory Management & Python 3.14t Context Safety

- **64-Way Sharded Active Registries:** Both active transactions (`_tx_shards`) and MVCC snapshots (`_snapshot_shards`) are partitioned across 64 shards. Each snapshot shard maintains its own minimum logical time in `_shard_mins`, enabling lock-free $O(1)$ `get_retention_bound()`.
- **Zero-Leak `Ref` Lifecycle:** `TransactionCoordinator._refs` uses `weakref.WeakValueDictionary`. Active transactions retain strong references only to touched `Ref`s (`_touched_refs`) until commit/abort completes, preventing both memory leaks and mid-transaction GC races.
- **Per-Transaction Reaper Deadlines:** `STMReaper` honors each transaction's configured `timeout` (+30s grace period) instead of a fixed cutoff, preventing premature eviction of legitimate long-running snapshots.
- **Python `3.14t` `thread_inherit_context=1` Protection:** Active transactions are tracked via `contextvars.ContextVar` (isolating concurrent `asyncio.Task`s). Because free-threaded Python `3.14t` copies `ContextVar` state into newly spawned `threading.Thread`s by default, `_get_current_transaction()` verifies `_owner_thread_id == threading.get_ident()`, and `Transaction._check_active()` verifies `_owner_task == asyncio.current_task()` so neither child threads nor child tasks can silently corrupt a parent transaction.

---

## 4. Rust Native Backend Safety Guarantees (`rust/src/`)

- **Zero Python Callbacks Under Rust Locks:** `NativeConcurrentDict` precomputes Python hashes (`__hash__`) before acquiring any shard lock, clones bucket candidates with `clone_ref` to run `__eq__` outside the lock, validates shard versions on re-acquire (ABA-safe), and drops displaced `Py<PyAny>` values (`__del__`) strictly after releasing the `RwLock`.
- **TOCTOU-Free `compute()` & Bounded Retries:** `NativeConcurrentDict.compute()` accepts a distinct `missing_sentinel` so `update_atomic()` distinguishes absent keys from keys legitimately mapped to `None` without an unsynchronized second lookup. All optimistic loops (`set`, `put_if_absent`, `compare_and_swap`, `pop`, `compute`) enforce bounded retry caps with `spin_loop` / `yield_now()` backoff.
- **Thread-Safe HAMT Transients:** `NativePersistentHashMap` uses a 32-way bitmap-indexed trie with `Arc` structural sharing and `HamtNode::Collision` fallback for 64-bit hash collisions. `NativeTransientHashMap` guards updates with an `Arc::ptr_eq` CAS retry loop, preserves original key identity on equal-key updates (Python `dict` semantics), and collapses single-leaf branches on `dissoc()`.

---

## 5. Persistent Structures, Singleflight LRU & `asyncio` Bridge

- **`PersistentVector` / `TransientVector`:** 32-way bit-partitioned trie with tail buffer ($O(1)$ amortized `conj`/`pop`, $O(1)$ `as_transient()`/`persistent()`).
- **`STMQueue` / `STMChannel`:** Okasaki two-stack `_PersistentQueue` ($O(1)$ enqueue, $O(1)$ amortized dequeue) with lost-wakeup-free condition synchronization.
- **`ThreadSafeLRUCache`:** 16-way sharded `OrderedDict` with per-key `threading.Event` singleflight coalescing in `get_or_compute()` (zero cache stampedes), pure read-only `__contains__()`, and expired-before-live purging on shard overflow.
- **`AsyncSTMChannel`:** Non-blocking `loop.call_soon_threadsafe` wakeups with cancellation/timeout cascade forwarding so cancelling one waiter never strands other waiting tasks.
