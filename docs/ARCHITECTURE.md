# Atomix Architecture & Concurrency Internals (v5.1.1)

This document explains the internal concurrency protocols, memory-safety guarantees, and Rust/Python design boundaries inside Atomix. All Rust native code enforces `#![forbid(unsafe_code)]`, `#[pymodule(gil_used = false)]`, and spawns zero background threads touching `Py<PyAny>`.

---

## 1. Two-Layer Design & Backend Matrix

Atomix is structured in two independent layers sharing a single optional Rust/PyO3 native accelerator (`atomix_stm._native`, declared `#[pymodule(gil_used = false)]` under PEP 703 / PEP 779):

| Primitive / Subsystem | Rust `_native` Backend (`#![forbid(unsafe_code)]`) | Pure-Python Fallback |
|---|---|---|
| `AtomicInt`, `AtomicCounter`, `AtomicBool` | Hardware `AtomicI64` / `AtomicBool` (`AcqRel` / `SeqCst`) + per-thread `AtomicIntHandle` (`Arc<PaddedAtomicI64>`) | Per-instance `threading.Lock` |
| `ConcurrentDict` | 64-way cache-line padded Rust shards (`parking_lot::RwLock`), unboxed `StoredVal` primitives (`Int`/`Float`/`Bool`/`None`/`Str`), fast `str`/`i64` keys, zero-heap empty shards, out-of-lock `__eq__`/callbacks, batch APIs | 64-way lazy-sharded `threading.Lock` + `dict` |
| `ThreadSafeLRUCache` / `@lru_cache` | 16-way sharded safe-Rust `NativeLRUCache` with $O(1)$ arena slots, **SIEVE** (default, NSDI '24) & **LRU** policies, optional TTL/TTI, unboxed `StoredVal`, out-of-lock singleflight (`py.detach`), batch APIs | 16-way sharded `OrderedDict` + per-key `threading.Event` singleflight |
| `SeqLock`, STM Logical Clock & Tx IDs | `NativeSeqLock` (sequence-versioned `parking_lot::RwLock<Py<PyAny>>`) + cache-line padded `AtomicU64` | `threading.Lock` + sequence counter |
| `FastPersistentHashMap` / `FastTransientHashMap` | Rust 32-way bitmap HAMT (`Arc` structural sharing + `Arc::ptr_eq` CAS) | Pure-Python HAMT (`PersistentHashMap`) |
| STM Core (`Ref`, `dosync`, `savepoint`), `asyncio` Bridge, `PersistentVector` | Pure Python (accelerated by Rust clock & `NativeSeqLock`) | Same |

Set `ATOMIX_DISABLE_NATIVE=1` to force the pure-Python fallback for A/B testing or debugging, call `assert_nogil_rust()` to verify the runtime environment at startup, and inspect runtime status via `get_backend_info()` (which distinguishes `extension_gil_used: False` from `runtime_gil_enabled: sys._is_gil_enabled()`).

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

- **64-Way Sharded Active Registries:** Both active transactions (`_tx_shards`) and MVCC snapshots (`_snapshot_shards`) are partitioned across 64 shards. Each snapshot shard maintains its own minimum logical time in `_shard_mins`, enabling $O(1)$ `get_retention_bound()` without user-level locks.
- **Exact $O(1)$ Throughput Telemetry:** `ContentionManager` tracks committed transactions in a 60-slot one-second ring buffer (`_CommitRing`), giving accurate throughput measurements even at 1M+ ops/s without deque truncation.
- **Zero-Leak `Ref` Lifecycle:** `TransactionCoordinator._refs` uses `weakref.WeakValueDictionary`. Active transactions retain strong references only to touched `Ref`s (`_touched_refs`) until commit/abort completes, preventing both memory leaks and mid-transaction GC races.
- **Per-Transaction Reaper Deadlines:** `STMReaper` honors each transaction's configured `timeout` (+30s grace period) instead of a fixed cutoff, preventing premature eviction of legitimate long-running snapshots.
- **Python `3.14t` `thread_inherit_context=1` Protection:** Active transactions are tracked via `contextvars.ContextVar` (isolating concurrent `asyncio.Task`s). Because free-threaded Python `3.14t` copies `ContextVar` state into newly spawned `threading.Thread`s by default, `_get_current_transaction()` verifies `_owner_thread_id == threading.get_ident()`, and `Transaction._check_active()` verifies `_owner_task == asyncio.current_task()` so neither child threads nor child tasks can silently corrupt a parent transaction.

---

## 4. Rust Native Backend Safety Guarantees (`rust/src/`)

- **`#![forbid(unsafe_code)]` & Zero Background Threads:** Every Rust module compiles with `#![forbid(unsafe_code)]` and never spawns background Rust threads touching `Py<PyAny>`.
- **Zero Python Callbacks Under Rust Locks:** `NativeConcurrentDict` and `NativeLRUCache` precompute Python hashes (`__hash__`) before acquiring any shard lock, clone bucket candidates with `clone_ref` to run `__eq__` outside the lock, validate shard versions on re-acquire (ABA-safe), and drop displaced `Py<PyAny>` values (`__del__`) strictly after releasing the `RwLock` — preventing re-entrant callback deadlocks.
- **Unboxed Primitive Fast Paths (`StoredVal` & `FastKey`):** Plain `int` (within `i64`), finite `float` (`!f.is_nan()` so `NaN` preserves exact Python object identity in `compare_and_swap`), `bool`, `None`, and `str` values are stored unboxed inside Rust (`StoredVal`) with zero `Py_INCREF`/`Py_DECREF` contention on reads or overwrites. `FastKey` matches `str`, `i64`, and small (`<= 8`) pure `str`/`i64` `tuple` keys (`FastKey::Tuple`) directly inside the shard lock while preserving exact Python `dict` equality (`1 == True == 1.0`) by falling back to out-of-lock Python `__eq__` whenever either key is `FastKey::Py`. All shard structs use `#[cfg_attr(any(target_arch = "aarch64", target_arch = "arm64ec"), repr(align(128)))]` (128-byte cache-line padding on Apple Silicon / ARM64, 64-byte elsewhere), and hot container methods bind directly to PyO3 C methods (`NativeConcurrentDict` / `NativeLRUCache`) to eliminate intermediate Python wrapper frames.
- **Per-Thread Refcount-Free Counter Handles (`AtomicIntHandle`):** Calling `counter.handle()` returns a lightweight per-thread PyO3 wrapper holding an `Arc<PaddedAtomicI64>` pointing to the same cache-line-padded hardware `AtomicI64`. Because each worker holds its own Python wrapper object, 8–32+ free-threaded workers increment the shared counter without contending on a single `PyObject`'s `ob_refcnt`.
- **Why `NativeSeqLock` Uses a Sequence-Versioned `parking_lot::RwLock<Py<PyAny>>`:** A classic C-style torn-read seqlock cannot safely read a `Py<PyAny>` without `unsafe` pointer tricks and risks a `Py_INCREF` use-after-free UB if a concurrent writer replaces and drops the object mid-read. Under `#![forbid(unsafe_code)]`, `NativeSeqLock` pairs an `AtomicU64` sequence counter with a `parking_lot::RwLock<Py<PyAny>>` for memory-safe snapshots; readers trade a shared `RwLock` cache-line bounce for guaranteed absence of UAF UB.
- **TOCTOU-Free `compute()` & Bounded Retries (`DEFAULT_MAX_RETRIES = 100_000`):** `NativeConcurrentDict.compute()` accepts a distinct `missing_sentinel` so `update_atomic()` distinguishes absent keys from keys legitimately mapped to `None` without an unsynchronized second lookup. All optimistic CAS loops enforce a bounded cap (`DEFAULT_MAX_RETRIES = 100_000`, chosen to survive pathological 32-thread single-key contention bursts while still failing deterministically rather than livelocking forever on a broken key `__eq__`) with `spin_loop` / `yield_now()` backoff.
- **Thread-Safe HAMT Transients:** `NativePersistentHashMap` uses a 32-way bitmap-indexed trie with `Arc` structural sharing and `HamtNode::Collision` fallback for 64-bit hash collisions. `NativeTransientHashMap` guards updates with an `Arc::ptr_eq` CAS retry loop, preserves original key identity on equal-key updates (Python `dict` semantics), and collapses single-leaf branches on `dissoc()`.

---

## 5. Persistent Structures, Safe-Rust SIEVE/LRU Cache & `asyncio` Bridge

- **`PersistentVector` / `TransientVector`:** 32-way bit-partitioned trie with tail buffer ($O(1)$ amortized `conj`/`pop`, $O(1)$ `as_transient()`/`persistent()`).
- **`STMQueue` / `STMChannel`:** Okasaki two-stack `_PersistentQueue` ($O(1)$ enqueue, $O(1)$ amortized dequeue) with lost-wakeup-free condition synchronization.
- **`ThreadSafeLRUCache` / `@lru_cache` (Safe Rust `NativeLRUCache`):** 16-way sharded $O(1)$ arena-indexed cache supporting **SIEVE** (default, NSDI '24 — updates a single `AtomicBool` visited bit via test-and-test-and-set on cache hit under a **shared read lock**, eliminating write-lock contention on hot keys) and classic **LRU** (`policy="lru"`). Supports optional `ttl` and sliding `tti` (with lazy per-node `Instant::now()` checks inside the lock), unified out-of-lock per-key singleflight coalescing (`py.detach(|| gate.wait())`) for both primitive/tuple and arbitrary `FastKey::Py` keys with `leader_tid` recursive-cycle detection and `clear_epoch` guards, pure read-only `__contains__()`, expired-before-live eviction, and batch APIs (`get_many`, `put_many`, `delete_many`).
- **`AsyncSTMChannel`:** Non-blocking `loop.call_soon_threadsafe` wakeups with cancellation/timeout cascade forwarding so cancelling one waiter never strands other waiting tasks. `async_dosync()` / `@async_atomically` also support `offload="auto"` to automatically offload CPU-heavy transactions to a worker thread pool when running on free-threaded Python.
