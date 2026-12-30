# Atomix Technical Q&A (Free-Threading, PyO3 & Concurrency Internals)

A concise, candid engineering reference answering the toughest questions typically raised by PEP 703 / free-threading authors, CPython core developers, and Rust/PyO3 reviewers.

---

## 1. Why does `NativeSeqLock` wrap a `parking_lot::RwLock<Py<PyAny>>` instead of a classic C torn-read seqlock?

A classic C seqlock lets readers speculatively read a value without a lock and retry if the sequence counter changed. That works for `Copy` POD structs, **not** for refcounted `Py<PyAny>` pointers:
- Speculatively copying a `PyObject*` and calling `Py_INCREF` while a concurrent writer swaps out and `Py_DECREF`s the old object to zero is **use-after-free undefined behavior** unless you use hazard pointers or epoch-based reclamation (which requires `unsafe`).
- Atomix enforces `#![forbid(unsafe_code)]` across the entire Rust crate.
- Therefore, `NativeSeqLock` is explicitly a **sequence-versioned `parking_lot::RwLock<Py<PyAny>>`**: the `AtomicU64` sequence counter gives lock-free version checks (`get_version()`), while the `RwLock` guarantees memory-safe `clone_ref` snapshots with zero `unsafe`.
- **Trade-off:** Concurrent readers still bounce the `RwLock` reader-count cache line on `read()`, rather than being purely wait-free on reads. We consider that a worthwhile trade-off for guaranteed absence of UAF UB on arbitrary Python objects.

---

## 2. Why is `DEFAULT_MAX_RETRIES = 100_000` in `NativeConcurrentDict`?

`NativeConcurrentDict` never executes Python `__eq__` or user callbacks while holding a shard `RwLock` (preventing re-entrant callback deadlocks). Instead, it snapshots matching-hash candidates, compares keys outside the lock, and validates the shard's monotonic `AtomicU64` version on re-acquire.
- Under extreme synthetic contention (e.g., 32 threads hammering a single hot key in a tight loop), a thread can legitimately lose dozens or hundreds of CAS races before winning.
- `100_000` retries with progressive `spin_loop()` / `yield_now()` backoff is large enough that well-behaved workloads never spuriously fail, yet bounded enough that a pathological or non-terminating custom `__eq__` fails deterministically with `RuntimeError` instead of livelocking a worker thread forever.

---

## 3. Why doesn't `ConcurrentDict` beat a bare Python 3.14t `dict` on simple read-heavy `d[k]` lookups?

CPython 3.13t/3.14t already gives built-in `dict` **per-object critical sections** (`Py_BEGIN_CRITICAL_SECTION`) and lock-free optimistic reads on the C fast path, with **zero FFI boundary overhead**.
- For simple `d[k]` reads on a single dict, crossing the Python -> PyO3 FFI boundary costs more than CPython's own inline dict lookup.
- Where `NativeConcurrentDict` wins decisively over both `Lock + dict` and bare `3.14t dict`:
  1. **Atomic read-modify-write (`compute`, `update_atomic`, `put_if_absent`, `compare_and_swap`)**: bare `dict` cannot do compound check-then-act atomically — you MUST wrap it in a `threading.Lock`, which immediately serializes all threads.
  2. **Heavy write contention (50R/50W across 8+ threads)**: 64 cache-line-padded Rust shards + unboxed `StoredVal` primitives (`int`, `float`, `bool`, `None`, `str`) avoid both single-dict critical-section contention and `Py_INCREF`/`Py_DECREF` cache-line ping-pong.
  3. **Safe concurrent iteration (`snapshot()` / `items()`)**: bare `dict` raises `RuntimeError: dictionary changed size during iteration` when mutated concurrently.

That is why `benchmarks/bench_nogil.py --vs-stdlib` always publishes a **3-way comparison** (`Lock + stdlib` vs bare `3.14t dict` vs `Atomix`) rather than hiding bare `dict`.

---

## 4. How does `StoredVal` avoid CPython refcount contention without breaking Python semantics?

In free-threaded CPython, reading a shared `PyObject` from 8+ threads hammers its atomic `ob_refcnt` cache line even when the container lock is sharded.
- `StoredVal` unboxes common immutable Python primitives (`i64`, `f64`, `bool`, `None`, and `Arc<str>`) inside Rust.
- Reading or overwriting an unboxed `int`/`float`/`bool`/`str` touches **zero** shared `PyObject` refcounts inside the shard, and `FastKey` matches `str` and `i64` keys directly without calling Python `__eq__`.
- **Exact Python equality preserved:** Because Python defines `1 == True == 1.0`, `FastKey::fast_eq` only short-circuits inside the lock when **both** keys are `FastKey::Str` or **both** keys are `FastKey::Int`. Any comparison involving `bool`, `float`, or custom objects (`FastKey::Py`) falls back to out-of-lock Python `__eq__`.

---

## 5. Why does `AtomicCounter.handle()` exist?

Even when `AtomicCounter` stores a cache-line-padded Rust `AtomicI64`, calling `counter.inc()` from 8–32 Python threads still executes `Py_INCREF`/`Py_DECREF` on the **same Python wrapper object** (`counter`) on every method call.
- `counter.handle()` returns a tiny per-thread PyO3 object (`AtomicIntHandle`) holding an `Arc<PaddedAtomicI64>` pointing to the exact same underlying hardware `AtomicI64`.
- Each worker thread gets its own uncontended `PyObject` refcount while sharing the exact same atomic integer in Rust, unlocking near-linear scaling across threads.

---

## 6. How does `NativeLRUCache` scale reads without taking a write lock on cache hits?

Classic LRU caches must move a node to the head of a doubly linked list on every read, which forces an **exclusive write lock** even on 100% read hits.
- `NativeLRUCache` defaults to the **SIEVE** eviction policy (NSDI '24): each cache slot carries an `AtomicBool` `visited` flag.
- On a cache hit (without sliding TTI), the reader acquires a **shared read lock** (`parking_lot::RwLock::read()`) and flips `visited.store(true, Ordering::Relaxed)` if it was `false` — zero pointer relinking and zero exclusive write-lock contention on hot keys.
- Classic `policy="lru"` is also available when strict LRU eviction order is required.
- Singleflight (`get_or_compute`) releases the GIL via `py.detach(|| gate.wait())` while follower threads wait for the leader's factory call, so it is deadlock-free on both GIL and No-GIL builds.

---

## 7. How does Atomix handle Python 3.14t `thread_inherit_context=1`?

Free-threaded Python 3.14t enables `sys.flags.thread_inherit_context == 1` by default, meaning newly spawned `threading.Thread`s inherit a copy of the parent's `contextvars.Context`.
- If a thread is spawned inside an active `dosync` transaction, it would otherwise inherit the parent's `ContextVar` transaction pointer and silently mutate the parent's read/write log.
- Atomix records both `_owner_thread_id = threading.get_ident()` and `_owner_task = asyncio.current_task()` on every `Transaction`. `_get_current_transaction()` returns `None` for any child thread, and `Transaction._check_active()` raises `TransactionStateException` if an `asyncio` child task attempts to touch a parent transaction.

---

## 8. When should I *not* use Atomix?

- **Single-threaded or GIL-enabled Python (`3.13` / `3.14` with GIL=1):** You will not see multi-core speedups; plain Python `dict` and `functools.lru_cache` are faster for single-threaded workloads.
- **Simple CRUD backed by Postgres/Redis:** Database transactions already handle durability and cross-process consistency.
- **Heavy STM transactions with I/O inside the loop:** Keep STM transactions short, in-memory, and defer side effects via `@io` / `on_commit()`.
