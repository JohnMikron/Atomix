# Changelog

All notable changes to this project will be documented in this file.

## [5.1.1] - 2026-12-31

### Security
- **Upgraded `pyo3` to `0.30.1` (`rust/Cargo.toml`, `rust/Cargo.lock`)**: Resolves `GHSA-36hh-v3qg-5jq4` (`CVSS 8.7 HIGH` in `pyo3 < 0.29.0`) with zero advisories verified by `cargo audit`.
- **Added `cargo-audit` Security Gate (`.github/workflows/test.yml`)**: Pinned `rustsec/audit-check` to a 40-character commit SHA so every push and PR audits `rust/Cargo.lock`.

### Performance
- **Zero-Wrapper-Frame Direct Rust Method Binding (`atomix_stm/concurrent.py`, `rust/src/lru_cache.rs`, `rust/src/concurrent_dict.rs`)**:
  - Added `__getitem__`, `__setitem__`, `__delitem__`, `__contains__` to `NativeLRUCache` and `NativeConcurrentDict`, and bound hot methods directly to PyO3 C methods across `ThreadSafeLRUCache`, `@lru_cache`, `ConcurrentDict`, `AtomicInt`, `AtomicIntHandle`, and `AtomicBool` when `_native` is active.
  - **`AtomicCounter.handle()` / `AtomicCounter` (8T `3.14.5t` No-GIL)**: **`28.68M ops/s`** (**169.62x** vs `Lock + int`) and **`5.68M ops/s`** shared (**33.61x** vs `Lock + int`, **41.70x** vs Pure Python).
  - **`ThreadSafeLRUCache` (8T `3.14.5t` No-GIL)**: `2.50M` → **`5.16M–5.59M ops/s`** (**17.97x–19.68x** vs `functools.lru_cache`, **38.51x** vs Pure Python).
  - **`ConcurrentDict` (8T `3.14.5t` No-GIL)**: `2.64M` → **`4.88M ops/s`** (80R/20W, **29.53x** vs `Lock + dict`, **4.94x** vs bare `3.14t dict`) and `2.58M` → **`4.02M ops/s`** (50R/50W, **24.47x** vs `Lock + dict`, **5.74x** vs bare `3.14t dict`).
- **ARM64 / Apple Silicon 128-Byte Cache-Line Padding**: Applied `#[cfg_attr(any(target_arch = "aarch64", target_arch = "arm64ec"), repr(align(128)))]` across all 5 Rust concurrency modules (`atomics.rs`, `clock.rs`, `concurrent_dict.rs`, `lru_cache.rs`, `seqlock.rs`) and heap shrinking on `clear()`.

### Fixed
- **`NativeLRUCache` Singleflight on Tuples & Custom Keys (`rust/src/lru_cache.rs`, `rust/src/concurrent_dict.rs`)**: Added `FastKey::Tuple(Box<[FastKey]>)` unboxing for small (`<= 8`) pure `str`/`i64` tuples and unified `FastKey::Py` singleflight with out-of-lock `__eq__` + per-shard `version: AtomicU64` validation, eliminating cache stampedes on multi-arg `@lru_cache` and custom keys while accurately accounting for slow-path expirations.
- **Recursive Same-Key `get_or_compute()` Cycle Guard**: Recorded `leader_tid` (`ThreadId` in Rust, `threading.get_ident()` in Pure Python) on inflight gates so recursive same-thread same-key calls immediately raise `RuntimeError` instead of deadlocking, without leaking poisoned inflight state.
- **Slow-Path Key Uniqueness & `clear_epoch` Guard**: Added per-shard `version: AtomicU64` and `clear_epoch: AtomicU64` (Rust & Pure Python) preventing duplicate keys on concurrent slow-path `put()` and preventing pre-`clear()` in-flight computations from resurrecting into a cleared cache.
- **Per-Node Lazy `Instant::now()` TTL Check**: Checked `node.expires_at` directly inside the lock (calling `Instant::now()` lazily) to eliminate any `has_ttl` read race while keeping zero clock syscalls on no-TTL entries.
- **`StoredVal::Float(NaN)` CAS Identity Parity (`rust/src/concurrent_dict.rs`)**: Kept `NaN` boxed as `Py<PyAny>` so `ConcurrentDict.compare_and_swap()` preserves exact Python object identity (`cur is expected`).
- **Silent Import / Clean Exit (`atomix_stm/coordinator.py`, `atomix_stm/api.py`)**: Defaulted logger level to `logging.WARNING` (honoring `ATOMIX_LOG_LEVEL`) and prevented `_cleanup()` from instantiating `TransactionCoordinator` / spawning `STMReaper` at interpreter exit when STM was never used.
- **Competitor Benchmark Fixes (`benchmarks/bench_competitors.py`)**: Fixed `moka_py` `.set()` call, removed list-comprehension allocation bias in counter benchmark, and added 1 warmup round + 3-round median.
- **Hardening Regression Suite (`tests/test_v5_1_1_hardening.py`)**: Added 7 adversarial multi-threaded tests passing on both Rust and Pure-Python backends (`207/207` Rust, `206 passed / 1 skipped` Pure Python).

## [5.1.0] - 2026-12-30

### Performance Highlights (`v5.0.2` → `v5.1.0`, 8 Threads, Python 3.14.5t `GIL=False`)
- **`AtomicCounter.handle()`**: `2.25M` → **`15.38M ops/s`** (**6.82x** vs `v5.0.2`, **74.75x** vs `Lock + int`).
- **`ThreadSafeLRUCache` / `@lru_cache`** (Safe-Rust SIEVE `RwLock`): `580k` → **`2.50M ops/s`** (**4.31x** vs `v5.0.2`, **9.74x** vs `functools.lru_cache`).
- **`ConcurrentDict`** (unboxed `StoredVal` + `FastKey`): up to **`2.64M ops/s`** (**15.5x–18.9x** vs `Lock + dict`, **2.83x–4.24x** vs bare `3.14t dict`).

### Added
- **Safe-Rust `NativeLRUCache` (`rust/src/lru_cache.rs`, `#![forbid(unsafe_code)]`)**:
  - 16-way sharded $O(1)$ arena/slot-based cache supporting **SIEVE** (default, NSDI '24 — updates `AtomicBool` visited flag under a **shared read lock**, eliminating write-lock contention on hot reads) and classic **LRU** (`policy="lru"`).
  - Supports optional `ttl` and sliding `tti`, unboxed `StoredVal` primitives (`Int`, `Float`, `Bool`, `None`, `Str`), fast `str`/`i64` keys, pure read-only `__contains__()`, expired-before-live eviction, out-of-lock per-key singleflight coalescing (`py.detach(|| gate.wait())`), and batch APIs (`get_many`, `put_many`, `delete_many`).
  - Wired transparently into `ThreadSafeLRUCache` plus a new drop-in `@lru_cache(maxsize=..., ttl=..., policy="sieve")` decorator with `CacheInfo` (`hits`, `misses`, `maxsize`, `currsize`, `evictions`, `expirations`).
- **Unboxed `StoredVal` & `FastKey` + Batch APIs on `ConcurrentDict` (`rust/src/concurrent_dict.rs`)**:
  - Unboxes `int` (`i64`), `float`, `bool`, `None`, and `str` values inside Rust to eliminate `Py_INCREF`/`Py_DECREF` cache-line contention on reads and overwrites, while preserving exact Python equality (`1 == True == 1.0`).
  - Added zero-heap empty shards (plus lazy shard allocation in the pure-Python fallback), `get_or_insert_with()`, and batch operations (`get_many`, `put_many`, `delete_many`).
- **Per-Thread Refcount-Free Counter Handles (`AtomicCounter.handle()` / `AtomicIntHandle`)**:
  - Returns a per-thread PyO3 handle backed by `Arc<PaddedAtomicI64>` pointing to the same underlying hardware `AtomicI64`, eliminating single-`PyObject` refcount contention across 8–32+ free-threaded workers.
- **Ergonomic & Typing Additions**:
  - `atomix_stm/_native.pyi` complete type stubs for the Rust extension module.
  - `assert_nogil_rust()` runtime helper to verify free-threaded Rust execution at startup.
  - `STMAgent.await_value(timeout=..., raise_on_timeout=True)` opt-out flag for callers preferring non-raising timeout checks.
  - `run_concurrent(..., return_exceptions=False)` option matching `asyncio.gather(return_exceptions=True)`.
  - `async_dosync(..., offload="auto")` and `@async_atomically(offload="auto")` to automatically offload to worker threads when running on free-threaded Python.
- **Benchmarks, Examples & Hardening Tests**:
  - 3-way stdlib benchmark mode (`benchmarks/bench_nogil.py --vs-stdlib`: `Lock + stdlib` vs. bare `3.14t dict` vs. `Atomix v5.1.0`).
  - Head-to-head competitor benchmark script (`benchmarks/bench_competitors.py`: `ft_utils`, `cereggii`, `moka-py`, `cachebox`).
  - Concise FastAPI / Python `3.14t` worker example (`examples/fastapi_nogil_demo.py`).
  - Re-entrancy, hot-key tail latency (p95/p99), PyO3 weakref/refcount soak, and stateful model-checking tests (`tests/test_soak_and_reentrancy.py`).
  - Technical Q&A document (`ATOMIX_QA.md`) covering `NativeSeqLock`, `DEFAULT_MAX_RETRIES`, `StoredVal`, `thread_inherit_context=1`, and bare `3.14t dict` trade-offs.

### Changed
- **Enforced `#![forbid(unsafe_code)]`** across the entire Rust crate (`rust/src/lib.rs`) with `cargo clippy --all-targets -- -D warnings` enforced in CI.
- **Exact $O(1)$ Throughput Ring Buffer (`atomix_stm/coordinator.py`)**: Replaced fixed-maxlen commit deques in `ContentionManager` with a 60-slot one-second ring buffer (`_CommitRing`) for accurate throughput metrics at 1M+ ops/s.
- **Strict Static Analysis & Full CI SHA Pinning**: Enabled `mypy --strict` and expanded `ruff` lint rules (`B`, `SIM`, `I`, `UP`, `RUF`) in `pyproject.toml`; pinned all GitHub Actions in `.github/workflows/publish.yml` and `.github/workflows/test.yml` to immutable 40-character commit SHAs.
- **Documentation Precision**: Clarified `NativeSeqLock` as a sequence-versioned `parking_lot::RwLock<Py<PyAny>>`, documented `DEFAULT_MAX_RETRIES = 100_000` rationale, and replaced `"lock-free"` wording on pure-Python paths with `"without user-level locks"`.

## [5.0.2] - 2026-12-27

### Added
- **Layered Documentation (`README.md`, `docs/ARCHITECTURE.md`, `docs/BENCHMARKS.md`)**: Streamlined `README.md` into a concise landing page with absolute GitHub URLs (zero 404s on PyPI), moved deep concurrency internals to `docs/ARCHITECTURE.md`, and published unified, reproducible benchmark tables in `docs/BENCHMARKS.md`.
- **Reproducible `ThreadSafeLRUCache` Benchmark (`benchmarks/bench_nogil.py`)**: Added `bench_lru_cache()` (`ThreadSafeLRUCache` vs. `functools.lru_cache`) and an automated **Atomix Rust vs. Python stdlib** summary table to `--compare-backends`.

### Fixed
- **Rewrote `docs/TUTORIAL.md` for v5**: Replaced outdated v3 `Atom`-inside-`dosync` and `retry()` polling examples with accurate v5 drop-in primitives (`ConcurrentDict`, `AtomicCounter`, `ThreadSafeLRUCache`), `Ref` + `@atomically` + `savepoint()` + deferred `@io`/`on_commit()`, and `asyncio` bridge walkthroughs; removed broken `fastapi_app.py` link.
- **`examples/ecosystem/monitoring.py`**: Caught `CommitException` (inspecting `__cause__`) outside `@atomically` instead of unreachable `ConflictException`/`RetryException` handlers.
- **Release CI Efficiency (`.github/workflows/ci-wheels.yml`)**: Removed duplicate `push: tags: ["v*"]` trigger so `Publish to PyPI` has full macOS runner capacity without contention.

## [5.0.1] - 2026-12-24

### Fixed
- **P0 — Read-Only Snapshot Isolation (Torn & Non-Repeatable Reads)**:
  - Cached read values in `Transaction._read_log` so repeated reads of the same `Ref` within a transaction always return the identical snapshot value.
  - Added immediate conflict detection when reading a `Ref` currently locked for commit by another writer, plus non-blocking `_validate_snapshot_read()` validation for multi-Ref read-only commits so cross-Ref torn reads are impossible while future commits (`> snapshot_version`) never cause false aborts.
- **P1 — `ConcurrentDict.update_atomic()` TOCTOU Race & `get_or_insert()` Safety**:
  - Added `missing_sentinel` parameter to Rust `NativeConcurrentDict.compute()` and passed `_MISSING` from `ConcurrentDict.update_atomic()`, eliminating the unsynchronized `key not in self` check and accurately distinguishing absent keys from keys mapped to `None`.
  - Fixed `ConcurrentDict.get_or_insert()` retry loop so concurrent `pop()` races can never raise a spurious `KeyError`.
- **P1 — `AsyncSTMChannel` Lost Wakeups on Cancellation / Timeout**:
  - Added wakeup cascade in `_wake_getters()` / `_wake_putters()` and `send()` / `receive()` `finally:` blocks so cancelling or timing out one waiter automatically forwards the notification to the next waiting task.
- **P1 — `NativeTransientHashMap` Lost-Update Race (`rust/src/hamt.rs`)**:
  - Added `Arc::ptr_eq` CAS retry loop in `NativeTransientHashMap.assoc()` and `dissoc()` so concurrent mutations cannot silently lose updates or corrupt `size`.
  - Preserved original key identity on equal-key updates (matching Python `dict` semantics) in both Rust `hamt.rs` and Python `PersistentHashMap`, and collapsed single-leaf `Branch` nodes back into `Leaf` in `HamtNode::dissoc()`.
- **P2 — Telemetry Accuracy (`stats["throughput"]` & Read-Only Commits)**:
  - Fixed `ContentionManager.get_throughput()` to measure actual **commits/sec** (including lock-free thread-local commit timestamps) instead of conflicts/sec.
  - Fixed `TransactionCoordinator.get_stats()` so `total_commits` and `commits` accurately include read-only transactions.
- **P2 — `STMReaper` Premature Eviction of Long-Running Snapshots**:
  - Stored per-transaction snapshot deadlines honoring each transaction's configured `timeout` (+30s grace) instead of a hardcoded 60s reaper timeout.
- **P2 — `ThreadSafeLRUCache` TTL, Singleflight & Membership Hardening**:
  - Purged expired entries inside a shard **before** evicting any live entry on capacity overflow (recording `_expirations` accurately instead of `_evictions`).
  - Added per-key singleflight coalescing in `get_or_compute()` to prevent cache stampedes under concurrent misses, made `__contains__()` pure read-only (no LRU mutation or hit/miss stat inflation), added `ttl <= 0` validation to `put()` and `get_or_compute()`, and excluded expired entries from `__len__()`.
- **P2 — Release Matrix & CI Hardening (`.github/workflows/publish.yml`, `ci-wheels.yml`)**:
  - Added native **Linux ARM64 (`aarch64` / `ubuntu-24.04-arm`)** wheels for `3.13`, `3.13t`, `3.14`, `3.14t` (AWS Graviton & Apple Silicon Docker).
  - Removed hardcoded `"5.0.0"` version in pure-Python fallback wheel builders (now dynamically read via `tomllib`).
  - Increased macOS wheel timeout to 60 minutes, removed `continue-on-error: true` so releases never silently omit `cp313t` macOS ARM64 wheels, and added per-wheel isolated (`python -I -m pytest`) smoke + test gates before PyPI upload.
- **P2 — `run_concurrent()` Exception Propagation**:
  - `run_concurrent()` now propagates task exceptions instead of silently swallowing them and returning `None`.
- **P3 — Concurrency, Primitives, API & Cleanups**:
  - Added async owner-task guard in `Transaction` to prevent child tasks spawned via `asyncio.create_task()` inside `@async_atomically` from silently mutating the parent transaction, added OS thread-ID ownership guard in `_get_current_transaction()` to protect against Python 3.14t's default `thread_inherit_context=1` `ContextVar` inheritance into spawned `threading.Thread`s, and removed unused `_tx_context` in `versioning.py`.
  - Switched `STMVar.binding()` to `contextvars.ContextVar` for proper `asyncio.Task` isolation.
  - Guaranteed strict per-agent FIFO execution order in `STMAgent`, automatically recreated `_agent_pool` if previously shut down, and raised `TimeoutException` when `STMAgent.await_value(timeout)` expires with pending actions.
  - Fixed `get_snapshot_at()` to check the current committed `(ref._version, ref._value)` first, `get_history(ref, limit=0)` to return `[]`, and nested `transaction()` to call `_check_active()`.
  - Preserved `_json_encoder` across `PersistentHashMap.assoc()`/`dissoc()` and `PersistentVector.pop()`.
  - Fixed `RWLock` timeout reset on spurious wakeups, moved pure-Python `SeqLock.cas()`/`cas_value()` `__eq__` evaluation outside `_write_lock`, and avoided allocating unused Python locks / `AtomicCounter` when the Rust backend is active.
  - Added bounded retry caps + `yield_now()` backoff to `NativeConcurrentDict` (`set`, `put_if_absent`, `compare_and_swap`, `pop`, `compute`).
  - Separated `extension_gil_used` from `runtime_gil_enabled` (`sys._is_gil_enabled()`) in `get_backend_info()`, exported `FastPersistentHashMap` / `FastTransientHashMap` from `atomix_stm.core`, removed dead coordinator attributes, and tightened `mypy` settings in `pyproject.toml`.

## [5.0.0] - 2026-12-24

### Added
- **Optional Native Rust Accelerator (`atomix_stm._native`)**: PyO3 + maturin extension built with `#[pymodule(gil_used = false)]` for Python 3.13t/3.14t free-threading (`NativeClock`, `NativeTxIdGenerator`, `NativeAtomicInt`, `NativeAtomicBool`, `NativeSeqLock`, `NativeConcurrentDict`, `NativePersistentHashMap`, `NativeTransientHashMap`) with automatic pure-Python fallback (`atomix_stm/_backend.py`, `get_backend_info()`, `ATOMIX_DISABLE_NATIVE=1`).
- **Drop-In Free-Threading Primitives (`atomix_stm/concurrent.py`)**: Added `ConcurrentDict` (64-way sharded `MutableMapping` with snapshot iteration, `put_if_absent`, `get_or_insert`, `compare_and_swap`, `compute` + `REMOVE` sentinel, `update_atomic`), `AtomicInt`, `AtomicCounter`, `AtomicBool`, and `ThreadSafeLRUCache` (sharded LRU with optional TTL and atomic telemetry).
- **Native `asyncio` Bridge (`atomix_stm/async_stm.py`)**: Added `async_dosync`, `@async_atomically` (with optional worker-thread `offload=True`), `AsyncSTMPromise`, and `AsyncSTMChannel` using `loop.call_soon_threadsafe` with zero polling and zero lost wakeups.
- **Post-Commit Hook API**: Added `on_commit(fn, *args, **kwargs)` for safe deferred side effects that respect retries, aborts, and `savepoint()` rollbacks.
- **Honest Free-Threading Benchmark Suite**: Added `benchmarks/bench_nogil.py` with multi-account transfers, 90/10 MVCC config reads, `ConcurrentDict` vs locked `dict`, `AtomicCounter`, persistent collections scaling, and `--compare-backends`.
- **Dual-Mode CI & Wheel Matrix**: Added `.github/workflows/ci-wheels.yml` testing Pure Python and compiled Rust wheels across `3.13`, `3.13t`, `3.14`, `3.14t` plus a `py3-none-any` pure-Python fallback wheel.
- **Expanded Verification Suite**: Added `tests/test_audit_fixes.py` and `tests/test_v5_concurrency_stress.py` (167 total tests passing).

### Changed
- **Breaking Semantic Improvement (`@io`)**: `@io`-decorated functions called inside an active STM transaction now defer execution until **after** the transaction durably commits (returning `None` inside the transaction) instead of executing immediately during speculative attempts, eliminating duplicate side effects on retries or aborts.
- **Sharded Coordinator & Lock-Free Hot Paths**: Sharded active transactions and MVCC snapshots across 64 buckets with lock-free $O(1)$ `get_retention_bound()`, moved telemetry counters and latency ring buffers to lock-free thread-local storage, and added a lock-free read-only transaction commit fast path.
- **ContextVar Transaction Context**: Switched active transaction tracking in `versioning.py` from `threading.local()` to `contextvars.ContextVar` to isolate both OS threads and concurrent `asyncio.Task`s.
- **True 32-Way Trie & $O(1)$ Transients**: Rewrote `PersistentVector` / `TransientVector` as a 32-way bit-partitioned trie with tail buffer and `TransientHashMap` with path-owned HAMT copy-on-write ($O(1)$ `as_transient()` / `persistent()`).
- **$O(1)$ Persistent `STMQueue`**: Replaced $O(N)$ list slicing in `STMQueue` with an Okasaki two-stack `_PersistentQueue`.

### Fixed
- **CRITICAL AB-BA Deadlock in TL2 Fine-Grained Commit**: Replaced lock-acquiring read-set validation with non-blocking `_validate_read_version` + `_commit_lock_owner`, preventing deadlocks on crossed read/write sets and eliminating write skew.
- **MVCC Default History Bug**: Enabled MVCC history recording by default (`min_history=1`, recording whenever `max_history > 0`), respected `get_retention_bound()` in `_trim_history_unlocked`, and explicitly handled `HistoryExpiredException` in `dosync()`.
- **Memory Leaks**: Switched `TransactionCoordinator._refs` to `weakref.WeakValueDictionary` (with `__weakref__` on `Ref`), cleaned up `_access_patterns`/`_contention_scores` on unregister, and unregistered old `STMReaper` `atexit` hooks in `reset()`.
- **`Ref._commit_value` SeqLock Race & `Ref.reset` MVCC Ordering**: Moved `_seqlock.write(value)` inside `Ref._lock` and minted version stamps inside `Ref._lock` in `reset()`.
- **WeakRef GC Race During Active Transactions**: Transactions now retain strong references to touched `Ref`s until commit completes.
- **Post-Commit Hook Exception Handling**: Moved watcher and post-commit hook execution outside the commit `try/except` so hook errors never corrupt a `COMMITTED` transaction to `ABORTED` or trigger illegal retries.
- **Truly Transactional `STMPromise` & `STMQueue`/`STMChannel`**: Backed `STMPromise` with `Ref` + post-commit notification and fixed the lost-wakeup race in `STMQueue.get()`.
- **Stats & README Alignment**: Added `commits`, `avg_latency_ms`, `p50_latency_ms`, `p99_latency_ms`, and `native_backend` keys to `get_stm_stats()`.

## [4.4.0] - 2026-09-08

### Added
- **TL2 Fine-Grained Concurrent Commits**: Replaced the global coarse serial commit lock with canonical sorted per-Ref lock acquisition (`sorted_ref_ids = sorted(write_set)`), enabling transactions touching disjoint `Ref` sets to commit in parallel across CPU cores with zero deadlocks.
- **Savepoints & Partial Rollback**: Added `savepoint()`, `SavepointContext`, and `SavepointRollbackException` supporting speculative execution branches and failure isolation without aborting the parent transaction.
- **Clojure-Style Transients**: Added `TransientVector` and `TransientHashMap` with `.as_transient()` on persistent structures, enabling high-performance $O(1)$ batch mutations before freezing with `.persistent()`.
- **`STMPromise` Primitive**: Added write-once atomic async resolution with timeouts and STM integration.
- **`STMChannel` Primitive**: Added bounded Go/Clojure core.async style message passing channels with backpressure and retry semantics.
- **Latency Profiling Telemetry**: Added `avg_latency_ms`, `p50_latency_ms`, and `p99_latency_ms` to `get_stm_stats()`.
- **Ecosystem Monitoring Module**: Added `examples/ecosystem/monitoring.py` providing the `STMMonitor` class.
- **Test Suite Expansion**: Added `tests/test_v44_advancements.py` with full coverage for parallel commits, transients, savepoints, channels, promises, and telemetry.

### Fixed
- **GitHub Actions Setup Python CI Bug (#38)**: Corrected corrupted/invalid commit SHA in workflows (`.github/workflows/python-package.yml` and `test.yml`) to verified `actions/setup-python` v5.6.0.
- **Benchmark Code Quality**: Eliminated all unused imports and formatting lint issues in `benchmarks/benchmark_stm.py` and `compare_locks_vs_stm.py`.
- **PEP 621 Build Compliance**: Modernized `pyproject.toml` with `license = "MIT"` to eliminate build deprecation warnings.
- **CI Linter & Formatter Stability**: Added explicit `[tool.ruff]` configuration in `pyproject.toml` and standardized documentation code block formatting to maintain seamless compatibility with Ruff 0.16+.

## [4.3.0] - 2026-06-03

### Fixed (hardening pass)
- **`total_conflicts` diagnostic silently broken**: The counter was wired to
  `TransactionCoordinator.prepare_commit`, but the live commit path uses
  `Transaction._prepare_inside_lock`, which never incremented it. Result:
  0 conflicts reported even under heavy contention. Now incremented at the
  single point of truth - `TransactionCoordinator.record_conflict()` - and
  called from the prepare path that is actually used.
- **Dead code removed**: `Transaction._prepare()` and
  `TransactionCoordinator.prepare_commit()` were never called from anywhere. Both removed.
- **Reaper shutdown `ValueError: I/O operation on closed file`**: The
  `atexit` race between the Reaper stop and the logging module's own
  teardown was spamming stack traces to the user's terminal. Fixed at
  three layers: a custom `_SafeStreamHandler` that swallows stream errors
  in both `emit` and `handleError`; `_safe_log_info` / `_safe_log_debug`
  / `_safe_log_warning` / `_safe_log_error` helpers used in the Reaper
  loop and `_cleanup`; and the `STMReaper` no longer touches `logger` for
  shutdown bookkeeping.
- **`STMReaper.stop()` could hang the join for the full interval**: The
  loop used `time.sleep(interval)`, so `stop()` with the production
  5-second interval had to time out the 2-second join before reporting
  "stopped" while the reaper was still alive. Replaced with
  `threading.Event.wait()` for interruptible sleep; `stop()` now returns
  in <10 ms even with a 60 s interval and reports the actual thread state
  via its `bool` return value.
- **Honest concurrency model documentation**: The Concurrency model in the
  README and module docstrings now accurately describes the synchronization
  mechanisms. Reads scale, write commits serialize on a single global coordinator lock.

### Added
- New `tests/test_v44_fixes.py` regression suite covering
  conflict counter accuracy, Reaper shutdown safety on closed streams,
  Reaper responsiveness with long intervals, dead-code absence, and
  documentation accuracy.
- Added `tests/test_stm_concurrency.py` stress test validating that the
  serial commit lock prevents lost updates.
- Modularized package split to improve project structure.

## [4.2.0] - 2026-05-28

### Fixed
- **CRITICAL: `Ref._commit_value` race condition**: `old_value` was read before acquiring the lock - now safely read inside the lock.
- **`Ref.read()` missing catch**: Now catches `TimeoutException` and falls back to lock-based read, matching `deref()` behavior.
- **`HistoryManager.compute_max_history` rate calc**: Used fixed 60.0s divisor - now uses actual elapsed time from first access.
- **`PersistentHashMap.__getitem__` None bug**: Previously raised `KeyError` for keys storing `None` - now uses sentinel-based detection.
- **`Atom.compare_and_set` tight coupling**: Added `SeqLock.cas_value()` public API - no more direct access to `_write_lock`/`_value`/`_sequence`.
- **`_cleanup()` silenced errors**: Now logs cleanup errors via `logger.debug()`.
- **`QueueClosedException` not exported**: Added to `core.__all__` and `__init__.py`.
- **`__init__.py` missing 14 exports**: Synced with full `core.__all__` (added `io`, `ensure`, `commute`, `Snapshot`, `get_snapshot_at`, `dump_stm_stats`, `get_history`, `run_concurrent`, `SpinLock`, `SeqLock`, `RWLock`, `ContentionManager`, `HistoryManager`, `STMReaper`).

### Added
- `SeqLock.cas_value()` - value-only CAS with identity/equality comparison.
- New `tests/test_v42_fixes.py` regression test suite.

## [4.1.0] - 2026-05-20

### Fixed
- **SeqLock.read() unbounded busy-wait**: Added `max_spins=10000` upper bound with `TimeoutException` to prevent infinite hang under extreme contention.
- **_notify_watchers exception silencing**: Both `Ref._notify_watchers` and `Atom._notify_watchers` now log warnings via `logger.warning()` instead of silently swallowing errors.
- **Ref.deref() broad except**: Now catches both `HistoryExpiredException` and `TimeoutException` explicitly, matching new SeqLock behavior.
- **Atom.swap tight coupling**: Added `read_seq()` and `read_value()` public API to `SeqLock`. `Atom.swap()` now uses these instead of accessing private `_sequence`/`_value`.
- **STMReaper graceful shutdown**: `STMReaper.stop()` now calls `self.join(timeout=2.0)` to wait for thread exit before logging.
- **Ref.__del__ bare except**: Changed from `except:` to `except Exception:`.
- **monitoring.py broken import**: Fixed `ConflictError` - `ConflictException` (correct public API name).
- **Unnecessary `# type: ignore`**: Removed from `Ref.value` property, `Atom.reset()`, and `Atom.compare_and_set()`.

### Added
- `SeqLock.read_seq()` and `SeqLock.read_value()` public API methods.
- New `tests/test_v41_fixes.py` regression test suite.

## [4.0.0] - 2026-05-10

### Fixed
- **Module docstring version mismatch**: Docstring now correctly points to v4.0.0.
- **Floating `# type: ignore` comments**: Removed misplaced comments.
- **Bare `except:` in `_cleanup()`**: Changed to `except Exception:` so `SystemExit` and `KeyboardInterrupt` propagate correctly.
- **`Atom.swap()` double-read race condition**: Removed redundant write lock acquisition during optimistic reads.
- **Nested `transaction()` depth corner case**: Inner transaction contexts now correctly reuse outer contexts instead of committing prematurely.
- **Unnecessary `# type: ignore` on `defaultdict` assignments**: Changed bare `# type: ignore` to targeted type annotations.

### Changed
- **Version bump to 4.0.0** across all modules and documentation.

### Added
- New `tests/test_v4_fixes.py` covering all 6 bug fixes.

## [3.3.5] - 2026-04-15

### Fixed
- `SeqLock.read()` spinloop GIL safety under high contention using exponential backoff.
- `VersionStamp` ordering issue, focusing on `logical_time` over `physical_time` to prevent false conflict detection.
- `Atom.swap()` encapsulation violation, by introducing `SeqLock.cas()`.
- `STMQueue.put()` and `get()` busy wait loops removed in favor of explicit `wait()` blocks outside of transactions.
- `dosync` snapshot unregistration drift bug fixed during retries.
- `HistoryManager` now caches the `psutil` lazy import to improve performance.
- `PersistentHashMap` hash collision handling using recursive sub-tries and depth tracking.

### Added
- 5 new test classes validating `VersionStamp`, `SeqLock` GIL safety, `HistoryExpiredException`, `dosync` snapshots, and sub-trie collisions.

## [3.3.4] - 2026-04-05

### Fixed
- Removed all stray/floating `# type: ignore` comments.
- Eliminated `old_tx`/`existing_tx` redundant alias in `dosync()`.
- Fixed `TestSTMAvanced` -> `TestSTMAdvanced` class name typo.
- Removed `dosync` double-wrapping in `examples/basic_usage.py`.
- Aligned Python version references to 3.13+ across README.
- Added missing changelog entries.

### Removed
- Removed legacy `setup.py` in favor of `pyproject.toml`.

## [3.3.3] - 2026-03-25

### Fixed
- Removed duplicate `self._start_time` assignment in `_reset_for_retry()`.
- Removed redundant `import random` inside `Atom.swap()`.
- Consolidated `old_tx` / `existing_tx` lookups in `dosync()`.
- Fixed misindented `# type: ignore` comments.
- Fixed late-binding closure bug.

### Changed
- Refactored `benchmarks/benchmark_stm.py` for realistic contention simulation.

### Added
- GitHub Actions CI pipeline.

## [3.3.2] - 2026-03-20

### Changed
- Finalized hardening and synchronized project-wide version to 3.3.2.
- Audited API imports and exports.

## [3.3.1] - 2026-03-15

### Fixed
- **dosync context restoration**: Fixed bug where existing transaction context was lost after a `dosync` block.
- **Atom.swap livelock**: Implemented exponential backoff with jitter in `Atom.swap`.
- **PersistentHashMap.contains**: Corrected logic to properly detect `None` values.
- **_trim_history reentrancy**: Removed redundant lock acquisition.
- **psutil performance**: Optimized `psutil` import to be lazy-loaded.

### Changed
- **Public API**: Renamed internal `_transaction` to public-ready `transaction` context manager.

### Removed
- Removed legacy `Atomix.py` root file.
- Cleaned up development and linting scripts from the repository.

### Added
- Comprehensive `docs/TUTORIAL.md` and `docs/COMPARISON.md`.
- New ecosystem examples: FastAPI, Flask, Monitoring, and Structured Concurrency.
- `py.typed` marker for PEP 561 compliance.
