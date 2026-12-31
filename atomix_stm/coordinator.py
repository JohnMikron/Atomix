import atexit
import itertools
import logging
import os
import random
import sys
import threading
import time
import weakref
from collections import defaultdict, deque
from typing import Any, Optional

from ._backend import HAS_NATIVE
from ._backend import NativeClock as _NativeClock
from ._backend import NativeTxIdGenerator as _NativeTxIdGenerator
from .versioning import VersionStamp

PY_VERSION = sys.version_info
PYTHON_3_13_PLUS = PY_VERSION >= (3, 13)

try:
    NO_GIL_ENABLED = not sys._is_gil_enabled()
except AttributeError:
    NO_GIL_ENABLED = os.getenv("PYTHON_GIL") == "0"

_NUM_SHARDS = 64
_SHARD_MASK = _NUM_SHARDS - 1
_INF_LOGICAL_TIME = (1 << 63) - 1


class _SafeStreamHandler(logging.StreamHandler[Any]):
    """Logging handler safeguarding against closed files during interpreter shutdown."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            super().emit(record)
        except (ValueError, OSError):
            pass

    def handleError(self, record: logging.LogRecord) -> None:
        return


logger = logging.getLogger("atomix_stm.core")
_env_log_level = os.getenv("ATOMIX_LOG_LEVEL", "WARNING").upper()
logger.setLevel(getattr(logging, _env_log_level, logging.WARNING))

if not logger.handlers:
    handler = _SafeStreamHandler()
    handler.setFormatter(
        logging.Formatter("[%(asctime)s] %(name)s [%(levelname)s] %(message)s")
    )
    logger.addHandler(handler)


def _safe_log(level: int, msg: str) -> None:
    try:
        logger.log(level, msg)
    except (ValueError, OSError):
        pass


def _safe_log_info(msg: str) -> None:
    _safe_log(logging.INFO, msg)


def _safe_log_debug(msg: str) -> None:
    _safe_log(logging.DEBUG, msg)


def _safe_log_warning(msg: str) -> None:
    _safe_log(logging.WARNING, msg)


def _safe_log_error(msg: str) -> None:
    _safe_log(logging.ERROR, msg)


class _ThreadLocalStats:
    """Zero-lock per-thread counters and latency ring buffer aggregated on demand."""

    __slots__ = (
        "aborts",
        "commits",
        "conflicts",
        "latencies",
        "transactions",
    )

    def __init__(self) -> None:
        self.transactions: int = 0
        self.commits: int = 0
        self.aborts: int = 0
        self.conflicts: int = 0
        self.latencies: deque[float] = deque(maxlen=256)

    def reset(self) -> None:
        self.transactions = 0
        self.commits = 0
        self.aborts = 0
        self.conflicts = 0
        self.latencies.clear()


class _CommitRing:
    """Fixed 60 one-second ring buckets for O(1)-memory exact throughput at 1M+ ops/s."""

    __slots__ = ("_counts", "_secs")

    def __init__(self) -> None:
        self._secs: list[int] = [0] * 60
        self._counts: list[int] = [0] * 60

    def record(self, now_sec: int) -> None:
        idx = now_sec % 60
        if self._secs[idx] == now_sec:
            self._counts[idx] += 1
        else:
            self._secs[idx] = now_sec
            self._counts[idx] = 1

    def count_since(self, min_sec: int) -> int:
        total = 0
        secs = self._secs
        counts = self._counts
        for i in range(60):
            if secs[i] >= min_sec:
                total += counts[i]
        return total

    def reset(self) -> None:
        for i in range(60):
            self._secs[i] = 0
            self._counts[i] = 0


class _ThreadLocalContentionStats:
    """Per-thread uncontended commit counter and 60-bucket throughput ring without user-level locks."""

    __slots__ = ("commit_ring", "commits")

    def __init__(self) -> None:
        self.commits: int = 0
        self.commit_ring = _CommitRing()


class ContentionManager:
    """Adaptive contention management preventing livelock without user-level locks on uncontended commits."""

    def __init__(
        self,
        base_backoff: float = 0.0001,
        max_backoff: float = 0.1,
        jitter_factor: float = 0.3,
        enable_priority: bool = True,
        throughput_window: float = 60.0,
    ) -> None:
        self._base_backoff = base_backoff
        self._max_backoff = max_backoff
        self._jitter_factor = jitter_factor
        self._enable_priority = enable_priority
        self._throughput_window = throughput_window
        self._contention_scores: dict[int, int] = defaultdict(int)
        self._contention_lock = threading.RLock()
        self._global_contention = 0
        self._total_retries = 0
        self._total_commits = 0
        self._history_window: deque[float] = deque(maxlen=1000)
        self._commit_ring = _CommitRing()
        self._max_history = 1000
        self._last_throughput = 0.0
        self._tls = threading.local()
        self._tls_lock = threading.Lock()
        self._tls_list: list[_ThreadLocalContentionStats] = []

    def _get_tls(self) -> _ThreadLocalContentionStats:
        stats: Optional[_ThreadLocalContentionStats] = getattr(self._tls, "stats", None)
        if stats is None:
            stats = _ThreadLocalContentionStats()
            self._tls.stats = stats
            with self._tls_lock:
                self._tls_list.append(stats)
        return stats

    def _sum_total_commits(self) -> int:
        with self._tls_lock:
            tls_total = sum(s.commits for s in self._tls_list)
        return self._total_commits + tls_total

    def record_conflict(self, ref_ids: set[int], retry_count: int = 0) -> float:
        with self._contention_lock:
            self._global_contention += 1
            self._total_retries += 1
            max_score = 0
            for ref_id in ref_ids:
                self._contention_scores[ref_id] += 1
                max_score = max(max_score, self._contention_scores[ref_id])
            self._history_window.append(time.time())
            total = self._sum_total_commits() + self._total_retries
            intensity = (self._total_retries / total) if total > 0 else 0.0

        exponent = min(max_score + retry_count, 15)
        backoff = self._base_backoff * (2**exponent)
        backoff = min(backoff, self._max_backoff)
        effective_jitter = self._jitter_factor * (1.0 + intensity)
        jitter = backoff * effective_jitter * random.random()
        return float(min(backoff + jitter, self._max_backoff))

    def record_success(self, ref_ids: set[int]) -> None:
        now_sec = int(time.time())
        # Fast path: no user-level lock acquisitions when there is no active contention.
        if not self._global_contention and not self._contention_scores:
            tls = self._get_tls()
            tls.commits += 1
            tls.commit_ring.record(now_sec)
            return
        with self._contention_lock:
            self._total_commits += 1
            self._commit_ring.record(now_sec)
            if self._global_contention > 0:
                self._global_contention -= 1
            for ref_id in ref_ids:
                score = self._contention_scores.get(ref_id, 0)
                if score > 1:
                    self._contention_scores[ref_id] = score - 1
                elif score == 1:
                    self._contention_scores.pop(ref_id, None)

    def remove_ref(self, ref_id: int) -> None:
        with self._contention_lock:
            self._contention_scores.pop(ref_id, None)

    def get_contention_level(self) -> float:
        with self._contention_lock:
            total = self._sum_total_commits() + self._total_retries
            if total == 0:
                return 0.0
            return min(1.0, self._total_retries / total)

    def get_throughput(self, window_seconds: Optional[float] = None) -> float:
        """Return observed commit throughput (commits/second) via O(1) 60-second ring buckets."""
        window = min(float(window_seconds or self._throughput_window), 60.0)
        if window <= 0:
            return 0.0
        now_sec = int(time.time())
        min_sec = now_sec - int(window) + 1
        with self._contention_lock:
            count = self._commit_ring.count_since(min_sec)
        with self._tls_lock:
            for s in self._tls_list:
                count += s.commit_ring.count_since(min_sec)
        throughput = count / window
        self._last_throughput = throughput
        return throughput

    def should_yield(self, tx_id: int, ref_id: int) -> bool:
        if not self._enable_priority:
            return False
        with self._contention_lock:
            score = self._contention_scores.get(ref_id, 0)
            if score < 3:
                return False
            return (tx_id % (score + 1)) != 0

    def get_backoff_for_retry(self, retry_count: int, ref_ids: set[int]) -> float:
        with self._contention_lock:
            max_score = max(
                (self._contention_scores.get(rid, 0) for rid in ref_ids), default=0
            )
            total = self._sum_total_commits() + self._total_retries
            intensity = (self._total_retries / total) if total > 0 else 0.0

        exponent = min(retry_count + max_score, 15)
        backoff = self._base_backoff * (2**exponent)
        backoff = min(backoff, self._max_backoff)
        effective_jitter = self._jitter_factor * (1.0 + intensity)
        jitter = backoff * effective_jitter * random.random()
        return float(min(backoff + jitter, self._max_backoff))

    def get_metrics(self) -> dict[str, Any]:
        with self._contention_lock:
            return {
                "contention_level": self.get_contention_level(),
                "throughput": self.get_throughput(),
                "total_retries": self._total_retries,
                "total_commits": self._sum_total_commits(),
                "global_contention": self._global_contention,
            }

    def reset(self) -> None:
        with self._contention_lock:
            self._contention_scores.clear()
            self._global_contention = 0
            self._total_retries = 0
            self._total_commits = 0
            self._history_window.clear()
            self._commit_ring.reset()
            self._last_throughput = 0.0
        with self._tls_lock:
            for s in self._tls_list:
                s.commits = 0
                s.commit_ring.reset()


class HistoryManager:
    """
    Adaptive MVCC history retention with 64-way sharded active snapshot tracking
    and O(1) retention-bound calculation without user-level locks.
    """

    def __init__(
        self,
        default_max_history: int = 100,
        min_history: int = 5,
        memory_threshold_percent: float = 80.0,
        access_threshold: int = 100,
    ) -> None:
        self._default_max = default_max_history
        self._min_history = min_history
        self._memory_threshold = memory_threshold_percent / 100.0
        self._access_threshold = access_threshold
        self._psutil_available = False
        try:
            import psutil  # noqa: F401

            self._psutil_available = True
        except ImportError:
            pass
        # Retained attribute for backward compatibility with direct inspection
        self._active_snapshots: dict[int, tuple[VersionStamp, float]] = {}
        self._snapshots_lock = threading.RLock()
        # 64-way sharded snapshot table: tx_id -> (version, start_time, deadline)
        self._snapshot_shards: tuple[
            tuple[threading.Lock, dict[int, tuple[VersionStamp, float, float]]], ...
        ] = tuple((threading.Lock(), {}) for _ in range(_NUM_SHARDS))
        self._shard_mins: list[int] = [_INF_LOGICAL_TIME] * _NUM_SHARDS
        self._access_patterns: dict[int, deque[float]] = {}
        self._patterns_lock = threading.RLock()
        self._cleanups_performed = 0
        self._snapshots_removed = 0
        self._memory_pressure_events = 0

    def register_snapshot(
        self, tx_id: int, version: VersionStamp, timeout: Optional[float] = None
    ) -> None:
        idx = tx_id & _SHARD_MASK
        lock, shard = self._snapshot_shards[idx]
        lt = version.logical_time
        now = time.time()
        # Honor each transaction's configured timeout (+30s grace) so legitimate
        # long-running transactions are never prematurely reaped.
        effective_ttl = max(timeout if timeout is not None else 60.0, 60.0) + 30.0
        with lock:
            shard[tx_id] = (version, now, now + effective_ttl)
            if lt < self._shard_mins[idx]:
                self._shard_mins[idx] = lt

    def unregister_snapshot(self, tx_id: int) -> None:
        idx = tx_id & _SHARD_MASK
        lock, shard = self._snapshot_shards[idx]
        with lock:
            removed = shard.pop(tx_id, None)
            if removed is not None:
                if not shard:
                    self._shard_mins[idx] = _INF_LOGICAL_TIME
                elif removed[0].logical_time <= self._shard_mins[idx]:
                    self._shard_mins[idx] = min(
                        v.logical_time for v, _, _ in shard.values()
                    )

    def get_retention_bound(self) -> int:
        """Exact minimum logical time across all active snapshots without user-level locks."""
        min_time = min(self._shard_mins)
        if min_time == _INF_LOGICAL_TIME:
            # Also honor any directly injected legacy _active_snapshots entries
            if self._active_snapshots:
                with self._snapshots_lock:
                    return min(
                        (v.logical_time for v, _ in self._active_snapshots.values()),
                        default=0,
                    )
            return 0
        return min_time

    def compute_max_history(self, ref_id: int) -> int:
        base = self._default_max
        with self._patterns_lock:
            raw_accesses = self._access_patterns.get(ref_id)
            accesses = tuple(raw_accesses) if raw_accesses is not None else ()
        if len(accesses) > 10:
            elapsed = time.time() - accesses[0]
            if elapsed > 0:
                recent_rate = len(accesses) / elapsed
                if recent_rate > self._access_threshold:
                    base = int(base * 1.5)
        if self._psutil_available:
            try:
                import psutil

                memory_percent = psutil.virtual_memory().percent / 100.0
                if memory_percent > self._memory_threshold:
                    base = max(self._min_history, int(base * 0.5))
                    self._memory_pressure_events += 1
            except (ImportError, AttributeError):
                self._psutil_available = False
        return base

    def record_access(self, ref_id: int) -> None:
        """O(1) bounded access recording without user-level locks on the steady-state hot path."""
        now = time.time()
        accesses = self._access_patterns.get(ref_id)
        if accesses is not None:
            accesses.append(now)
            return
        with self._patterns_lock:
            accesses = self._access_patterns.get(ref_id)
            if accesses is None:
                accesses = deque(maxlen=256)
                self._access_patterns[ref_id] = accesses
            accesses.append(now)

    def remove_ref(self, ref_id: int) -> None:
        with self._patterns_lock:
            self._access_patterns.pop(ref_id, None)

    def cleanup_stale_snapshots(self, timeout: Optional[float] = None) -> int:
        current_time = time.time()
        removed = 0
        for idx, (lock, shard) in enumerate(self._snapshot_shards):
            with lock:
                if not shard:
                    continue
                if timeout is not None:
                    stale = [
                        tx_id
                        for tx_id, (_, start_time, deadline) in shard.items()
                        if current_time - start_time > timeout
                        and current_time > deadline
                    ]
                else:
                    stale = [
                        tx_id
                        for tx_id, (_, _, deadline) in shard.items()
                        if current_time > deadline
                    ]
                if stale:
                    for tx_id in stale:
                        shard.pop(tx_id, None)
                        removed += 1
                    self._shard_mins[idx] = (
                        min(v.logical_time for v, _, _ in shard.values())
                        if shard
                        else _INF_LOGICAL_TIME
                    )
        if self._active_snapshots:
            legacy_timeout = timeout if timeout is not None else 300.0
            with self._snapshots_lock:
                stale_legacy = [
                    tx_id
                    for tx_id, (_, start_time) in self._active_snapshots.items()
                    if current_time - start_time > legacy_timeout
                ]
                for tx_id in stale_legacy:
                    self._active_snapshots.pop(tx_id, None)
                    removed += 1
        self._cleanups_performed += 1
        self._snapshots_removed += removed
        return removed

    def get_stats(self) -> dict[str, Any]:
        active = 0
        for lock, shard in self._snapshot_shards:
            with lock:
                active += len(shard)
        with self._snapshots_lock:
            active += len(self._active_snapshots)
        with self._patterns_lock:
            tracked_refs = len(self._access_patterns)
        return {
            "active_snapshots": active,
            "tracked_refs": tracked_refs,
            "cleanups_performed": self._cleanups_performed,
            "snapshots_removed": self._snapshots_removed,
            "memory_pressure_events": self._memory_pressure_events,
        }

    def reset(self) -> None:
        for idx, (lock, shard) in enumerate(self._snapshot_shards):
            with lock:
                shard.clear()
                self._shard_mins[idx] = _INF_LOGICAL_TIME
        with self._snapshots_lock:
            self._active_snapshots.clear()
        with self._patterns_lock:
            self._access_patterns.clear()
        self._cleanups_performed = 0
        self._snapshots_removed = 0
        self._memory_pressure_events = 0


class STMReaper(threading.Thread):
    """Background daemon thread trimming history versions and cleaning stale snapshots."""

    def __init__(
        self,
        coordinator: "TransactionCoordinator",
        interval: float = 5.0,
        batch_size: int = 100,
    ) -> None:
        super().__init__(name="STM-Reaper", daemon=True)
        self.coordinator = coordinator
        self.interval = interval
        self.batch_size = batch_size
        self._cleanup_count = 0
        self._stop_event = threading.Event()

    def run(self) -> None:
        _safe_log_info("STM Reaper started")
        while not self._stop_event.is_set():
            try:
                self.coordinator.history.cleanup_stale_snapshots()
                refs = self.coordinator.get_refs_snapshot()
                retention_bound = self.coordinator.history.get_retention_bound()
                for i in range(0, len(refs), self.batch_size):
                    batch = refs[i : i + self.batch_size]
                    for ref in batch:
                        try:
                            ref._trim_history(retention_bound)
                        except Exception as e:
                            _safe_log_error(f"Error trimming ref {ref.id}: {e}")
                    if (
                        i > 0
                        and i % (self.batch_size * 2) == 0
                        and self._stop_event.wait(0.001)
                    ):
                        return
                # Release strong references to Refs before sleeping so GC can collect them immediately
                refs = []
                batch = []
                ref = None
                self._cleanup_count += 1
                if self._stop_event.wait(self.interval):
                    return
            except Exception as e:
                _safe_log_error(f"Reaper error: {e}")
                if self._stop_event.wait(self.interval):
                    return

    def stop(self, timeout: float = 2.0) -> bool:
        self._stop_event.set()
        self.join(timeout=timeout)
        _safe_log_info("STM Reaper stopped")
        return not self.is_alive()


class TransactionCoordinator:
    """
    Coordinates transaction execution, registration, clock timing and diagnostics.

    Hot-path operations use hardware atomics (when `_native` is loaded), 64-way
    sharded active transaction/snapshot registries, and per-thread telemetry
    aggregation without user-level locks.
    """

    _instance: Optional["TransactionCoordinator"] = None
    _init_lock = threading.Lock()

    def __new__(cls) -> "TransactionCoordinator":
        with cls._init_lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialize()
            return cls._instance

    def _initialize(self) -> None:
        self._tx_counter = itertools.count(1)
        self._ref_counter = itertools.count(1)
        self._logical_clock = 0
        self._clock_lock = threading.RLock()
        self._native_clock: Any = (
            _NativeClock() if (HAS_NATIVE and _NativeClock is not None) else None
        )
        self._native_tx_gen: Any = (
            _NativeTxIdGenerator()
            if (HAS_NATIVE and _NativeTxIdGenerator is not None)
            else None
        )
        self._refs: weakref.WeakValueDictionary[int, Any] = (
            weakref.WeakValueDictionary()
        )
        self._refs_lock = threading.RLock()
        self._tx_shards: tuple[tuple[threading.Lock, dict[int, Any]], ...] = tuple(
            (threading.Lock(), {}) for _ in range(_NUM_SHARDS)
        )
        self._current_epoch = 0
        self._contention_manager = ContentionManager()
        self._history_manager = HistoryManager()
        self._commit_lock = threading.RLock()
        self._use_fine_grained_commits = True
        self._reaper = STMReaper(self, interval=5.0)
        self._reaper.start()
        atexit.register(self._reaper.stop)

        self._stats_lock = threading.RLock()
        self._stats: dict[str, Any] = {
            "total_transactions": 0,
            "total_commits": 0,
            "total_aborts": 0,
            "total_conflicts": 0,
        }
        self._tls = threading.local()
        self._tls_stats_lock = threading.Lock()
        self._tls_stats_list: list[_ThreadLocalStats] = []
        _safe_log_info("TransactionCoordinator initialized")

    def _get_tls_stats(self) -> _ThreadLocalStats:
        stats: Optional[_ThreadLocalStats] = getattr(self._tls, "stats", None)
        if stats is None:
            stats = _ThreadLocalStats()
            self._tls.stats = stats
            with self._tls_stats_lock:
                self._tls_stats_list.append(stats)
        return stats

    def reset(self) -> None:
        with self._init_lock:
            self._logical_clock = 0
            if self._native_clock is not None:
                self._native_clock.reset()
            self._current_epoch = 0
            with self._refs_lock:
                self._refs.clear()
            for lock, shard in self._tx_shards:
                with lock:
                    shard.clear()
            with self._stats_lock:
                self._stats = {
                    "total_transactions": 0,
                    "total_commits": 0,
                    "total_aborts": 0,
                    "total_conflicts": 0,
                }
            with self._tls_stats_lock:
                for s in self._tls_stats_list:
                    s.reset()
            self._contention_manager.reset()
            self._history_manager.reset()
            if hasattr(self, "_reaper"):
                atexit.unregister(self._reaper.stop)
                if self._reaper.is_alive():
                    self._reaper.stop()
            self._reaper = STMReaper(self, interval=5.0)
            self._reaper.start()
            atexit.register(self._reaper.stop)

    def record_latency(self, latency: float) -> None:
        """Record commit latency sample in O(1) per-thread ring buffer without user-level locks."""
        self._get_tls_stats().latencies.append(latency)

    def new_transaction_id(self) -> int:
        self._get_tls_stats().transactions += 1
        if self._native_tx_gen is not None:
            return int(self._native_tx_gen.next_id())
        return next(self._tx_counter)

    def new_ref_id(self) -> int:
        return next(self._ref_counter)

    def get_logical_time(self) -> int:
        if self._native_clock is not None:
            return int(self._native_clock.now())
        with self._clock_lock:
            return self._logical_clock

    def advance_clock(self) -> int:
        if self._native_clock is not None:
            return int(self._native_clock.advance())
        with self._clock_lock:
            self._logical_clock += 1
            return self._logical_clock

    def get_snapshot_version(self, tx_id: int = 0) -> VersionStamp:
        """Capture current logical clock as a read snapshot without advancing it."""
        return VersionStamp(
            epoch=self._current_epoch,
            logical_time=self.get_logical_time(),
            transaction_id=tx_id,
            physical_time=time.time(),
        )

    def create_version_stamp(self, tx_id: int) -> VersionStamp:
        """Advance logical clock and mint a new monotonic write version stamp."""
        return VersionStamp(
            epoch=self._current_epoch,
            logical_time=self.advance_clock(),
            transaction_id=tx_id,
            physical_time=time.time(),
        )

    def register_ref(self, ref: Any) -> int:
        ref_id = self.new_ref_id()
        with self._refs_lock:
            self._refs[ref_id] = ref
        return ref_id

    def unregister_ref(self, ref_id: int) -> None:
        with self._refs_lock:
            self._refs.pop(ref_id, None)
        self._history_manager.remove_ref(ref_id)
        self._contention_manager.remove_ref(ref_id)

    def get_ref(self, ref_id: int) -> Optional[Any]:
        with self._refs_lock:
            return self._refs.get(ref_id)

    def register_transaction(self, tx: Any) -> None:
        idx = tx.id & _SHARD_MASK
        lock, shard = self._tx_shards[idx]
        with lock:
            shard[tx.id] = tx
        tx_timeout = getattr(tx, "_timeout", None)
        self._history_manager.register_snapshot(
            tx.id, tx.snapshot_version, timeout=tx_timeout
        )

    def unregister_transaction(self, tx_id: int) -> None:
        idx = tx_id & _SHARD_MASK
        lock, shard = self._tx_shards[idx]
        with lock:
            shard.pop(tx_id, None)
        self._history_manager.unregister_snapshot(tx_id)

    def get_active_transactions(self) -> list[Any]:
        result: list[Any] = []
        for lock, shard in self._tx_shards:
            with lock:
                if shard:
                    result.extend(shard.values())
        return result

    def detect_conflicts(
        self,
        tx: Any,
        read_set: dict[int, VersionStamp],
        write_set: set[int],
        touched_refs: Optional[dict[int, Any]] = None,
    ) -> Optional[frozenset[int]]:
        """
        TL2 non-blocking read-set validation.

        Crucially NEVER acquires Ref._lock on read-only refs, eliminating AB-BA
        deadlocks between transactions with crossed read/write sets while also
        detecting concurrent writers (preventing write skew).
        """
        tx_id = getattr(tx, "id", -1)
        conflicting: set[int] = set()
        for ref_id, read_version in read_set.items():
            ref = touched_refs.get(ref_id) if touched_refs is not None else None
            if ref is None:
                ref = self.get_ref(ref_id)
            if ref is None:
                continue
            if not ref._validate_read_version(read_version, tx_id):
                conflicting.add(ref_id)
        return frozenset(conflicting) if conflicting else None

    def record_conflict(self, conflicting_refs: frozenset[int]) -> None:
        self._get_tls_stats().conflicts += len(conflicting_refs)

    def record_commit(self) -> None:
        self._get_tls_stats().commits += 1

    def record_abort(self) -> None:
        self._get_tls_stats().aborts += 1

    @property
    def contention(self) -> ContentionManager:
        return self._contention_manager

    @property
    def history(self) -> HistoryManager:
        return self._history_manager

    def get_stats(self) -> dict[str, Any]:
        with self._stats_lock:
            stats: dict[str, Any] = dict(self._stats)

        all_latencies: list[float] = []
        with self._tls_stats_lock:
            for s in self._tls_stats_list:
                stats["total_transactions"] += s.transactions
                stats["total_commits"] += s.commits
                stats["total_aborts"] += s.aborts
                stats["total_conflicts"] += s.conflicts
                if s.latencies:
                    all_latencies.extend(s.latencies)

        # Preserve authoritative total_commits (includes both read-only & read-write commits).
        authoritative_commits = stats["total_commits"]
        stats.update(self._contention_manager.get_metrics())
        stats["total_commits"] = max(authoritative_commits, stats["total_commits"])
        stats.update(self._history_manager.get_stats())

        active_count = 0
        for lock, shard in self._tx_shards:
            with lock:
                active_count += len(shard)
        stats["active_transactions"] = active_count

        with self._refs_lock:
            stats["registered_refs"] = len(self._refs)

        if all_latencies:
            sorted_lats = sorted(all_latencies)
            n = len(sorted_lats)
            p50 = sorted_lats[int(n * 0.50)]
            p99 = sorted_lats[min(int(n * 0.99), n - 1)]
            avg = sum(sorted_lats) / n
        else:
            p50 = 0.0
            p99 = 0.0
            avg = 0.0

        stats["latency_p50"] = p50
        stats["latency_p99"] = p99
        stats["latency_avg"] = avg
        # Convenient millisecond aliases & commits alias matching README examples
        stats["commits"] = stats["total_commits"]
        stats["p50_latency_ms"] = p50 * 1000.0
        stats["p99_latency_ms"] = p99 * 1000.0
        stats["avg_latency_ms"] = avg * 1000.0

        stats["fine_grained_commits"] = self._use_fine_grained_commits
        stats["native_backend"] = HAS_NATIVE
        return stats

    def get_refs_snapshot(self) -> list[Any]:
        with self._refs_lock:
            return list(self._refs.values())


def _cleanup() -> None:
    try:
        coordinator = TransactionCoordinator._instance
        if coordinator is not None:
            coordinator._reaper.stop()
        from .primitives import STMAgent

        if hasattr(STMAgent, "_agent_pool") and STMAgent._agent_pool is not None:
            STMAgent._agent_pool.shutdown(wait=False)
        _safe_log_debug("STM cleanup complete")
    except Exception as e:
        _safe_log_debug(f"Cleanup error (safe to ignore): {e}")


atexit.register(_cleanup)
