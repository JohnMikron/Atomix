import threading
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import (
    Any,
    Callable,
    Dict,
    FrozenSet,
    Generic,
    List,
    Optional,
    Tuple,
    TypeVar,
    Literal,
)
from .versioning import TransactionState, VersionStamp
from .exceptions import (
    STMException,
    ConflictException,
    TimeoutException,
    TransactionAbortedException,
    RetryException,
    SavepointRollbackException,
)

T = TypeVar("T")


@dataclass(slots=True)
class ReadLogEntry:
    ref_id: int
    version_read: VersionStamp
    value_hash: int
    value: Any = None


@dataclass(slots=True)
class WriteLogEntry(Generic[T]):
    ref_id: int
    old_value: Optional[T]
    new_value: T
    old_version: Optional[VersionStamp]
    is_commutative: bool = False
    commutative_fn: Optional[Callable[[T], T]] = None


@dataclass(slots=True)
class CommuteEntry(Generic[T]):
    ref_id: int
    function: Callable[[T], T]
    args: Tuple[Any, ...]
    kwargs: Dict[str, Any]


@dataclass(slots=True)
class Savepoint:
    """Internal savepoint state for partial rollback within a transaction."""

    id: int
    read_log: Dict[int, ReadLogEntry]
    write_log: Dict[int, WriteLogEntry[Any]]
    commutes: Dict[int, List[CommuteEntry[Any]]]
    post_commit_hooks: List[Callable[[], Any]]
    touched_refs: Dict[int, Any]


class SavepointContext:
    """Context manager for scoping operations with automatic rollback to a savepoint on failure."""

    def __init__(self, tx: "Transaction") -> None:
        self.tx = tx
        self.savepoint: Optional[Savepoint] = None

    def __enter__(self) -> "SavepointContext":
        self.savepoint = self.tx.create_savepoint()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        if exc_type is not None:
            if not issubclass(exc_type, (RetryException, ConflictException)):
                assert self.savepoint is not None
                self.tx.rollback_to_savepoint(self.savepoint)
                if issubclass(exc_type, SavepointRollbackException):
                    return True
        return False


class Transaction:
    """
    STM transaction implementing MVCC Snapshot Isolation with deadlock-free TL2
    fine-grained concurrent commits, non-blocking read-set validation (preventing
    write skew), savepoints, and safe post-commit hooks.
    """

    def __init__(
        self,
        coordinator: Any,
        timeout: float = 30.0,
        max_retries: int = 1000,
        label: Optional[str] = None,
    ) -> None:
        self._coordinator = coordinator
        self.id = coordinator.new_transaction_id()
        self._label = label
        self._state = TransactionState.ACTIVE
        self._timeout = timeout
        self._max_retries = max_retries
        self._start_time = time.time()
        # Capture read snapshot without advancing global logical clock
        if hasattr(coordinator, "get_snapshot_version"):
            self.snapshot_version = coordinator.get_snapshot_version(self.id)
        else:
            self.snapshot_version = coordinator.create_version_stamp(self.id)
        self._read_log: Dict[int, ReadLogEntry] = {}
        self._write_log: Dict[int, WriteLogEntry[Any]] = {}
        self._commutes: Dict[int, List[CommuteEntry[Any]]] = defaultdict(list)
        self._touched_refs: Dict[int, Any] = {}
        self._post_commit_hooks: List[Callable[[], Any]] = []
        self._retry_count = 0
        self._lock = threading.RLock()
        self._depth = 0
        self._savepoint_counter = 0
        self._owner_thread_id: int = threading.get_ident()
        self._owner_task: Optional[Any] = None

    def _bind_async_task(self, task: Optional[Any]) -> None:
        self._owner_task = task

    def add_post_commit_hook(self, fn: Callable[[], Any]) -> None:
        """Register a side-effect callback to run once AFTER the transaction commits."""
        with self._lock:
            self._check_active()
            self._post_commit_hooks.append(fn)

    @property
    def state(self) -> TransactionState:
        return self._state

    @property
    def label(self) -> Optional[str]:
        return self._label

    @property
    def elapsed_time(self) -> float:
        return time.time() - self._start_time

    def _check_active(self) -> None:
        if self._owner_task is not None:
            import asyncio

            try:
                cur_task = asyncio.current_task()
            except RuntimeError:
                cur_task = None
            if cur_task is not None and cur_task is not self._owner_task:
                raise STMException(
                    "Cannot share an active async STM transaction across spawned "
                    "child asyncio.Tasks; start a separate async_dosync() inside the child task"
                )
        if self._state != TransactionState.ACTIVE:
            if self._state == TransactionState.ABORTED:
                raise TransactionAbortedException(
                    f"Transaction {self.id} has been aborted"
                )
            raise STMException(f"Transaction {self.id} is in state {self._state.name}")
        if self.elapsed_time > self._timeout:
            self._state = TransactionState.ABORTED
            self._coordinator.record_abort()
            raise TimeoutException(f"Transaction {self.id} timed out")

    def create_savepoint(self) -> Savepoint:
        """Create a savepoint capturing the current transaction logs."""
        with self._lock:
            self._check_active()
            self._savepoint_counter += 1
            return Savepoint(
                id=self._savepoint_counter,
                read_log=dict(self._read_log),
                write_log=dict(self._write_log),
                commutes={k: list(v) for k, v in self._commutes.items()},
                post_commit_hooks=list(self._post_commit_hooks),
                touched_refs=dict(self._touched_refs),
            )

    def rollback_to_savepoint(self, savepoint: Savepoint) -> None:
        """Restore transaction state to the given savepoint."""
        with self._lock:
            self._check_active()
            self._read_log = dict(savepoint.read_log)
            self._write_log = dict(savepoint.write_log)
            self._commutes = defaultdict(
                list, {k: list(v) for k, v in savepoint.commutes.items()}
            )
            self._post_commit_hooks = list(savepoint.post_commit_hooks)
            self._touched_refs = dict(savepoint.touched_refs)

    def savepoint(self) -> SavepointContext:
        """Context manager for atomic sub-operations that roll back on error."""
        return SavepointContext(self)

    def _resolve_ref(self, ref_id: int) -> Optional[Any]:
        ref = self._touched_refs.get(ref_id)
        if ref is not None:
            return ref
        return self._coordinator.get_ref(ref_id)

    def _read_ref(self, ref: Any) -> Any:
        with self._lock:
            self._check_active()
            ref_id = ref.id
            self._touched_refs[ref_id] = ref
            if ref_id in self._write_log:
                return self._write_log[ref_id].new_value
            if ref_id in self._commutes:
                value = ref._read_raw()
                for commute in self._commutes[ref_id]:
                    value = commute.function(value, *commute.args, **commute.kwargs)
                return value

            if ref_id in self._read_log:
                return self._read_log[ref_id].value

            # If another writer currently holds the commit lock on this Ref,
            # abort/retry immediately to prevent observing an in-progress commit
            # at or below self.snapshot_version.
            if ref._commit_lock_owner != 0 and ref._commit_lock_owner != self.id:
                raise ConflictException(
                    f"Ref {ref_id} is currently being committed by another transaction",
                    conflicting_refs=frozenset((ref_id,)),
                )

            value, version = ref._read_at_version(self.snapshot_version)
            try:
                val_hash = hash(value)
            except TypeError:
                val_hash = id(value)
            self._read_log[ref_id] = ReadLogEntry(
                ref_id=ref_id, version_read=version, value_hash=val_hash, value=value
            )
            self._coordinator.history.record_access(ref_id)
            return value

    def _write_ref(self, ref: Any, value: Any) -> None:
        with self._lock:
            self._check_active()
            ref_id = ref.id
            self._touched_refs[ref_id] = ref
            ref._validate(value)
            self._write_log[ref_id] = WriteLogEntry(
                ref_id=ref_id,
                old_value=None,
                new_value=value,
                old_version=None,
            )

    def _commute_ref(
        self, ref: Any, fn: Callable[..., Any], *args: Any, **kwargs: Any
    ) -> Any:
        with self._lock:
            self._check_active()
            ref_id = ref.id
            self._touched_refs[ref_id] = ref
            if ref_id in self._write_log:
                entry = self._write_log[ref_id]
                new_value = fn(entry.new_value, *args, **kwargs)
                ref._validate(new_value)
                self._write_log[ref_id] = WriteLogEntry(
                    ref_id=ref_id,
                    old_value=entry.old_value,
                    new_value=new_value,
                    old_version=entry.old_version,
                    is_commutative=True,
                    commutative_fn=fn,
                )
                return new_value
            else:
                self._commutes[ref_id].append(
                    CommuteEntry(ref_id=ref_id, function=fn, args=args, kwargs=kwargs)
                )
                # Return speculative in-transaction value (re-applied to live value at commit)
                value = ref._read_raw()
                for c in self._commutes[ref_id]:
                    value = c.function(value, *c.args, **c.kwargs)
                return value

    def _prepare_inside_lock(self) -> Tuple[bool, Optional[FrozenSet[int]]]:
        """
        TL2 validation phase called after all write-set locks are acquired.

        Validates every ref in _read_log non-blockingly so transactions with
        crossed read/write sets never deadlock and write skew is prevented.
        Conflicting refs are recorded on the coordinator so total_conflicts
        diagnostic reflects real contention.
        """
        read_set = {rid: entry.version_read for rid, entry in self._read_log.items()}
        write_set = set(self._write_log.keys()) | set(self._commutes.keys())
        conflicts = self._coordinator.detect_conflicts(
            self, read_set, write_set, self._touched_refs
        )
        if conflicts:
            self._coordinator.record_conflict(conflicts)
            return False, conflicts
        return True, None

    def _commit(self) -> bool:
        with self._lock:
            if self._state == TransactionState.COMMITTED:
                return True
            if self._state != TransactionState.ACTIVE:
                raise STMException(f"Cannot commit in state {self._state.name}")
            if self.elapsed_time > self._timeout:
                self._state = TransactionState.ABORTED
                self._coordinator.record_abort()
                raise TimeoutException("Transaction timeout during commit")
            self._state = TransactionState.PREPARING

        commit_start_time = time.time()
        notifications: List[Callable[[], None]] = []
        hooks: List[Callable[[], Any]] = []
        all_refs: set[int] = set()

        try:
            write_set = set(self._write_log.keys()) | set(self._commutes.keys())

            # Fast path for read-only transactions: no write locks and no global
            # clock advance. When multiple Refs were read, validate that no writer
            # committed a version <= self.snapshot_version after our read (preventing
            # cross-Ref torn reads under concurrent TL2 commits).
            if not write_set:
                if len(self._read_log) > 1:
                    ro_conflicts: set[int] = set()
                    for ref_id, ro_entry in self._read_log.items():
                        ref_obj = self._resolve_ref(ref_id)
                        if ref_obj is not None and not ref_obj._validate_snapshot_read(
                            ro_entry.version_read, self.snapshot_version, self.id
                        ):
                            ro_conflicts.add(ref_id)
                    if ro_conflicts:
                        frozen_ro = frozenset(ro_conflicts)
                        self._coordinator.record_conflict(frozen_ro)
                        self._coordinator.contention.record_conflict(
                            set(frozen_ro), self._retry_count
                        )
                        raise ConflictException(
                            f"Read-only snapshot conflict on refs {frozen_ro}",
                            conflicting_refs=frozen_ro,
                        )
                self._state = TransactionState.COMMITTED
                ro_refs = set(self._read_log.keys())
                hooks = list(self._post_commit_hooks)
                self._post_commit_hooks.clear()
                self._touched_refs.clear()
                self._coordinator.contention.record_success(ro_refs)
                self._coordinator.record_commit()
                if hasattr(self._coordinator, "record_latency"):
                    self._coordinator.record_latency(time.time() - commit_start_time)
            else:
                use_fine_grained = getattr(
                    self._coordinator, "_use_fine_grained_commits", True
                )

                if use_fine_grained:
                    # TL2 Protocol:
                    # 1. Acquire individual Ref write locks in strictly ascending ref_id order.
                    # 2. Mark _commit_lock_owner = self.id on all locked refs.
                    # 3. Validate read-set non-blockingly (abort on locked/modified read ref).
                    # 4. Advance global clock once, apply commutes & writes, release locks.
                    sorted_ref_ids = sorted(write_set)
                    locked_refs: List[Any] = []

                    try:
                        for rid in sorted_ref_ids:
                            ref_obj = self._resolve_ref(rid)
                            if ref_obj is not None:
                                ref_obj._lock.acquire()
                                ref_obj._commit_lock_owner = self.id
                                locked_refs.append(ref_obj)

                        success, conflicts = self._prepare_inside_lock()
                        if not success and conflicts:
                            self._coordinator.contention.record_conflict(
                                conflicts, self._retry_count
                            )
                            raise ConflictException(
                                f"Transaction conflicted on refs {conflicts}",
                                conflicting_refs=conflicts,
                            )

                        self._state = TransactionState.COMMITTING
                        self._apply_commutes()
                        commit_version = self._coordinator.create_version_stamp(self.id)
                        for ref_id, entry in self._write_log.items():
                            ref = self._resolve_ref(ref_id)
                            if ref is not None:
                                notif_fn = ref._commit_value(
                                    entry.new_value, commit_version
                                )
                                notifications.append(notif_fn)
                    finally:
                        for ref_obj in reversed(locked_refs):
                            ref_obj._commit_lock_owner = 0
                            ref_obj._lock.release()
                else:
                    with self._coordinator._commit_lock:
                        success, conflicts = self._prepare_inside_lock()
                        if not success and conflicts:
                            self._coordinator.contention.record_conflict(
                                conflicts, self._retry_count
                            )
                            raise ConflictException(
                                f"Transaction conflicted on refs {conflicts}",
                                conflicting_refs=conflicts,
                            )

                        self._state = TransactionState.COMMITTING
                        self._apply_commutes()
                        commit_version = self._coordinator.create_version_stamp(self.id)
                        for ref_id, entry in self._write_log.items():
                            ref = self._resolve_ref(ref_id)
                            if ref is not None:
                                notif_fn = ref._commit_value(
                                    entry.new_value, commit_version
                                )
                                notifications.append(notif_fn)

                self._state = TransactionState.COMMITTED
                all_refs = set(self._write_log.keys()) | set(self._read_log.keys())
                hooks = list(self._post_commit_hooks)
                self._post_commit_hooks.clear()
                self._touched_refs.clear()
                self._coordinator.contention.record_success(all_refs)
                self._coordinator.record_commit()
                if hasattr(self._coordinator, "record_latency"):
                    self._coordinator.record_latency(time.time() - commit_start_time)
        except Exception:
            self._state = TransactionState.ABORTED
            self._coordinator.record_abort()
            raise

        # Execute watcher notifications and post-commit hooks strictly AFTER state
        # is durably COMMITTED so a failing hook never corrupts transaction state
        # to ABORTED or triggers an illegal retry of an already-committed tx.
        for notif in notifications:
            notif()
        for hook in hooks:
            hook()
        return True

    def _apply_commutes(self) -> None:
        for ref_id, commutes in self._commutes.items():
            if ref_id in self._write_log:
                continue
            ref = self._resolve_ref(ref_id)
            if ref is None:
                continue
            old_value = ref._read_raw()
            value = old_value
            for commute in commutes:
                value = commute.function(value, *commute.args, **commute.kwargs)
            ref._validate(value)
            self._write_log[ref_id] = WriteLogEntry(
                ref_id=ref_id,
                old_value=old_value,
                new_value=value,
                old_version=ref._get_version(),
                is_commutative=True,
            )

    def _abort(self, reason: Optional[str] = None) -> None:
        with self._lock:
            if self._state in (TransactionState.COMMITTED, TransactionState.ABORTED):
                return
            self._state = TransactionState.ABORTED
            self._read_log.clear()
            self._write_log.clear()
            self._commutes.clear()
            self._touched_refs.clear()
            self._post_commit_hooks.clear()
            self._coordinator.record_abort()
            if reason:
                raise TransactionAbortedException(
                    f"Transaction {self.id} aborted: {reason}"
                )

    def _retry(self) -> None:
        self._retry_count += 1
        if self._retry_count > self._max_retries:
            self._state = TransactionState.ABORTED
            self._coordinator.record_abort()
            raise TimeoutException(f"Transaction {self.id} exceeded max retries")
        raise RetryException(
            f"Transaction {self.id} retrying", retry_count=self._retry_count
        )

    def _reset_for_retry(self) -> None:
        with self._lock:
            self._state = TransactionState.ACTIVE
            if hasattr(self._coordinator, "get_snapshot_version"):
                self.snapshot_version = self._coordinator.get_snapshot_version(self.id)
            else:
                self.snapshot_version = self._coordinator.create_version_stamp(self.id)
            self._read_log.clear()
            self._write_log.clear()
            self._commutes.clear()
            self._touched_refs.clear()
            self._post_commit_hooks.clear()
            self._start_time = time.time()

    def __enter__(self) -> "Transaction":
        self._depth += 1
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        self._depth -= 1
        if exc_type is not None:
            if not issubclass(exc_type, (RetryException, ConflictException)):
                self._abort()
            return False
        if self._depth == 0:
            try:
                self._commit()
            except Exception:
                raise
        return False

    def __repr__(self) -> str:
        return f"Transaction(id={self.id}, state={self._state.name}, retries={self._retry_count})"
