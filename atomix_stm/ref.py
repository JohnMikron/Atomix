import json
import threading
import time
import random
from typing import Callable, Generic, Optional, TypeVar, Tuple, List, Any, Type, cast
from .versioning import VersionStamp, _get_current_transaction
from .exceptions import (
    ValidationException,
    InvariantViolationException,
    HistoryExpiredException,
    CommitException,
    TimeoutException,
)
from .coordinator import TransactionCoordinator, logger
from .locks import SeqLock

T = TypeVar("T")


class RefIdentity:
    """Unique identity for a transactional Ref."""

    __slots__ = ("id", "created_at", "name")

    def __init__(self, id: int, created_at: float, name: Optional[str] = None) -> None:
        self.id = id
        self.created_at = created_at
        self.name = name

    def __hash__(self) -> int:
        return hash(self.id)


class Ref(Generic[T]):
    """Transactional reference containing shared state."""

    __slots__ = (
        "__weakref__",
        "_identity",
        "_value",
        "_version",
        "_history",
        "_lock",
        "_commit_lock_owner",
        "_coordinator",
        "_validators",
        "_watchers",
        "_max_history",
        "_min_history",
        "_watcher_lock",
        "_invariant",
        "_access_time",
        "_seqlock",
        "_json_encoder",
    )

    def __init__(
        self,
        value: T,
        min_history: int = 1,
        max_history: int = 100,
        validator: Optional[Callable[[T], bool]] = None,
        name: Optional[str] = None,
        json_encoder: Optional[Callable[[T], Any]] = None,
    ) -> None:
        self._coordinator = TransactionCoordinator()
        ref_id = self._coordinator.register_ref(self)
        self._identity = RefIdentity(id=ref_id, created_at=time.time(), name=name)
        self._value = value
        self._version = self._coordinator.create_version_stamp(0)
        self._history: List[Tuple[VersionStamp, T]] = []
        self._min_history = min_history
        self._max_history = max_history
        self._lock = threading.RLock()
        self._commit_lock_owner: int = 0
        self._seqlock = SeqLock(value)
        self._validators: List[Callable[[T], bool]] = []
        if validator:
            self._validators.append(validator)
        self._watchers: dict[str, Callable[[T, T], None]] = {}
        self._watcher_lock = threading.Lock()
        self._invariant: Optional[Callable[[T], bool]] = None
        self._access_time = time.time()
        self._json_encoder = json_encoder or (lambda x: x)

    @property
    def id(self) -> int:
        return self._identity.id

    @property
    def name(self) -> Optional[str]:
        return self._identity.name

    def _get_version(self) -> VersionStamp:
        with self._lock:
            return self._version

    def _validate_read_version(
        self, expected_version: VersionStamp, tx_id: int
    ) -> bool:
        """
        Non-blocking TL2 read-set validation.

        Returns False immediately if another transaction holds the commit lock
        on this Ref or if its version changed, eliminating AB-BA deadlocks during
        concurrent commits with crossed read/write sets.
        """
        owner1 = self._commit_lock_owner
        if owner1 != 0 and owner1 != tx_id:
            return False
        if self._version != expected_version:
            return False
        owner2 = self._commit_lock_owner
        if owner2 != 0 and owner2 != tx_id:
            return False
        return True

    def _validate_snapshot_read(
        self,
        read_version: VersionStamp,
        snapshot_version: VersionStamp,
        tx_id: int,
    ) -> bool:
        """
        Validate a read-only transaction's MVCC snapshot read against concurrent writers.

        Returns False if another writer currently holds the commit lock on this Ref OR
        if a commit with `logical_time <= snapshot_version.logical_time` became visible
        after `read_version` was read (preventing cross-Ref torn reads). Future writes
        with `logical_time > snapshot_version.logical_time` do NOT cause false aborts.
        """
        owner1 = self._commit_lock_owner
        if owner1 != 0 and owner1 != tx_id:
            return False
        if self._version == read_version:
            owner2 = self._commit_lock_owner
            return owner2 == 0 or owner2 == tx_id
        # A newer version was committed; verify whether it is strictly > snapshot_version.
        try:
            _, current_snap_ver = self._read_at_version(snapshot_version)
        except HistoryExpiredException:
            return False
        if current_snap_ver != read_version:
            return False
        owner2 = self._commit_lock_owner
        return owner2 == 0 or owner2 == tx_id

    def _read_raw(self) -> T:
        with self._lock:
            return self._value

    def _read_at_version(self, version: VersionStamp) -> Tuple[T, VersionStamp]:
        with self._lock:
            if self._version.logical_time <= version.logical_time:
                return self._value, self._version
            for hist_version, hist_value in reversed(self._history):
                if hist_version.logical_time <= version.logical_time:
                    return hist_value, hist_version
            raise HistoryExpiredException(
                f"Version {version.logical_time} expired for ref {self._identity.id}",
                self._identity.id,
            )

    def _commit_value(self, value: T, version: VersionStamp) -> Callable[[], None]:
        with self._lock:
            old_value = self._value
            if self._max_history > 0:
                self._history.append((self._version, self._value))
            self._value = value
            self._version = version
            self._access_time = time.time()
            retention_bound = self._coordinator.history.get_retention_bound()
            self._trim_history_unlocked(retention_bound)
            self._seqlock.write(value)
        return lambda: self._notify_watchers(old_value, value)

    def _trim_history_unlocked(self, retention_logical_time: int) -> None:
        if self._max_history <= 0:
            self._history.clear()
            return
        hist_len = len(self._history)
        if hist_len <= self._min_history:
            return
        # Cap strictly at _max_history first
        if hist_len > self._max_history:
            self._history = self._history[-self._max_history :]
            hist_len = len(self._history)
        if retention_logical_time <= 0:
            return
        base_idx = 0
        for i in range(hist_len - 1, -1, -1):
            if self._history[i][0].logical_time <= retention_logical_time:
                base_idx = i
                break
        # Never trim below _min_history entries
        max_trim_idx = max(0, hist_len - self._min_history)
        start_idx = min(base_idx, max_trim_idx)
        if start_idx > 0:
            self._history = self._history[start_idx:]

    def _trim_history(self, retention_logical_time: int) -> None:
        with self._lock:
            self._trim_history_unlocked(retention_logical_time)

    def _validate(self, value: T) -> None:
        for validator in self._validators:
            if not validator(value):
                raise ValidationException(
                    f"Validation failed for Ref {self._identity.id}"
                )
        if self._invariant and not self._invariant(value):
            raise InvariantViolationException(
                f"Invariant violated for Ref {self._identity.id}"
            )

    def _notify_watchers(self, old_value: T, new_value: T) -> None:
        with self._watcher_lock:
            watchers = list(self._watchers.values())
        for watcher in watchers:
            try:
                watcher(old_value, new_value)
            except Exception as e:
                logger.warning(f"Ref watcher error: {e}")

    def deref(self) -> T:
        tx = _get_current_transaction()
        if tx is None:
            try:
                return self._seqlock.read()
            except (HistoryExpiredException, TimeoutException):
                return self._read_raw()
        return cast(T, tx._read_ref(self))

    @property
    def value(self) -> T:
        return self.deref()

    @value.setter
    def value(self, new_value: T) -> None:
        self.set(new_value)

    def set(self, value: T) -> None:
        tx = _get_current_transaction()
        if tx is None:
            self.reset(value)
            return
        tx._write_ref(self, value)

    def reset(self, value: T) -> T:
        self._validate(value)
        with self._lock:
            self._commit_lock_owner = -1
            try:
                version = self._coordinator.create_version_stamp(0)
                notif_fn = self._commit_value(value, version)
            finally:
                self._commit_lock_owner = 0
        notif_fn()
        return value

    def alter(self, fn: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        tx = _get_current_transaction()
        if tx is None:
            result: List[Optional[T]] = [None]
            from .api import atomically

            @atomically
            def _do_alter() -> None:
                inner_tx = _get_current_transaction()
                assert inner_tx is not None
                current = inner_tx._read_ref(self)
                new_val = fn(current, *args, **kwargs)
                inner_tx._write_ref(self, new_val)
                result[0] = new_val

            _do_alter()
            return cast(T, result[0])

        current = tx._read_ref(self)
        new_value = fn(current, *args, **kwargs)
        tx._write_ref(self, new_value)
        return new_value

    def read(self) -> T:
        try:
            return self._seqlock.read()
        except TimeoutException:
            return self._read_raw()

    def add_validator(self, validator: Callable[[T], bool]) -> "Ref[T]":
        with self._lock:
            self._validators.append(validator)
        return self

    def add_watcher(self, key: str, watcher: Callable[[T, T], None]) -> "Ref[T]":
        with self._watcher_lock:
            self._watchers[key] = watcher
        return self

    def remove_watcher(self, key: str) -> None:
        with self._watcher_lock:
            self._watchers.pop(key, None)

    def to_json(self) -> str:
        value = self._seqlock.read()
        encoded = self._json_encoder(value)
        return json.dumps(encoded, default=str)

    @classmethod
    def from_json(
        cls: Type["Ref[T]"], json_str: str, decoder: Optional[Callable[[Any], T]] = None
    ) -> "Ref[T]":
        decoded = json.loads(json_str)
        if decoder:
            value = decoder(decoded)
        else:
            value = decoded
        return cls(value)

    def __del__(self) -> None:
        """Cleanup."""
        try:
            self._coordinator.unregister_ref(self._identity.id)
        except Exception:
            pass


class Atom(Generic[T]):
    """Atomic reference wrapper powered by SeqLock (or Rust NativeSeqLock)."""

    __slots__ = (
        "_seqlock",
        "_validator",
        "_watchers",
        "_watcher_lock",
        "_json_encoder",
    )

    def __init__(
        self,
        value: T,
        validator: Optional[Callable[[T], bool]] = None,
        json_encoder: Optional[Callable[[T], Any]] = None,
    ) -> None:
        self._seqlock = SeqLock(value)
        self._validator = validator
        self._watchers: dict[str, Callable[[T, T], None]] = {}
        self._watcher_lock = threading.Lock()
        self._json_encoder = json_encoder or (lambda x: x)

    def deref(self) -> T:
        return self._seqlock.read()

    def reset(self, new_value: T) -> T:
        if self._validator and not self._validator(new_value):
            raise ValidationException("Atom validation failed")
        old_value = self._seqlock.read()
        self._seqlock.write(new_value)
        self._notify_watchers(old_value, new_value)
        return new_value

    def swap(self, fn: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        retries = 0
        while True:
            expected_seq, old_value = self._seqlock.read_with_seq()
            new_value = fn(old_value, *args, **kwargs)
            if self._validator and not self._validator(new_value):
                raise ValidationException("Atom validation failed")

            if self._seqlock.cas(expected_seq, old_value, new_value):
                self._notify_watchers(old_value, new_value)
                return new_value

            retries += 1
            if retries > 1000:
                raise CommitException("Atom.swap exceeded max retries")
            backoff = min(0.1, 0.0001 * (2 ** min(retries, 10)))
            time.sleep(backoff * (0.5 + random.random()))

    def compare_and_set(self, expected: T, new_value: T) -> bool:
        if self._validator and not self._validator(new_value):
            raise ValidationException("Atom validation failed")
        success = self._seqlock.cas_value(expected, new_value)
        if success:
            self._notify_watchers(expected, new_value)
        return success

    def _notify_watchers(self, old_value: T, new_value: T) -> None:
        with self._watcher_lock:
            watchers = list(self._watchers.values())
        for watcher in watchers:
            try:
                watcher(old_value, new_value)
            except Exception as e:
                logger.warning(f"Atom watcher error: {e}")

    def add_watcher(self, key: str, watcher: Callable[[T, T], None]) -> "Atom[T]":
        with self._watcher_lock:
            self._watchers[key] = watcher
        return self

    def remove_watcher(self, key: str) -> None:
        with self._watcher_lock:
            self._watchers.pop(key, None)

    def to_json(self) -> str:
        value = self._seqlock.read()
        encoded = self._json_encoder(value)
        return json.dumps(encoded, default=str)

    @classmethod
    def from_json(
        cls: Type["Atom[T]"],
        json_str: str,
        decoder: Optional[Callable[[Any], T]] = None,
    ) -> "Atom[T]":
        decoded = json.loads(json_str)
        if decoder:
            value = decoder(decoded)
        else:
            value = decoded
        return cls(value)
