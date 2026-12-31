import functools
import json
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import (
    Any,
    Callable,
    Generic,
    Iterator,
    Optional,
    TypeVar,
    cast,
)

from .coordinator import NO_GIL_ENABLED, PY_VERSION, TransactionCoordinator, logger
from .exceptions import (
    CommitException,
    ConflictException,
    HistoryExpiredException,
    RetryException,
    STMException,
)
from .ref import Atom, Ref
from .transaction import SavepointContext, Transaction
from .versioning import (
    TransactionState,
    VersionStamp,
    _get_current_transaction,
    _set_current_transaction,
)

R = TypeVar("R")
T = TypeVar("T")


@contextmanager
def transaction(
    timeout: float = 10.0, max_retries: int = 100, label: Optional[str] = None
) -> Iterator[Transaction]:
    coordinator = TransactionCoordinator()
    old_tx = _get_current_transaction()
    if old_tx:
        old_tx._check_active()
        yield old_tx
        return

    tx = Transaction(coordinator, timeout=timeout, max_retries=max_retries, label=label)
    _set_current_transaction(tx)
    coordinator.register_transaction(tx)
    try:
        with tx:
            yield tx
    finally:
        coordinator.unregister_transaction(tx.id)
        _set_current_transaction(old_tx)


def dosync(
    fn: Optional[Callable[..., R]] = None, timeout: float = 10.0, max_retries: int = 500
) -> Any:
    def wrapper(func: Callable[..., R]) -> Callable[..., R]:
        @functools.wraps(func)
        def inner(*args: Any, **kwargs: Any) -> R:
            coordinator = TransactionCoordinator()
            retry_count = 0
            old_tx = _get_current_transaction()
            if old_tx:
                old_tx._check_active()
                return func(*args, **kwargs)

            tx = Transaction(coordinator, timeout=timeout, max_retries=max_retries)
            coordinator.register_transaction(tx)
            _set_current_transaction(tx)
            try:
                while True:
                    try:
                        with tx:
                            result = func(*args, **kwargs)
                        return result
                    except (
                        RetryException,
                        ConflictException,
                        HistoryExpiredException,
                    ) as e:
                        # Never retry if the transaction already durably committed
                        # (e.g. a post-commit hook raised Conflict/RetryException).
                        if tx.state == TransactionState.COMMITTED:
                            raise
                        retry_count += 1
                        if retry_count > max_retries:
                            raise CommitException("Max retries exceeded") from e
                        refs = (
                            set(tx._read_log.keys())
                            | set(tx._write_log.keys())
                            | set(tx._commutes.keys())
                        )
                        if isinstance(e, ConflictException):
                            refs |= e.conflicting_refs
                        backoff = coordinator.contention.get_backoff_for_retry(
                            retry_count, refs
                        )
                        coordinator.unregister_transaction(tx.id)
                        time.sleep(backoff)
                        tx._reset_for_retry()
                        coordinator.register_transaction(tx)
            finally:
                coordinator.unregister_transaction(tx.id)
                _set_current_transaction(old_tx)

        return inner

    if fn is not None:
        return wrapper(fn)()
    return wrapper


def atomically(fn: Callable[..., R]) -> Callable[..., R]:
    return cast(Callable[..., R], dosync(fn=None)(fn))


def transactional(timeout: float = 10.0, max_retries: int = 500) -> Callable[..., Any]:
    return cast(
        Callable[..., Any], dosync(fn=None, timeout=timeout, max_retries=max_retries)
    )


def ref(value: T) -> Ref[T]:
    return Ref(value)


def atom(value: T) -> Atom[T]:
    return Atom(value)


def promise(name: Optional[str] = None) -> Any:
    """Create a new transactional STMPromise."""
    from .primitives import STMPromise

    return STMPromise(name=name)


def channel(maxsize: int = 0, name: Optional[str] = None) -> Any:
    """Create a new transactional STMChannel."""
    from .primitives import STMChannel

    return STMChannel(maxsize=maxsize, name=name)


def savepoint() -> SavepointContext:
    """Create a savepoint context for partial rollback in the current transaction."""
    tx = _get_current_transaction()
    if tx is None:
        raise STMException("savepoint() requires an active transaction")
    return cast(SavepointContext, tx.savepoint())


def alter(reference: Ref[T], fn: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    return reference.alter(fn, *args, **kwargs)


def write(reference: Ref[T], value: T) -> None:
    reference.set(value)


def read(reference: Ref[T]) -> T:
    return reference.deref()


def commute(reference: Ref[T], fn: Callable[[T], T], *args: Any, **kwargs: Any) -> T:
    tx = _get_current_transaction()
    if tx is None:
        raise STMException("commute() requires active transaction")
    return cast(T, tx._commute_ref(reference, fn, *args, **kwargs))


def ensure(reference: Ref[T]) -> T:
    tx = _get_current_transaction()
    if tx is None:
        raise STMException("ensure() requires active transaction")
    return cast(T, tx._read_ref(reference))


def retry() -> None:
    tx = _get_current_transaction()
    if tx is None:
        raise STMException("retry() requires active transaction")
    tx._retry()


def on_commit(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """
    Schedule a side-effect callback to execute ONLY after the enclosing STM
    transaction successfully commits. If called outside a transaction, executes
    immediately and returns its result.
    """
    tx = _get_current_transaction()
    if tx is not None:

        def _deferred() -> Any:
            old_tx = _get_current_transaction()
            _set_current_transaction(None)
            try:
                return func(*args, **kwargs)
            finally:
                _set_current_transaction(old_tx)

        tx.add_post_commit_hook(_deferred)
        return None
    return func(*args, **kwargs)


def io(func: Callable[..., R]) -> Callable[..., Optional[R]]:
    """
    Decorator for side-effecting I/O functions used inside STM transactions.

    When invoked inside an active transaction, execution is deferred until the
    transaction commits (preventing duplicate side effects on retry or abort,
    and respecting savepoint rollbacks). When invoked outside a transaction,
    executes immediately and returns the function's result.
    """

    @functools.wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Optional[R]:
        tx = _get_current_transaction()
        if tx is not None:

            def _deferred() -> R:
                old_tx = _get_current_transaction()
                _set_current_transaction(None)
                try:
                    return func(*args, **kwargs)
                finally:
                    _set_current_transaction(old_tx)

            tx.add_post_commit_hook(_deferred)
            return None
        return func(*args, **kwargs)

    return wrapper


def get_stm_stats() -> dict[str, Any]:
    coordinator = TransactionCoordinator()
    return {
        "timestamp": time.time(),
        "python_version": f"{PY_VERSION.major}.{PY_VERSION.minor}.{PY_VERSION.micro}",
        "no_gil_enabled": NO_GIL_ENABLED,
        **coordinator.get_stats(),
        "contention": {
            "level": coordinator.contention.get_contention_level(),
            "throughput": coordinator.contention.get_throughput(),
        },
    }


def dump_stm_stats(filepath: Optional[str] = None) -> str:
    stats = get_stm_stats()
    json_str = json.dumps(stats, indent=2)
    if filepath:
        Path(filepath).write_text(json_str)
        logger.info(f"Stats dumped to {filepath}")
    return json_str


def reset_stm() -> None:
    TransactionCoordinator().reset()
    logger.debug("STM state reset")


@dataclass
class Snapshot(Generic[T]):
    """Immutable snapshot."""

    ref_id: int
    version: VersionStamp
    value: T
    timestamp: float

    def __repr__(self) -> str:
        return f"Snapshot(ref={self.ref_id}, version={self.version.logical_time})"


def get_history(ref: Ref[T], limit: int = 10) -> list[Snapshot[T]]:
    """Get ref history."""
    if limit <= 0:
        return []
    with ref._lock:
        return [
            Snapshot(
                ref_id=ref._identity.id,
                version=version,
                value=value,
                timestamp=version.physical_time,
            )
            for version, value in ref._history[-limit:]
        ]


def get_snapshot_at(ref: Ref[T], logical_time: int) -> Optional[Snapshot[T]]:
    """Get snapshot at logical time (checking current committed version first)."""
    with ref._lock:
        if ref._version.logical_time <= logical_time:
            return Snapshot(
                ref_id=ref._identity.id,
                version=ref._version,
                value=ref._value,
                timestamp=ref._version.physical_time,
            )
        for version, value in reversed(ref._history):
            if version.logical_time <= logical_time:
                return Snapshot(
                    ref_id=ref._identity.id,
                    version=version,
                    value=value,
                    timestamp=version.physical_time,
                )
        return None


def run_concurrent(
    funcs: list[Callable[[], R]],
    max_workers: Optional[int] = None,
    *,
    return_exceptions: bool = False,
) -> list[Any]:
    """
    Run functions concurrently.

    By default propagates the first task exception (`return_exceptions=False`).
    When `return_exceptions=True`, stores caught exceptions in their result slots.
    """
    import concurrent.futures

    if not funcs:
        return []
    max_workers = max_workers or len(funcs)
    results: list[Any] = [None] * len(funcs)
    first_exc: Optional[Exception] = None

    def run_one(
        idx: int, func: Callable[[], R]
    ) -> tuple[int, Any, Optional[Exception]]:
        try:
            return idx, func(), None
        except Exception as e:
            return idx, None, e

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(run_one, i, f) for i, f in enumerate(funcs)]

        for future in concurrent.futures.as_completed(futures):
            idx, result, exc = future.result()
            if exc is not None:
                logger.error(f"Task {idx} failed: {exc}")
                if return_exceptions:
                    results[idx] = exc
                elif first_exc is None:
                    first_exc = exc
            else:
                results[idx] = result

    if first_exc is not None and not return_exceptions:
        raise first_exc
    return results
