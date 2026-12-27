"""Compatibility shim for Atomix v5.0.2.

Exposes the primary STM types, functions, exception classes, utility managers,
and v5.0 free-threading/asyncio primitives to preserve 100% backward compatibility.
Writes serialize on a single coordinator lock (commit_lock) during commit or execute
concurrently via fine-grained TL2 ordered locking.
"""

from ._backend import (
    HAS_NATIVE,
    BACKEND_NAME,
    get_backend_info,
    NativePersistentHashMap,
    NativeTransientHashMap,
)
from .exceptions import (
    STMException,
    RetryException,
    CommitException,
    ConflictException,
    TransactionAbortedException,
    TimeoutException,
    ValidationException,
    HistoryExpiredException,
    InvariantViolationException,
    QueueClosedException,
    SavepointRollbackException,
)
from .versioning import TransactionState, VersionStamp
from .locks import SpinLock, SeqLock, RWLock
from .coordinator import (
    TransactionCoordinator,
    STMReaper,
    ContentionManager,
    HistoryManager,
    _cleanup,
    _safe_log_info,
    _safe_log_debug,
    _safe_log_warning,
    _safe_log_error,
    logger,
)
from .transaction import Transaction, Savepoint, SavepointContext
from .ref import Ref, RefIdentity, Atom
from .persistent import (
    PersistentVector,
    PersistentHashMap,
    TransientVector,
    TransientHashMap,
)
from .primitives import STMQueue, STMAgent, STMVar, STMPromise, STMChannel
from .concurrent import (
    AtomicInt,
    AtomicCounter,
    AtomicBool,
    ConcurrentDict,
    ThreadSafeLRUCache,
    REMOVE,
)
from .async_stm import (
    async_dosync,
    async_atomically,
    AsyncSTMPromise,
    AsyncSTMChannel,
)
from .api import (
    transaction,
    dosync,
    atomically,
    commute,
    ensure,
    retry,
    io,
    on_commit,
    get_stm_stats,
    dump_stm_stats,
    reset_stm,
    Snapshot,
    get_snapshot_at,
    get_history,
    run_concurrent,
    promise,
    channel,
    savepoint,
)

FastPersistentHashMap = (
    NativePersistentHashMap
    if (HAS_NATIVE and NativePersistentHashMap is not None)
    else PersistentHashMap
)
FastTransientHashMap = (
    NativeTransientHashMap
    if (HAS_NATIVE and NativeTransientHashMap is not None)
    else TransientHashMap
)

__version__ = "5.0.2"

__all__ = [
    "HAS_NATIVE",
    "BACKEND_NAME",
    "get_backend_info",
    # Core types
    "Ref",
    "Atom",
    "Transaction",
    "TransactionCoordinator",
    "TransactionState",
    "VersionStamp",
    "RefIdentity",
    "Savepoint",
    "SavepointContext",
    # Context managers & helpers
    "transaction",
    "dosync",
    "atomically",
    "promise",
    "channel",
    "savepoint",
    # Primitives
    "STMQueue",
    "STMAgent",
    "STMVar",
    "STMPromise",
    "STMChannel",
    # Drop-in No-GIL Primitives
    "AtomicInt",
    "AtomicCounter",
    "AtomicBool",
    "ConcurrentDict",
    "ThreadSafeLRUCache",
    "REMOVE",
    # asyncio Bridge
    "async_dosync",
    "async_atomically",
    "AsyncSTMPromise",
    "AsyncSTMChannel",
    # Persistent structures & transients
    "PersistentVector",
    "PersistentHashMap",
    "TransientVector",
    "TransientHashMap",
    "FastPersistentHashMap",
    "FastTransientHashMap",
    "Snapshot",
    # Operations
    "retry",
    "ensure",
    "commute",
    "io",
    "on_commit",
    # History
    "get_history",
    "get_snapshot_at",
    # Utilities
    "run_concurrent",
    "get_stm_stats",
    "dump_stm_stats",
    "reset_stm",
    # Lock utilities
    "SpinLock",
    "SeqLock",
    "RWLock",
    # Managers
    "ContentionManager",
    "HistoryManager",
    "STMReaper",
    # Exceptions
    "STMException",
    "RetryException",
    "CommitException",
    "ConflictException",
    "TransactionAbortedException",
    "TimeoutException",
    "ValidationException",
    "HistoryExpiredException",
    "InvariantViolationException",
    "QueueClosedException",
    "SavepointRollbackException",
    # Compatibility helpers
    "_cleanup",
    "_safe_log_info",
    "_safe_log_debug",
    "_safe_log_warning",
    "_safe_log_error",
    "logger",
]
