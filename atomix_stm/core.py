"""Compatibility shim for Atomix v5.1.0.

Exposes the primary STM types, functions, exception classes, utility managers,
and v5.0 free-threading/asyncio primitives to preserve 100% backward compatibility.
Writes serialize on a single coordinator lock (commit_lock) during commit or execute
concurrently via fine-grained TL2 ordered locking.
"""

from ._backend import (
    BACKEND_NAME,
    HAS_NATIVE,
    NativeLRUCache,
    NativePersistentHashMap,
    NativeTransientHashMap,
    assert_nogil_rust,
    get_backend_info,
)
from .api import (
    Snapshot,
    atomically,
    channel,
    commute,
    dosync,
    dump_stm_stats,
    ensure,
    get_history,
    get_snapshot_at,
    get_stm_stats,
    io,
    on_commit,
    promise,
    reset_stm,
    retry,
    run_concurrent,
    savepoint,
    transaction,
)
from .async_stm import (
    AsyncSTMChannel,
    AsyncSTMPromise,
    async_atomically,
    async_dosync,
)
from .concurrent import (
    REMOVE,
    AtomicBool,
    AtomicCounter,
    AtomicInt,
    AtomicIntHandle,
    CacheInfo,
    ConcurrentDict,
    ThreadSafeLRUCache,
    lru_cache,
)
from .coordinator import (
    ContentionManager,
    HistoryManager,
    STMReaper,
    TransactionCoordinator,
    _cleanup,
    _safe_log_debug,
    _safe_log_error,
    _safe_log_info,
    _safe_log_warning,
    logger,
)
from .exceptions import (
    CommitException,
    ConflictException,
    HistoryExpiredException,
    InvariantViolationException,
    QueueClosedException,
    RetryException,
    SavepointRollbackException,
    STMException,
    TimeoutException,
    TransactionAbortedException,
    ValidationException,
)
from .locks import RWLock, SeqLock, SpinLock
from .persistent import (
    PersistentHashMap,
    PersistentVector,
    TransientHashMap,
    TransientVector,
)
from .primitives import STMAgent, STMChannel, STMPromise, STMQueue, STMVar
from .ref import Atom, Ref, RefIdentity
from .transaction import Savepoint, SavepointContext, Transaction
from .versioning import TransactionState, VersionStamp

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

__version__ = "5.1.0"

__all__ = [
    "HAS_NATIVE",
    "BACKEND_NAME",
    "get_backend_info",
    "assert_nogil_rust",
    "NativeLRUCache",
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
    "AtomicIntHandle",
    "AtomicCounter",
    "AtomicBool",
    "ConcurrentDict",
    "ThreadSafeLRUCache",
    "CacheInfo",
    "lru_cache",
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
