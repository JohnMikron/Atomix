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
    alter,
    atom,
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
    read,
    ref,
    reset_stm,
    retry,
    run_concurrent,
    savepoint,
    transaction,
    transactional,
    write,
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

# Optional accelerated HAMT aliases (use Rust NativePersistentHashMap when available)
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

__version__ = "5.1.1"
__author__ = "John Mikron"
__license__ = "MIT"

__all__ = [
    # Backend introspection
    "HAS_NATIVE",
    "BACKEND_NAME",
    "get_backend_info",
    "assert_nogil_rust",
    "NativeLRUCache",
    # Core STM factories & primitives
    "ref",
    "atom",
    "promise",
    "channel",
    "savepoint",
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
    "TransactionState",
    "VersionStamp",
    "Ref",
    "RefIdentity",
    "Atom",
    "Transaction",
    "Savepoint",
    "SavepointContext",
    "transaction",
    "dosync",
    "atomically",
    "alter",
    "write",
    "read",
    "transactional",
    "commute",
    "ensure",
    "retry",
    "io",
    "on_commit",
    "get_stm_stats",
    "dump_stm_stats",
    "reset_stm",
    "Snapshot",
    "get_snapshot_at",
    "get_history",
    "run_concurrent",
    "SeqLock",
    "SpinLock",
    "RWLock",
    "PersistentVector",
    "PersistentHashMap",
    "TransientVector",
    "TransientHashMap",
    "FastPersistentHashMap",
    "FastTransientHashMap",
    "STMQueue",
    "STMAgent",
    "STMVar",
    "STMPromise",
    "STMChannel",
    "TransactionCoordinator",
    "ContentionManager",
    "HistoryManager",
    "STMReaper",
    # v5.0 / v5.1 Drop-in Free-Threading primitives
    "AtomicInt",
    "AtomicIntHandle",
    "AtomicCounter",
    "AtomicBool",
    "ConcurrentDict",
    "ThreadSafeLRUCache",
    "CacheInfo",
    "lru_cache",
    "REMOVE",
    # v5.0 asyncio bridge
    "async_dosync",
    "async_atomically",
    "AsyncSTMPromise",
    "AsyncSTMChannel",
]
