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
from .ref import Ref, RefIdentity, Atom
from .transaction import Transaction, Savepoint, SavepointContext
from .api import (
    transaction,
    dosync,
    atomically,
    alter,
    write,
    read,
    transactional,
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
    ref,
    atom,
    promise,
    channel,
    savepoint,
)
from .locks import SeqLock, SpinLock, RWLock
from .persistent import (
    PersistentVector,
    PersistentHashMap,
    TransientVector,
    TransientHashMap,
)
from .primitives import STMQueue, STMAgent, STMVar, STMPromise, STMChannel
from .coordinator import (
    TransactionCoordinator,
    ContentionManager,
    HistoryManager,
    STMReaper,
)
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

__version__ = "5.0.0"
__author__ = "John Mikron"
__license__ = "MIT"

__all__ = [
    # Backend introspection
    "HAS_NATIVE",
    "BACKEND_NAME",
    "get_backend_info",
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
    # v5.0 Drop-in Free-Threading primitives
    "AtomicInt",
    "AtomicCounter",
    "AtomicBool",
    "ConcurrentDict",
    "ThreadSafeLRUCache",
    "REMOVE",
    # v5.0 asyncio bridge
    "async_dosync",
    "async_atomically",
    "AsyncSTMPromise",
    "AsyncSTMChannel",
]
