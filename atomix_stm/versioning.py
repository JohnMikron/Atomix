import contextvars
import threading
import time
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any, Optional


class TransactionState(Enum):
    """Lifecycle states of an STM transaction."""

    ACTIVE = auto()
    PREPARING = auto()
    COMMITTING = auto()
    COMMITTED = auto()
    ABORTED = auto()
    RETRYING = auto()


@dataclass(slots=True)
class VersionStamp:
    """Immutable version stamp representing a specific logical point in time."""

    epoch: int = 0
    logical_time: int = 0
    transaction_id: int = 0
    physical_time: float = field(default_factory=time.time)

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, VersionStamp):
            return False
        return (
            self.epoch == other.epoch
            and self.logical_time == other.logical_time
            and self.transaction_id == other.transaction_id
        )

    def __lt__(self, other: Any) -> bool:
        if not isinstance(other, VersionStamp):
            return NotImplemented
        if self.epoch != other.epoch:
            return self.epoch < other.epoch
        if self.logical_time != other.logical_time:
            return self.logical_time < other.logical_time
        return self.transaction_id < other.transaction_id

    def __hash__(self) -> int:
        return hash((self.epoch, self.logical_time, self.transaction_id))


# ContextVar isolates both OS threads (including Python 3.13t/3.14t free-threading)
# and concurrent asyncio.Tasks running on the same event loop thread.
_tx_var: contextvars.ContextVar[Optional[Any]] = contextvars.ContextVar(
    "atomix_current_tx", default=None
)


def _get_current_transaction() -> Optional[Any]:
    """
    Get the current thread/task-active Transaction object.

    Guards against Python 3.14t free-threaded `thread_inherit_context=1`, where
    child OS threads inherit a copy of the parent's ContextVar state.
    """
    tx = _tx_var.get()
    if tx is not None:
        owner_tid = getattr(tx, "_owner_thread_id", None)
        if owner_tid is not None and owner_tid != threading.get_ident():
            return None
    return tx


def _set_current_transaction(tx: Optional[Any]) -> None:
    """Set the current thread/task-active Transaction object."""
    _tx_var.set(tx)
