import contextvars
import logging
import threading
import time
from collections import deque
from typing import (
    Any,
    Callable,
    ClassVar,
    Generic,
    Iterator,
    Optional,
    TypeVar,
    cast,
)

from .api import atomically, on_commit
from .exceptions import QueueClosedException, TimeoutException
from .ref import Atom, Ref
from .versioning import _get_current_transaction

T = TypeVar("T")
logger = logging.getLogger(__name__)

_QUEUE_CLOSED = object()
_QUEUE_RETRY = object()


class _Cons(Generic[T]):
    """Immutable singly-linked node for persistent two-stack queues."""

    __slots__ = ("head", "tail")

    def __init__(self, head: T, tail: Optional["_Cons[T]"]) -> None:
        self.head = head
        self.tail = tail


class _PersistentQueue(Generic[T]):
    """
    Immutable Okasaki two-stack persistent FIFO queue.

    - enqueue(): O(1) worst-case (single _Cons allocation, zero copying)
    - dequeue(): O(1) amortized (front pop, or single reversal of rear)
    - peek():    O(1) worst-case (head cached on front or _first_rear)
    - len():     O(1) worst-case
    """

    __slots__ = ("_first_rear", "_front", "_length", "_rear")

    def __init__(
        self,
        front: Optional[_Cons[T]] = None,
        rear: Optional[_Cons[T]] = None,
        length: int = 0,
        first_rear: Optional[T] = None,
    ) -> None:
        self._front = front
        self._rear = rear
        self._length = length
        self._first_rear = first_rear

    def enqueue(self, item: T) -> "_PersistentQueue[T]":
        if self._front is None and self._rear is None:
            return _PersistentQueue(_Cons(item, None), None, 1, None)
        first_rear = item if self._rear is None else self._first_rear
        return _PersistentQueue(
            self._front,
            _Cons(item, self._rear),
            self._length + 1,
            first_rear,
        )

    def dequeue(self) -> tuple[T, "_PersistentQueue[T]"]:
        if self._length == 0:
            raise IndexError("Dequeue from empty persistent queue")
        if self._front is not None:
            item = self._front.head
            next_front = self._front.tail
            if next_front is not None:
                return item, _PersistentQueue(
                    next_front, self._rear, self._length - 1, self._first_rear
                )
            # Promote reversed rear to front
            new_front: Optional[_Cons[T]] = None
            node = self._rear
            while node is not None:
                new_front = _Cons(node.head, new_front)
                node = node.tail
            return item, _PersistentQueue(new_front, None, self._length - 1, None)

        # Fallback if front is None while rear is non-empty
        new_front = None
        node = self._rear
        while node is not None:
            new_front = _Cons(node.head, new_front)
            node = node.tail
        assert new_front is not None
        return new_front.head, _PersistentQueue(
            new_front.tail, None, self._length - 1, None
        )

    def peek(self) -> Optional[T]:
        if self._length == 0:
            return None
        if self._front is not None:
            return self._front.head
        return self._first_rear

    def __len__(self) -> int:
        return self._length

    def __bool__(self) -> bool:
        return self._length > 0

    def __iter__(self) -> Iterator[T]:
        node = self._front
        while node is not None:
            yield node.head
            node = node.tail
        if self._rear is not None:
            buf: list[T] = []
            node = self._rear
            while node is not None:
                buf.append(node.head)
                node = node.tail
            yield from reversed(buf)


class STMQueue(Generic[T]):
    """
    Transactional O(1) persistent FIFO queue with blocking semantics and
    lost-wakeup-free condition synchronization.
    """

    def __init__(self, maxsize: int = 0, name: Optional[str] = None) -> None:
        self._maxsize = maxsize
        self._items: Ref[_PersistentQueue[T]] = Ref(
            _PersistentQueue(), name=name or "queue_items"
        )
        self._closed = Atom(False)
        self._cond = threading.Condition()

    def put(self, item: T, timeout: Optional[float] = None) -> bool:
        if self._closed.deref():
            return False

        # When invoked inside an active transaction, participate transactionally
        # and defer condition notification until commit succeeds.
        if _get_current_transaction() is not None:
            q = self._items.deref()
            if self._maxsize > 0 and len(q) >= self._maxsize:
                return False
            self._items.set(q.enqueue(item))

            def _notify() -> None:
                with self._cond:
                    self._cond.notify_all()

            on_commit(_notify)
            return True

        deadline = time.monotonic() + timeout if timeout is not None else None

        while True:
            if self._maxsize > 0:
                with self._cond:
                    while len(self._items.deref()) >= self._maxsize:
                        if self._closed.deref():
                            return False
                        if deadline is not None:
                            rem = deadline - time.monotonic()
                            if rem <= 0:
                                return False
                            self._cond.wait(timeout=rem)
                        else:
                            self._cond.wait()

            @atomically
            def _do_put() -> Any:
                if self._closed.deref():
                    return False
                q = self._items.deref()
                if self._maxsize > 0 and len(q) >= self._maxsize:
                    return _QUEUE_RETRY
                self._items.set(q.enqueue(item))
                return True

            result = _do_put()
            if result is True:
                with self._cond:
                    self._cond.notify_all()
                return True
            elif result is False:
                return False

    def get(self, timeout: Optional[float] = None) -> Optional[T]:
        # When invoked inside an active transaction, participate transactionally
        # and defer condition notification until commit succeeds.
        if _get_current_transaction() is not None:
            q = self._items.deref()
            if not q:
                if self._closed.deref():
                    raise QueueClosedException("Queue is closed and empty")
                raise TimeoutException("STMQueue is empty inside active transaction")
            item, next_q = q.dequeue()
            self._items.set(next_q)

            def _notify() -> None:
                with self._cond:
                    self._cond.notify_all()

            on_commit(_notify)
            return item

        deadline = time.monotonic() + timeout if timeout is not None else None

        while True:

            @atomically
            def _do_get() -> Any:
                q = self._items.deref()
                if not q:
                    if self._closed.deref():
                        return _QUEUE_CLOSED
                    return _QUEUE_RETRY
                item, next_q = q.dequeue()
                self._items.set(next_q)
                return item

            result = _do_get()
            if result is not _QUEUE_RETRY:
                with self._cond:
                    self._cond.notify_all()
                if result is _QUEUE_CLOSED:
                    raise QueueClosedException("Queue is closed and empty")
                return cast(Optional[T], result)

            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutException(f"STMQueue.get() timed out after {timeout}s")
                wait_time: Optional[float] = remaining
            else:
                wait_time = None

            # Re-check predicate INSIDE self._cond to eliminate lost wakeups
            # between _do_get() returning _QUEUE_RETRY and wait().
            with self._cond:
                if len(self._items.deref()) > 0 or self._closed.deref():
                    continue
                self._cond.wait(timeout=wait_time)

    def peek(self) -> Optional[T]:
        result: list[Optional[T]] = [None]

        @atomically
        def _do() -> None:
            result[0] = self._items.deref().peek()

        _do()
        return result[0]

    def size(self) -> int:
        result = [0]

        @atomically
        def _do() -> None:
            result[0] = len(self._items.deref())

        _do()
        return result[0]

    def empty(self) -> bool:
        return self.size() == 0

    def full(self) -> bool:
        if self._maxsize == 0:
            return False
        return self.size() >= self._maxsize

    def close(self) -> None:
        self._closed.reset(True)
        with self._cond:
            self._cond.notify_all()

    def is_closed(self) -> bool:
        return self._closed.deref()


class STMAgent(Generic[T]):
    """Asynchronous agent for managing shared state with strict per-agent FIFO execution."""

    __slots__ = (
        "_draining",
        "_errors",
        "_lock",
        "_pending",
        "_pending_count",
        "_pending_count_lock",
        "_queue",
        "_ref",
    )
    _agent_pool: ClassVar[Optional[Any]] = None
    _agent_pool_lock = threading.Lock()

    def __init__(self, initial_value: T, name: Optional[str] = None) -> None:
        self._ref = Ref(initial_value, name=name)
        self._errors: list[Exception] = []
        self._lock = threading.Lock()
        self._pending_count_lock = threading.Lock()
        self._pending = threading.Condition(self._pending_count_lock)
        self._pending_count = 0
        self._queue: deque[tuple[Callable[..., T], tuple[Any, ...], Any]] = deque()
        self._draining = False

    def _drain(self) -> None:
        while True:
            with self._pending_count_lock:
                if not self._queue:
                    self._draining = False
                    if self._pending_count == 0:
                        self._pending.notify_all()
                    return
                fn, args, kwargs = self._queue.popleft()

            @atomically
            def do_update() -> None:
                self._ref.alter(fn, *args, **kwargs)

            try:
                do_update()
            except Exception as e:
                with self._lock:
                    self._errors.append(e)
                logger.error(f"Agent {self._ref.name} error: {e}")
            finally:
                with self._pending_count_lock:
                    self._pending_count -= 1
                    if self._pending_count == 0:
                        self._pending.notify_all()

    def send(self, fn: Callable[..., T], *args: Any, **kwargs: Any) -> None:
        should_schedule = False
        with self._pending_count_lock:
            self._queue.append((fn, args, kwargs))
            self._pending_count += 1
            if not self._draining:
                self._draining = True
                should_schedule = True

        if should_schedule:
            if STMAgent._agent_pool is None or getattr(
                STMAgent._agent_pool, "_shutdown", False
            ):
                with STMAgent._agent_pool_lock:
                    if STMAgent._agent_pool is None or getattr(
                        STMAgent._agent_pool, "_shutdown", False
                    ):
                        import concurrent.futures
                        import os

                        STMAgent._agent_pool = concurrent.futures.ThreadPoolExecutor(
                            max_workers=os.cpu_count() or 4,
                            thread_name_prefix="STMAgent",
                        )
            cast(Any, STMAgent._agent_pool).submit(self._drain)

    def deref(self) -> T:
        return self._ref.deref()

    @property
    def value(self) -> T:
        return self.deref()

    @property
    def errors(self) -> list[Exception]:
        with self._lock:
            return list(self._errors)

    def clear_errors(self) -> list[Exception]:
        with self._lock:
            errs = list(self._errors)
            self._errors.clear()
            return errs

    def await_value(self, timeout: float = 10.0, *, raise_on_timeout: bool = True) -> T:
        deadline = time.monotonic() + timeout
        with self._pending_count_lock:
            while self._pending_count > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if raise_on_timeout:
                        raise TimeoutException(
                            f"STMAgent {self._ref.name or ''} await_value timed out after {timeout}s "
                            f"with {self._pending_count} pending action(s)"
                        )
                    break
                self._pending.wait(timeout=remaining)
        return self.deref()


class STMVar(Generic[T]):
    """Dynamic variable with ContextVar-backed thread & asyncio.Task-isolated bindings."""

    _unset: ClassVar[Any] = object()

    def __init__(self, initial_value: T, name: Optional[str] = None) -> None:
        self._root_value = initial_value
        self._cvar: contextvars.ContextVar[Any] = contextvars.ContextVar(
            f"stm_var_{name or id(self)}", default=self._unset
        )
        self.name = name

    def deref(self) -> T:
        val = self._cvar.get()
        if val is self._unset:
            return self._root_value
        return cast(T, val)

    @property
    def value(self) -> T:
        return self.deref()

    def binding(self, value: T) -> Any:
        cvar = self._cvar

        class BindingContext:
            def __init__(self, val: T) -> None:
                self.val = val
                self._token: Optional[contextvars.Token[Any]] = None

            def __enter__(self) -> None:
                self._token = cvar.set(self.val)

            def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
                if self._token is not None:
                    cvar.reset(self._token)
                    self._token = None

        return BindingContext(value)


class STMPromise(Generic[T]):
    """
    Truly transactional promise providing write-once atomic resolution.

    Backed by an STM Ref so delivering inside an enclosing transaction rolls back
    cleanly if the transaction aborts or rolls back to a savepoint. Waiters are
    notified strictly after commit via post-commit hooks.
    """

    __slots__ = ("_cond", "_lock", "_name", "_state")

    def __init__(self, name: Optional[str] = None) -> None:
        self._state: Ref[tuple[bool, Optional[T]]] = Ref(
            (False, None), name=name or "promise_state"
        )
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._name = name

    def _notify_waiters(self) -> None:
        with self._cond:
            self._cond.notify_all()

    def deliver(self, value: T) -> bool:
        """
        Deliver a value to the promise. Returns True if this call realized
        the promise, or False if the promise was already delivered.
        """
        if _get_current_transaction() is not None:
            realized, _ = self._state.deref()
            if realized:
                return False
            self._state.set((True, value))
            on_commit(self._notify_waiters)
            return True

        @atomically
        def _do_deliver() -> bool:
            realized, _ = self._state.deref()
            if realized:
                return False
            self._state.set((True, value))
            on_commit(self._notify_waiters)
            return True

        return _do_deliver()

    def deref(self, timeout: Optional[float] = None) -> T:
        """
        Retrieve the delivered value. Blocks until delivery or timeout.
        Raises TimeoutException if timeout expires.
        """
        realized, val = self._state.deref()
        if realized:
            return cast(T, val)

        deadline = time.monotonic() + timeout if timeout is not None else None
        with self._cond:
            while True:
                realized, val = self._state.deref()
                if realized:
                    return cast(T, val)
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutException(
                            f"STMPromise {self._name or ''} deref timed out after {timeout}s"
                        )
                    self._cond.wait(timeout=remaining)
                else:
                    self._cond.wait()

    def is_realized(self) -> bool:
        """Return whether this promise has been fulfilled."""
        realized, _ = self._state.deref()
        return realized

    @property
    def value(self) -> Optional[T]:
        """Non-blocking access to the realized value (or None if unfulfilled)."""
        realized, val = self._state.deref()
        return val if realized else None


class STMChannel(Generic[T]):
    """
    Multi-producer, multi-consumer transactional communication channel.

    Enables message passing with atomic transactions, buffering, and backpressure.
    """

    __slots__ = ("_name", "_queue")

    def __init__(self, maxsize: int = 0, name: Optional[str] = None) -> None:
        self._queue: STMQueue[T] = STMQueue(maxsize=maxsize, name=name)
        self._name = name

    def send(self, item: T, timeout: Optional[float] = None) -> bool:
        """Send an item to the channel. Returns False if channel is closed."""
        return self._queue.put(item, timeout=timeout)

    def receive(self, timeout: Optional[float] = None) -> Optional[T]:
        """Receive an item from the channel. Raises QueueClosedException if closed."""
        return self._queue.get(timeout=timeout)

    def close(self) -> None:
        """Close the channel."""
        self._queue.close()

    def is_closed(self) -> bool:
        """Check if the channel has been closed."""
        return self._queue.is_closed()

    def size(self) -> int:
        """Get current number of queued items."""
        return self._queue.size()

    def empty(self) -> bool:
        """Check if channel has no items."""
        return self._queue.empty()

    def full(self) -> bool:
        """Check if channel buffer is full."""
        return self._queue.full()
