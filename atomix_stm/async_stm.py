"""
Native asyncio Bridge for Atomix STM.

Allows FastAPI / asyncio applications to compose STM transactions, promises,
and bounded channels seamlessly with synchronous worker threads without ever
blocking the asyncio event loop.
"""

import asyncio
import functools
import inspect
import threading
import time
from collections import deque
from concurrent.futures import Executor
from typing import (
    Any,
    AsyncIterator,
    Callable,
    Generic,
    Literal,
    Optional,
    TypeVar,
    Union,
    cast,
)

from .api import atomically, on_commit
from .coordinator import TransactionCoordinator
from .exceptions import (
    CommitException,
    ConflictException,
    HistoryExpiredException,
    QueueClosedException,
    RetryException,
    TimeoutException,
)
from .primitives import _PersistentQueue
from .ref import Atom, Ref
from .transaction import Transaction
from .versioning import (
    TransactionState,
    _get_current_transaction,
    _set_current_transaction,
)

T = TypeVar("T")
R = TypeVar("R")

_CH_CLOSED = object()
_CH_WAIT = object()


def _resolve_future_safe(
    fut: asyncio.Future[Any],
    value: Any,
    on_already_done: Optional[Callable[[], None]] = None,
) -> None:
    if not fut.done():
        fut.set_result(value)
    elif on_already_done is not None:
        on_already_done()


def _fail_future_safe(fut: asyncio.Future[Any], exc: BaseException) -> None:
    if not fut.done():
        fut.set_exception(exc)


async def async_dosync(
    fn: Callable[..., Any],
    *args: Any,
    timeout: float = 10.0,
    max_retries: int = 500,
    offload: Union[bool, Literal["auto"]] = False,
    executor: Optional[Executor] = None,
    **kwargs: Any,
) -> Any:
    """
    Execute an STM transaction without blocking the asyncio event loop.

    - Supports both synchronous functions and `async def` coroutine functions.
    - Uses `await asyncio.sleep(backoff)` on retries/conflicts instead of `time.sleep`.
    - When `offload=True` (or `executor` is provided) with a synchronous `fn`,
      each transaction attempt runs on the worker thread pool via
      `loop.run_in_executor` for parallel CPU execution under Python 3.13t/3.14t.
    - When `offload="auto"` with a synchronous `fn`, the first uncontended attempt
      runs inline (avoiding thread-pool scheduling overhead for tiny transactions)
      and automatically offloads to the worker pool if a retry/conflict occurs.
    """
    coordinator = TransactionCoordinator()
    is_coro_fn = inspect.iscoroutinefunction(fn)

    # Nested transaction inside an already active task transaction
    old_tx = _get_current_transaction()
    if old_tx is not None:
        old_tx._check_active()
        if is_coro_fn:
            return await fn(*args, **kwargs)
        return fn(*args, **kwargs)

    if (
        offload is True or (executor is not None and offload != "auto")
    ) and not is_coro_fn:
        return await _async_dosync_offloaded(
            coordinator, fn, args, kwargs, timeout, max_retries, executor
        )

    retry_count = 0
    tx = Transaction(coordinator, timeout=timeout, max_retries=max_retries)
    tx._bind_async_task(asyncio.current_task())
    coordinator.register_transaction(tx)
    _set_current_transaction(tx)
    try:
        while True:
            try:
                with tx:
                    if is_coro_fn:
                        result = await fn(*args, **kwargs)
                    else:
                        result = fn(*args, **kwargs)
                return result
            except (RetryException, ConflictException, HistoryExpiredException) as e:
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
                _set_current_transaction(old_tx)
                await asyncio.sleep(backoff)
                if offload == "auto" and not is_coro_fn:
                    return await _async_dosync_offloaded(
                        coordinator,
                        fn,
                        args,
                        kwargs,
                        max(timeout - tx.elapsed_time, 0.001),
                        max_retries - retry_count,
                        executor,
                    )
                tx._reset_for_retry()
                _set_current_transaction(tx)
                coordinator.register_transaction(tx)
    finally:
        coordinator.unregister_transaction(tx.id)
        _set_current_transaction(old_tx)


async def _async_dosync_offloaded(
    coordinator: TransactionCoordinator,
    fn: Callable[..., R],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    timeout: float,
    max_retries: int,
    executor: Optional[Executor],
) -> R:
    """Execute each STM attempt in a worker thread, yielding to the event loop on retry."""
    loop = asyncio.get_running_loop()
    retry_count = 0
    start_time = time.monotonic()

    def _single_attempt(
        remaining_timeout: float,
    ) -> tuple[bool, Any, Optional[BaseException], set[int]]:
        tx = Transaction(coordinator, timeout=remaining_timeout, max_retries=1)
        prev = _get_current_transaction()
        coordinator.register_transaction(tx)
        _set_current_transaction(tx)
        try:
            with tx:
                res = fn(*args, **kwargs)
            return True, res, None, set()
        except (RetryException, ConflictException, HistoryExpiredException) as e:
            if tx.state == TransactionState.COMMITTED:
                raise
            refs = (
                set(tx._read_log.keys())
                | set(tx._write_log.keys())
                | set(tx._commutes.keys())
            )
            if isinstance(e, ConflictException):
                refs |= e.conflicting_refs
            return False, None, e, refs
        finally:
            coordinator.unregister_transaction(tx.id)
            _set_current_transaction(prev)

    while True:
        remaining = timeout - (time.monotonic() - start_time)
        if remaining <= 0:
            raise TimeoutException("async_dosync timed out")
        ok, result, err, refs = await loop.run_in_executor(
            executor, _single_attempt, remaining
        )
        if ok:
            return cast(R, result)
        retry_count += 1
        if retry_count > max_retries:
            raise CommitException("Max retries exceeded") from err
        backoff = coordinator.contention.get_backoff_for_retry(retry_count, refs)
        await asyncio.sleep(backoff)


def async_atomically(
    fn: Optional[Callable[..., Any]] = None,
    *,
    timeout: float = 10.0,
    max_retries: int = 500,
    offload: Union[bool, Literal["auto"]] = False,
    executor: Optional[Executor] = None,
) -> Any:
    """
    Decorator transforming a sync or async function into a non-blocking async STM transaction.

    Usage:
        @async_atomically
        def transfer(): ...

        @async_atomically(timeout=5.0, offload=True)
        def heavy_tx(): ...
    """

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            return await async_dosync(
                func,
                *args,
                timeout=timeout,
                max_retries=max_retries,
                offload=offload,
                executor=executor,
                **kwargs,
            )

        return wrapper

    if fn is not None:
        return decorator(fn)
    return decorator


class AsyncSTMPromise(Generic[T]):
    """
    Truly transactional, write-once promise bridging STM transactions, sync worker
    threads, and asyncio tasks via `loop.call_soon_threadsafe`.
    """

    __slots__ = ("_async_waiters", "_cond", "_lock", "_name", "_state")

    def __init__(self, name: Optional[str] = None) -> None:
        self._state: Ref[tuple[bool, Optional[T]]] = Ref(
            (False, None), name=name or "async_promise_state"
        )
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._async_waiters: list[
            tuple[asyncio.AbstractEventLoop, asyncio.Future[T]]
        ] = []
        self._name = name

    def _notify_all(self, value: T) -> None:
        with self._cond:
            self._cond.notify_all()
            waiters = list(self._async_waiters)
            self._async_waiters.clear()
        for loop, fut in waiters:
            if not fut.done() and not loop.is_closed():
                try:
                    loop.call_soon_threadsafe(_resolve_future_safe, fut, value)
                except RuntimeError:
                    # Event loop already closed
                    pass

    def deliver(self, value: T) -> bool:
        """
        Transactionally deliver `value`. Participates in enclosing STM transaction
        (rolls back cleanly on abort/savepoint) and wakes both sync and async waiters
        strictly post-commit.
        """
        if _get_current_transaction() is not None:
            realized, _ = self._state.deref()
            if realized:
                return False
            self._state.set((True, value))
            on_commit(self._notify_all, value)
            return True

        @atomically
        def _do_deliver() -> bool:
            realized, _ = self._state.deref()
            if realized:
                return False
            self._state.set((True, value))
            on_commit(self._notify_all, value)
            return True

        return _do_deliver()

    async def deref(self, timeout: Optional[float] = None) -> T:
        """Await promise fulfillment without blocking the event loop."""
        realized, val = self._state.deref()
        if realized:
            return cast(T, val)

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[T] = loop.create_future()

        # Double-check under lock after creating Future to prevent lost wakeups.
        with self._lock:
            realized, val = self._state.deref()
            if realized:
                return cast(T, val)
            self._async_waiters.append((loop, fut))

        try:
            if timeout is not None:
                return await asyncio.wait_for(fut, timeout=timeout)
            return await fut
        except TimeoutError as exc:
            raise TimeoutException(
                f"AsyncSTMPromise {self._name or ''} deref timed out after {timeout}s"
            ) from exc
        finally:
            if not fut.done():
                with self._lock:
                    try:
                        self._async_waiters.remove((loop, fut))
                    except ValueError:
                        pass

    def deref_sync(self, timeout: Optional[float] = None) -> T:
        """Blocking retrieval for synchronous worker threads."""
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
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        raise TimeoutException(
                            f"AsyncSTMPromise {self._name or ''} deref_sync timed out after {timeout}s"
                        )
                    self._cond.wait(timeout=rem)
                else:
                    self._cond.wait()

    def is_realized(self) -> bool:
        realized, _ = self._state.deref()
        return realized

    @property
    def value(self) -> Optional[T]:
        realized, val = self._state.deref()
        return val if realized else None


class AsyncSTMChannel(Generic[T]):
    """
    Transactional bounded/unbounded channel bridging asyncio tasks, sync threads,
    and STM transactions with zero polling and zero lost wakeups.
    """

    __slots__ = (
        "_closed",
        "_cond",
        "_get_waiters",
        "_items",
        "_lock",
        "_maxsize",
        "_name",
        "_put_waiters",
    )

    def __init__(self, maxsize: int = 0, name: Optional[str] = None) -> None:
        self._maxsize = maxsize
        self._items: Ref[_PersistentQueue[T]] = Ref(
            _PersistentQueue(), name=name or "async_channel_items"
        )
        self._closed = Atom(False)
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._get_waiters: deque[
            tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]
        ] = deque()
        self._put_waiters: deque[
            tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]
        ] = deque()
        self._name = name

    def _wake_getters(self, wake_all: bool = False) -> None:
        while True:
            to_wake: list[tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]] = []
            with self._cond:
                self._cond.notify_all()
                if wake_all:
                    to_wake.extend(self._get_waiters)
                    self._get_waiters.clear()
                else:
                    while self._get_waiters:
                        entry = self._get_waiters.popleft()
                        if not entry[1].done():
                            to_wake.append(entry)
                            break
            if not to_wake:
                return
            delivered = False
            cascade = (lambda: self._wake_getters(False)) if not wake_all else None
            for loop, fut in to_wake:
                if not fut.done() and not loop.is_closed():
                    try:
                        loop.call_soon_threadsafe(
                            _resolve_future_safe, fut, None, cascade
                        )
                        delivered = True
                    except RuntimeError:
                        pass
            if wake_all or delivered:
                return

    def _wake_putters(self, wake_all: bool = False) -> None:
        while True:
            to_wake: list[tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]] = []
            with self._cond:
                self._cond.notify_all()
                if wake_all:
                    to_wake.extend(self._put_waiters)
                    self._put_waiters.clear()
                else:
                    while self._put_waiters:
                        entry = self._put_waiters.popleft()
                        if not entry[1].done():
                            to_wake.append(entry)
                            break
            if not to_wake:
                return
            delivered = False
            cascade = (lambda: self._wake_putters(False)) if not wake_all else None
            for loop, fut in to_wake:
                if not fut.done() and not loop.is_closed():
                    try:
                        loop.call_soon_threadsafe(
                            _resolve_future_safe, fut, None, cascade
                        )
                        delivered = True
                    except RuntimeError:
                        pass
            if wake_all or delivered:
                return

    async def send(self, item: T, timeout: Optional[float] = None) -> bool:
        """Send `item` asynchronously with backpressure. Returns False if closed or timed out."""
        deadline = time.monotonic() + timeout if timeout is not None else None
        loop = asyncio.get_running_loop()

        while True:

            def _try_put() -> Any:
                if self._closed.deref():
                    return False
                q = self._items.deref()
                if self._maxsize > 0 and len(q) >= self._maxsize:
                    return _CH_WAIT
                self._items.set(q.enqueue(item))
                on_commit(self._wake_getters, False)
                return True

            res = await async_dosync(_try_put)
            if res is True:
                return True
            if res is False:
                return False

            # Bounded channel is full: register waiter and re-check under lock.
            fut: asyncio.Future[None] = loop.create_future()
            with self._lock:
                if self._closed.deref():
                    return False
                if len(self._items.deref()) < self._maxsize:
                    continue
                self._put_waiters.append((loop, fut))

            woke_normally = False
            try:
                if deadline is not None:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        return False
                    await asyncio.wait_for(fut, timeout=rem)
                else:
                    await fut
                woke_normally = True
            except TimeoutError:
                return False
            finally:
                if not woke_normally:
                    removed = False
                    with self._lock:
                        try:
                            self._put_waiters.remove((loop, fut))
                            removed = True
                        except ValueError:
                            pass
                    # If our waiter was already popped/notified before cancel/timeout,
                    # cascade the wakeup to the next waiting producer if space remains.
                    if not removed and (
                        self._closed.deref() or len(self._items.deref()) < self._maxsize
                    ):
                        self._wake_putters(False)

    async def receive(self, timeout: Optional[float] = None) -> T:
        """Receive next item asynchronously. Raises QueueClosedException if closed & empty."""
        deadline = time.monotonic() + timeout if timeout is not None else None
        loop = asyncio.get_running_loop()

        while True:

            def _try_get() -> Any:
                q = self._items.deref()
                if not q:
                    if self._closed.deref():
                        return _CH_CLOSED
                    return _CH_WAIT
                item, next_q = q.dequeue()
                self._items.set(next_q)
                on_commit(self._wake_putters, False)
                return item

            res = await async_dosync(_try_get)
            if res is _CH_CLOSED:
                raise QueueClosedException("AsyncSTMChannel is closed and empty")
            if res is not _CH_WAIT:
                return cast(T, res)

            # Channel is empty: register waiter and re-check under lock (zero lost wakeups).
            fut: asyncio.Future[None] = loop.create_future()
            with self._lock:
                q_now = self._items.deref()
                if len(q_now) > 0 or self._closed.deref():
                    continue
                self._get_waiters.append((loop, fut))

            woke_normally = False
            try:
                if deadline is not None:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        raise TimeoutException(
                            f"AsyncSTMChannel.receive() timed out after {timeout}s"
                        )
                    await asyncio.wait_for(fut, timeout=rem)
                else:
                    await fut
                woke_normally = True
            except TimeoutError as exc:
                raise TimeoutException(
                    f"AsyncSTMChannel.receive() timed out after {timeout}s"
                ) from exc
            finally:
                if not woke_normally:
                    removed = False
                    with self._lock:
                        try:
                            self._get_waiters.remove((loop, fut))
                            removed = True
                        except ValueError:
                            pass
                    # If our waiter was already popped/notified before cancel/timeout,
                    # cascade the wakeup to the next waiting consumer if items remain.
                    if not removed and (
                        self._closed.deref() or len(self._items.deref()) > 0
                    ):
                        self._wake_getters(False)

    def send_sync(self, item: T, timeout: Optional[float] = None) -> bool:
        """Synchronous / transactional send safe for worker threads & enclosing STM transactions."""
        if self._closed.deref():
            return False

        if _get_current_transaction() is not None:
            q = self._items.deref()
            if self._maxsize > 0 and len(q) >= self._maxsize:
                return False
            self._items.set(q.enqueue(item))
            on_commit(self._wake_getters, False)
            return True

        deadline = time.monotonic() + timeout if timeout is not None else None
        while True:

            @atomically
            def _do_put() -> Any:
                if self._closed.deref():
                    return False
                q = self._items.deref()
                if self._maxsize > 0 and len(q) >= self._maxsize:
                    return _CH_WAIT
                self._items.set(q.enqueue(item))
                on_commit(self._wake_getters, False)
                return True

            res = _do_put()
            if res is True:
                return True
            if res is False:
                return False

            with self._cond:
                if self._closed.deref():
                    return False
                if len(self._items.deref()) < self._maxsize:
                    continue
                if deadline is not None:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        return False
                    self._cond.wait(timeout=rem)
                else:
                    self._cond.wait()

    def receive_sync(self, timeout: Optional[float] = None) -> T:
        """Synchronous / transactional receive for worker threads."""
        if _get_current_transaction() is not None:
            q = self._items.deref()
            if not q:
                if self._closed.deref():
                    raise QueueClosedException("AsyncSTMChannel is closed and empty")
                raise TimeoutException(
                    "AsyncSTMChannel is empty inside active transaction"
                )
            item, next_q = q.dequeue()
            self._items.set(next_q)
            on_commit(self._wake_putters, False)
            return item

        deadline = time.monotonic() + timeout if timeout is not None else None
        while True:

            @atomically
            def _do_get() -> Any:
                q = self._items.deref()
                if not q:
                    return _CH_CLOSED if self._closed.deref() else _CH_WAIT
                item, next_q = q.dequeue()
                self._items.set(next_q)
                on_commit(self._wake_putters, False)
                return item

            res = _do_get()
            if res is _CH_CLOSED:
                raise QueueClosedException("AsyncSTMChannel is closed and empty")
            if res is not _CH_WAIT:
                return cast(T, res)

            with self._cond:
                if len(self._items.deref()) > 0 or self._closed.deref():
                    continue
                if deadline is not None:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        raise TimeoutException(
                            f"AsyncSTMChannel.receive_sync() timed out after {timeout}s"
                        )
                    self._cond.wait(timeout=rem)
                else:
                    self._cond.wait()

    def close(self) -> None:
        self._closed.reset(True)
        self._wake_getters(wake_all=True)
        self._wake_putters(wake_all=True)

    def is_closed(self) -> bool:
        return self._closed.deref()

    def size(self) -> int:
        return len(self._items.deref())

    def empty(self) -> bool:
        return self.size() == 0

    def full(self) -> bool:
        return self._maxsize > 0 and self.size() >= self._maxsize

    def __aiter__(self) -> AsyncIterator[T]:
        return self

    async def __anext__(self) -> T:
        try:
            return await self.receive()
        except QueueClosedException as exc:
            raise StopAsyncIteration from exc
