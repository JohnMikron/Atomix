import json
from typing import (
    Any,
    Callable,
    Dict,
    Generic,
    Iterable,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    Type,
    TypeVar,
    cast,
)

T = TypeVar("T")
R = TypeVar("R")
K = TypeVar("K")
V = TypeVar("V")

_VEC_BITS = 5
_VEC_WIDTH = 1 << _VEC_BITS  # 32
_VEC_MASK = _VEC_WIDTH - 1  # 31


def _tail_offset(count: int) -> int:
    if count < _VEC_WIDTH:
        return 0
    return ((count - 1) >> _VEC_BITS) << _VEC_BITS


def _new_path(
    level: int, node: List[Any], owned: Optional[Set[int]] = None
) -> List[Any]:
    if level == 0:
        return node
    ret: List[Any] = [_new_path(level - _VEC_BITS, node, owned)]
    if owned is not None:
        owned.add(id(ret))
    return ret


def _push_tail(
    count: int,
    level: int,
    parent: List[Any],
    tail_node: List[Any],
    owned: Optional[Set[int]] = None,
) -> List[Any]:
    subidx = ((count - 1) >> level) & _VEC_MASK
    if owned is not None and id(parent) in owned:
        ret = parent
    else:
        ret = list(parent)
        if owned is not None:
            owned.add(id(ret))

    if level == _VEC_BITS:
        node_to_insert = tail_node
    elif subidx < len(parent) and parent[subidx] is not None:
        node_to_insert = _push_tail(
            count, level - _VEC_BITS, parent[subidx], tail_node, owned
        )
    else:
        node_to_insert = _new_path(level - _VEC_BITS, tail_node, owned)

    if subidx < len(ret):
        ret[subidx] = node_to_insert
    else:
        while len(ret) < subidx:
            ret.append(None)
        ret.append(node_to_insert)
    return ret


def _pop_tail(
    count: int,
    level: int,
    node: List[Any],
    owned: Optional[Set[int]] = None,
) -> Optional[List[Any]]:
    subidx = ((count - 2) >> level) & _VEC_MASK
    if level > _VEC_BITS:
        new_child = _pop_tail(count, level - _VEC_BITS, node[subidx], owned)
        if new_child is None and subidx == 0:
            return None
        if owned is not None and id(node) in owned:
            ret = node
        else:
            ret = list(node)
            if owned is not None:
                owned.add(id(ret))
        ret[subidx] = new_child
        if new_child is None and subidx == len(ret) - 1:
            ret.pop()
        return ret
    elif subidx == 0:
        return None
    else:
        if owned is not None and id(node) in owned:
            ret = node
        else:
            ret = list(node)
            if owned is not None:
                owned.add(id(ret))
        if subidx == len(ret) - 1:
            ret.pop()
        else:
            ret[subidx] = None
        return ret


def _do_assoc(
    level: int,
    node: List[Any],
    index: int,
    value: Any,
    owned: Optional[Set[int]] = None,
) -> List[Any]:
    if owned is not None and id(node) in owned:
        ret = node
    else:
        ret = list(node)
        if owned is not None:
            owned.add(id(ret))
    if level == 0:
        ret[index & _VEC_MASK] = value
    else:
        subidx = (index >> level) & _VEC_MASK
        ret[subidx] = _do_assoc(level - _VEC_BITS, ret[subidx], index, value, owned)
    return ret


def _array_for(
    count: int, shift: int, root: List[Any], tail: List[T], index: int
) -> List[T]:
    if index >= _tail_offset(count):
        return tail
    node: Any = root
    level = shift
    while level > 0:
        node = node[(index >> level) & _VEC_MASK]
        level -= _VEC_BITS
    return cast(List[T], node)


def _iter_trie(node: List[Any], level: int) -> Iterator[Any]:
    if level == 0:
        yield from node
    else:
        for child in node:
            if child is not None:
                yield from _iter_trie(child, level - _VEC_BITS)


class TransientVector(Generic[T]):
    """
    Mutable transient vector backed by a 32-way bit-partitioned trie + tail buffer.

    Provides true O(1) amortized conj/pop, O(log32 N) indexed updates with in-place
    mutation of owned nodes, and O(1) freezing into an immutable PersistentVector.
    """

    __slots__ = (
        "_count",
        "_shift",
        "_root",
        "_tail",
        "_owned",
        "_json_encoder",
        "_editable",
    )

    def __init__(
        self,
        items: Iterable[T] = (),
        shift: int = _VEC_BITS,
        json_encoder: Optional[Callable[[T], Any]] = None,
        *,
        _from_persistent: Optional[Tuple[int, int, List[Any], List[T]]] = None,
    ) -> None:
        self._json_encoder = json_encoder or (lambda x: x)
        self._editable = True
        self._owned: Set[int] = set()

        if _from_persistent is not None:
            count, p_shift, root, tail = _from_persistent
            self._count = count
            self._shift = p_shift
            self._root: List[Any] = root
            # Shallow copy of <=32-element tail is O(1)
            self._tail: List[T] = list(tail)
            self._owned.add(id(self._tail))
        else:
            self._count = 0
            self._shift = _VEC_BITS
            self._root = []
            self._tail = []
            self._owned.add(id(self._root))
            self._owned.add(id(self._tail))
            for item in items:
                self.conj(item)

    def _ensure_editable(self) -> None:
        if not self._editable:
            raise RuntimeError(
                "Transient vector cannot be modified after persistent() call"
            )

    def __len__(self) -> int:
        return self._count

    def __getitem__(self, index: int) -> T:
        if index < 0:
            index += self._count
        if index < 0 or index >= self._count:
            raise IndexError(f"Index {index} out of range")
        return _array_for(self._count, self._shift, self._root, self._tail, index)[
            index & _VEC_MASK
        ]

    def conj(self, value: T) -> "TransientVector[T]":
        self._ensure_editable()
        if len(self._tail) < _VEC_WIDTH:
            self._tail.append(value)
            self._count += 1
            return self

        # Tail is full (32 elements): push tail into trie
        tail_node = self._tail
        if (self._count >> _VEC_BITS) > (1 << self._shift):
            new_root: List[Any] = [
                self._root,
                _new_path(self._shift, tail_node, self._owned),
            ]
            self._owned.add(id(new_root))
            self._root = new_root
            self._shift += _VEC_BITS
        else:
            self._root = _push_tail(
                self._count, self._shift, self._root, tail_node, self._owned
            )

        self._tail = [value]
        self._owned.add(id(self._tail))
        self._count += 1
        return self

    def assoc(self, index: int, value: T) -> "TransientVector[T]":
        self._ensure_editable()
        if index < 0:
            index += self._count
        if index < 0 or index >= self._count:
            raise IndexError(f"Index {index} out of range")
        if index >= _tail_offset(self._count):
            self._tail[index & _VEC_MASK] = value
            return self
        self._root = _do_assoc(self._shift, self._root, index, value, self._owned)
        return self

    def pop(self) -> "TransientVector[T]":
        self._ensure_editable()
        if self._count == 0:
            raise IndexError("Cannot pop empty vector")
        if self._count == 1:
            self._count = 0
            self._shift = _VEC_BITS
            self._root = []
            self._tail = []
            self._owned.add(id(self._root))
            self._owned.add(id(self._tail))
            return self

        if len(self._tail) > 1:
            self._tail.pop()
            self._count -= 1
            return self

        # Tail has 1 element: pull rightmost leaf from trie as new tail
        new_tail = _array_for(
            self._count, self._shift, self._root, self._tail, self._count - 2
        )
        new_root = _pop_tail(self._count, self._shift, self._root, self._owned)
        new_shift = self._shift
        if new_root is None:
            new_root = []
            self._owned.add(id(new_root))
        elif self._shift > _VEC_BITS and (len(new_root) < 2 or new_root[1] is None):
            new_root = new_root[0]
            new_shift -= _VEC_BITS

        self._root = new_root
        self._shift = new_shift
        if id(new_tail) not in self._owned:
            new_tail = list(new_tail)
            self._owned.add(id(new_tail))
        self._tail = new_tail
        self._count -= 1
        return self

    def persistent(self) -> "PersistentVector[T]":
        """Freeze this transient into an immutable PersistentVector in O(1) time."""
        self._ensure_editable()
        self._editable = False
        self._owned.clear()
        return PersistentVector(
            _internal=(self._count, self._shift, self._root, self._tail),
            json_encoder=self._json_encoder,
        )


class PersistentVector(Generic[T]):
    """
    Immutable vector backed by a 32-way bit-partitioned trie with tail optimization.

    Provides O(1) amortized conj/pop, O(log32 N) indexed lookup and update with
    structural sharing, and O(1) conversion to/from TransientVector.
    """

    __slots__ = ("_count", "_shift", "_root", "_tail", "_json_encoder", "_hash")

    @classmethod
    def empty(cls) -> "PersistentVector[T]":
        return cls(_internal=(0, _VEC_BITS, [], []))

    def __init__(
        self,
        items: Iterable[T] = (),
        shift: int = _VEC_BITS,
        json_encoder: Optional[Callable[[T], Any]] = None,
        _hash: Optional[int] = None,
        *,
        _internal: Optional[Tuple[int, int, List[Any], List[T]]] = None,
    ) -> None:
        self._json_encoder = json_encoder or (lambda x: x)
        self._hash = _hash
        if _internal is not None:
            self._count, self._shift, self._root, self._tail = _internal
        else:
            tv: TransientVector[T] = TransientVector(
                items, json_encoder=self._json_encoder
            )
            self._count = tv._count
            self._shift = tv._shift
            self._root = tv._root
            self._tail = tv._tail
            tv._editable = False
            tv._owned.clear()

    def as_transient(self) -> TransientVector[T]:
        """Convert into a mutable TransientVector in O(1) time."""
        return TransientVector(
            json_encoder=self._json_encoder,
            _from_persistent=(self._count, self._shift, self._root, self._tail),
        )

    def __len__(self) -> int:
        return self._count

    def __bool__(self) -> bool:
        return self._count > 0

    def __getitem__(self, index: int) -> T:
        if index < 0:
            index += self._count
        if index < 0 or index >= self._count:
            raise IndexError(f"Index {index} out of range")
        return _array_for(self._count, self._shift, self._root, self._tail, index)[
            index & _VEC_MASK
        ]

    def first(self) -> Optional[T]:
        return self[0] if self._count > 0 else None

    def last(self) -> Optional[T]:
        return self._tail[-1] if self._count > 0 else None

    def conj(self, value: T) -> "PersistentVector[T]":
        if len(self._tail) < _VEC_WIDTH:
            new_tail = self._tail + [value]
            return PersistentVector(
                _internal=(self._count + 1, self._shift, self._root, new_tail),
                json_encoder=self._json_encoder,
            )

        tail_node = self._tail
        if (self._count >> _VEC_BITS) > (1 << self._shift):
            new_root: List[Any] = [self._root, _new_path(self._shift, tail_node)]
            new_shift = self._shift + _VEC_BITS
        else:
            new_root = _push_tail(self._count, self._shift, self._root, tail_node)
            new_shift = self._shift

        return PersistentVector(
            _internal=(self._count + 1, new_shift, new_root, [value]),
            json_encoder=self._json_encoder,
        )

    def assoc(self, index: int, value: T) -> "PersistentVector[T]":
        if index < 0:
            index += self._count
        if index < 0 or index >= self._count:
            raise IndexError(f"Index {index} out of range")
        if index >= _tail_offset(self._count):
            new_tail = list(self._tail)
            new_tail[index & _VEC_MASK] = value
            return PersistentVector(
                _internal=(self._count, self._shift, self._root, new_tail),
                json_encoder=self._json_encoder,
            )
        new_root = _do_assoc(self._shift, self._root, index, value)
        return PersistentVector(
            _internal=(self._count, self._shift, new_root, self._tail),
            json_encoder=self._json_encoder,
        )

    def pop(self) -> "PersistentVector[T]":
        if self._count == 0:
            raise IndexError("Cannot pop empty vector")
        if self._count == 1:
            return PersistentVector(
                _internal=(0, _VEC_BITS, [], []),
                json_encoder=self._json_encoder,
            )
        if len(self._tail) > 1:
            return PersistentVector(
                _internal=(self._count - 1, self._shift, self._root, self._tail[:-1]),
                json_encoder=self._json_encoder,
            )

        new_tail = _array_for(
            self._count, self._shift, self._root, self._tail, self._count - 2
        )
        new_root = _pop_tail(self._count, self._shift, self._root)
        new_shift = self._shift
        if new_root is None:
            new_root = []
        elif self._shift > _VEC_BITS and (len(new_root) < 2 or new_root[1] is None):
            new_root = new_root[0]
            new_shift -= _VEC_BITS

        return PersistentVector(
            _internal=(self._count - 1, new_shift, new_root, new_tail),
            json_encoder=self._json_encoder,
        )

    def rest(self) -> "PersistentVector[T]":
        if self._count <= 1:
            return PersistentVector.empty()
        it = iter(self)
        next(it)
        return PersistentVector.from_seq(it)

    def _slice(self, start: int, end: int) -> "PersistentVector[T]":
        items = self.to_list()[start:end]
        return PersistentVector(items, json_encoder=self._json_encoder)

    def map(self, fn: Callable[[T], R]) -> "PersistentVector[R]":
        return PersistentVector.from_seq(fn(x) for x in self)

    def filter(self, pred: Callable[[T], bool]) -> "PersistentVector[T]":
        return PersistentVector.from_seq(x for x in self if pred(x))

    def reduce(self, fn: Callable[[R, T], R], initial: R) -> R:
        result = initial
        for x in self:
            result = fn(result, x)
        return result

    def to_list(self) -> List[T]:
        return list(self)

    def to_json(self) -> str:
        return json.dumps([self._json_encoder(x) for x in self], default=str)

    @classmethod
    def from_json(
        cls: Type["PersistentVector[T]"],
        json_str: str,
        decoder: Optional[Callable[[Any], T]] = None,
    ) -> "PersistentVector[T]":
        items = json.loads(json_str)
        if decoder:
            items = [decoder(x) for x in items]
        return cls(items)

    @classmethod
    def from_seq(cls, seq: Iterable[T]) -> "PersistentVector[T]":
        return cls(seq)

    def __iter__(self) -> Iterator[T]:
        if self._root:
            yield from _iter_trie(self._root, self._shift)
        yield from self._tail

    def __contains__(self, item: T) -> bool:
        return any(x == item for x in self)

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, PersistentVector):
            if self._count != other._count:
                return False
            return all(a == b for a, b in zip(self, other))
        if isinstance(other, (list, tuple)):
            if self._count != len(other):
                return False
            return all(a == b for a, b in zip(self, other))
        return False

    def __hash__(self) -> int:
        if self._hash is None:
            self._hash = hash(tuple(self))
        return self._hash

    def __repr__(self) -> str:
        return f"PersistentVector({self.to_list()})"

    def __add__(self, other: "PersistentVector[T]") -> "PersistentVector[T]":
        if not isinstance(other, PersistentVector):
            raise TypeError(f"Can only concatenate PersistentVector, not {type(other)}")
        tv = self.as_transient()
        for item in other:
            tv.conj(item)
        return tv.persistent()


class TransientHashMap(Generic[K, V]):
    """
    Mutable transient HAMT hash map with path-owned in-place mutation.

    Converts from and back to PersistentHashMap in O(1) time via copy-on-write
    ownership tracking (no full dict export or trie rebuild).
    """

    __slots__ = ("_root", "_size", "_owned", "_json_encoder", "_editable")

    BITS = 5
    MASK = (1 << BITS) - 1
    BUCKET_SIZE = 8

    def __init__(
        self,
        initial_dict: Optional[Dict[K, V]] = None,
        json_encoder: Optional[Callable[[V], Any]] = None,
        *,
        _from_persistent: Optional[Tuple[Dict[int, Any], int]] = None,
    ) -> None:
        self._json_encoder = json_encoder or (lambda x: x)
        self._editable = True
        self._owned: Set[int] = set()

        if _from_persistent is not None:
            root, size = _from_persistent
            self._root: Dict[int, Any] = root
            self._size = size
        else:
            self._root = {}
            self._size = 0
            self._owned.add(id(self._root))
            if initial_dict:
                for k, v in initial_dict.items():
                    self.assoc(k, v)

    def _ensure_editable(self) -> None:
        if not self._editable:
            raise RuntimeError(
                "Transient hash map cannot be modified after persistent() call"
            )

    def __len__(self) -> int:
        return self._size

    def __getitem__(self, key: K) -> V:
        _sentinel = object()
        result = self.get(key, default=_sentinel)
        if result is _sentinel:
            raise KeyError(key)
        return cast(V, result)

    def get(self, key: K, default: Any = None) -> Any:
        h = hash(key)
        node = self._root
        shift = 0
        while node:
            idx = (h >> shift) & self.MASK
            if idx not in node:
                return default
            entry = node[idx]
            if isinstance(entry, dict):
                node = entry
                shift += self.BITS
            elif isinstance(entry, list):
                for k, v in entry:
                    if k == key:
                        return v
                return default
            else:
                return default
        return default

    def _ensure_node_owned(self, node: Dict[int, Any]) -> Dict[int, Any]:
        if id(node) in self._owned:
            return node
        copied = dict(node)
        self._owned.add(id(copied))
        return copied

    def _assoc_mut(
        self, node: Dict[int, Any], h: int, key: K, value: V, shift: int = 0
    ) -> Tuple[Dict[int, Any], bool]:
        idx = (h >> shift) & self.MASK
        target = self._ensure_node_owned(node)
        added = False

        if idx not in target:
            bucket: List[List[Any]] = [[key, value]]
            self._owned.add(id(bucket))
            target[idx] = bucket
            added = True
        else:
            entry = target[idx]
            if isinstance(entry, dict):
                child, added = self._assoc_mut(entry, h, key, value, shift + self.BITS)
                target[idx] = child
            elif isinstance(entry, list):
                if id(entry) in self._owned:
                    bucket = entry
                else:
                    bucket = [list(pair) for pair in entry]
                    self._owned.add(id(bucket))
                    target[idx] = bucket

                found = False
                is_exact_hash = False
                for pair in bucket:
                    if pair[0] == key:
                        pair[1] = value
                        found = True
                    if hash(pair[0]) == h:
                        is_exact_hash = True

                if not found:
                    if is_exact_hash or len(bucket) < self.BUCKET_SIZE:
                        bucket.append([key, value])
                        added = True
                    else:
                        sub_node: Dict[int, Any] = {}
                        self._owned.add(id(sub_node))
                        for k, v in bucket:
                            sub_node, _ = self._assoc_mut(
                                sub_node, hash(k), k, v, shift + self.BITS
                            )
                        sub_node, added = self._assoc_mut(
                            sub_node, h, key, value, shift + self.BITS
                        )
                        target[idx] = sub_node
        return target, added

    def _dissoc_mut(
        self, node: Dict[int, Any], h: int, key: K, shift: int = 0
    ) -> Tuple[Dict[int, Any], bool]:
        idx = (h >> shift) & self.MASK
        if idx not in node:
            return node, False
        entry = node[idx]
        target = self._ensure_node_owned(node)
        removed = False

        if isinstance(entry, dict):
            child, removed = self._dissoc_mut(entry, h, key, shift + self.BITS)
            if child:
                target[idx] = child
            else:
                del target[idx]
        elif isinstance(entry, list):
            if id(entry) in self._owned:
                bucket = entry
            else:
                bucket = [list(pair) for pair in entry]
                self._owned.add(id(bucket))
            new_len = len(bucket)
            bucket[:] = [pair for pair in bucket if pair[0] != key]
            if len(bucket) < new_len:
                removed = True
            if bucket:
                target[idx] = bucket
            else:
                del target[idx]
        return target, removed

    def assoc(self, key: K, value: V) -> "TransientHashMap[K, V]":
        self._ensure_editable()
        h = hash(key)
        self._root, added = self._assoc_mut(self._root, h, key, value, 0)
        if added:
            self._size += 1
        return self

    def dissoc(self, key: K) -> "TransientHashMap[K, V]":
        self._ensure_editable()
        h = hash(key)
        self._root, removed = self._dissoc_mut(self._root, h, key, 0)
        if removed:
            self._size -= 1
        return self

    def persistent(self) -> "PersistentHashMap[K, V]":
        """Freeze this transient into an immutable PersistentHashMap in O(1) time."""
        self._ensure_editable()
        self._editable = False
        self._owned.clear()
        return PersistentHashMap(
            self._root, self._size, json_encoder=self._json_encoder
        )


class PersistentHashMap(Generic[K, V]):
    """Immutable hashmap with structural sharing using HAMT (Hash Array Mapped Trie)."""

    __slots__ = ("_root", "_size", "_hash", "_json_encoder")

    BITS = 5
    MASK = (1 << BITS) - 1
    BUCKET_SIZE = 8

    def __init__(
        self,
        root: Optional[Dict[int, Any]] = None,
        size: int = 0,
        _hash: Optional[int] = None,
        json_encoder: Optional[Callable[[V], Any]] = None,
    ) -> None:
        self._root = root if root is not None else {}
        self._size = size
        self._hash = _hash
        self._json_encoder = json_encoder or (lambda x: x)

    def as_transient(self) -> TransientHashMap[K, V]:
        """Convert into a mutable TransientHashMap in O(1) time."""
        return TransientHashMap(
            json_encoder=self._json_encoder,
            _from_persistent=(self._root, self._size),
        )

    def __len__(self) -> int:
        return self._size

    def __bool__(self) -> bool:
        return self._size > 0

    def __getitem__(self, key: K) -> V:
        _sentinel = object()
        result = self.get(key, default=_sentinel)
        if result is _sentinel:
            raise KeyError(key)
        return cast(V, result)

    def get(self, key: K, default: Any = None) -> Any:
        h = hash(key)
        return self._get(self._root, h, key, default, 0)

    def _get(
        self, node: Dict[int, Any], h: int, key: K, default: Any, shift: int = 0
    ) -> Any:
        if not node:
            return default
        idx = (h >> shift) & self.MASK
        if idx not in node:
            return default
        entry = node[idx]
        if isinstance(entry, dict):
            return self._get(entry, h, key, default, shift + self.BITS)
        if isinstance(entry, list):
            for k, v in entry:
                if k == key:
                    return v
            return default
        return default

    def assoc(self, key: K, value: V) -> "PersistentHashMap[K, V]":
        h = hash(key)
        new_root, added = self._assoc(self._root, h, key, value, 0)
        return PersistentHashMap(
            new_root,
            self._size + (1 if added else 0),
            json_encoder=self._json_encoder,
        )

    def _assoc(
        self, node: Dict[int, Any], h: int, key: K, value: V, shift: int = 0
    ) -> Tuple[Dict[int, Any], bool]:
        idx = (h >> shift) & self.MASK
        new_node: Dict[int, Any] = dict(node)
        added = False

        if idx not in node:
            new_node[idx] = [[key, value]]
            added = True
        else:
            entry = node[idx]
            if isinstance(entry, dict):
                child, added = self._assoc(entry, h, key, value, shift + self.BITS)
                new_node[idx] = child
            elif isinstance(entry, list):
                new_list = []
                found = False
                is_exact_hash = False
                for k, v in entry:
                    if k == key:
                        # Preserve original key object on equal-key update (Python dict semantics).
                        new_list.append([k, value])
                        found = True
                    else:
                        new_list.append([k, v])
                    if hash(k) == h:
                        is_exact_hash = True

                if not found:
                    if is_exact_hash or len(entry) < self.BUCKET_SIZE:
                        new_list.append([key, value])
                        new_node[idx] = new_list
                        added = True
                    else:
                        sub_node: Dict[int, Any] = {}
                        for k, v in entry:
                            sub_node, _ = self._assoc(
                                sub_node, hash(k), k, v, shift + self.BITS
                            )
                        sub_node, added = self._assoc(
                            sub_node, h, key, value, shift + self.BITS
                        )
                        new_node[idx] = sub_node
                else:
                    new_node[idx] = new_list
        return new_node, added

    def dissoc(self, key: K) -> "PersistentHashMap[K, V]":
        h = hash(key)
        new_root, removed = self._dissoc(self._root, h, key, 0)
        return PersistentHashMap(
            new_root,
            self._size - (1 if removed else 0),
            json_encoder=self._json_encoder,
        )

    def _dissoc(
        self, node: Dict[int, Any], h: int, key: K, shift: int = 0
    ) -> Tuple[Dict[int, Any], bool]:
        idx = (h >> shift) & self.MASK
        if idx not in node:
            return node, False
        entry = node[idx]
        new_node: Dict[int, Any] = dict(node)
        removed = False

        if isinstance(entry, dict):
            child, removed = self._dissoc(entry, h, key, shift + self.BITS)
            if child:
                new_node[idx] = child
            else:
                del new_node[idx]
        elif isinstance(entry, list):
            new_list = [[k, v] for k, v in entry if k != key]
            if len(new_list) < len(entry):
                removed = True
            if new_list:
                new_node[idx] = new_list
            else:
                del new_node[idx]
        return new_node, removed

    def contains(self, key: K) -> bool:
        sentinel = object()
        return self.get(key, default=sentinel) is not sentinel

    def keys(self) -> Iterator[K]:
        yield from self._iter_keys(self._root)

    def _iter_keys(self, node: Dict[int, Any]) -> Iterator[K]:
        for entry in node.values():
            if isinstance(entry, dict):
                yield from self._iter_keys(entry)
            elif isinstance(entry, list):
                for k, _ in entry:
                    yield k

    def values(self) -> Iterator[V]:
        yield from self._iter_values(self._root)

    def _iter_values(self, node: Dict[int, Any]) -> Iterator[V]:
        for entry in node.values():
            if isinstance(entry, dict):
                yield from self._iter_values(entry)
            elif isinstance(entry, list):
                for _, v in entry:
                    yield v

    def items(self) -> Iterator[Tuple[K, V]]:
        yield from self._iter_items(self._root)

    def _iter_items(self, node: Dict[int, Any]) -> Iterator[Tuple[K, V]]:
        for entry in node.values():
            if isinstance(entry, dict):
                yield from self._iter_items(entry)
            elif isinstance(entry, list):
                for k, v in entry:
                    yield k, v

    def to_dict(self) -> Dict[K, V]:
        return dict(self.items())

    def to_json(self) -> str:
        items = {str(k): self._json_encoder(v) for k, v in self.items()}
        return json.dumps(items, default=str)

    @classmethod
    def from_json(
        cls: Type["PersistentHashMap[K, V]"],
        json_str: str,
        key_decoder: Optional[Callable[[Any], K]] = None,
        value_decoder: Optional[Callable[[Any], V]] = None,
    ) -> "PersistentHashMap[K, V]":
        items = json.loads(json_str)
        tm: TransientHashMap[K, V] = TransientHashMap()
        for k, v in items.items():
            key = key_decoder(k) if key_decoder else k
            value = value_decoder(v) if value_decoder else v
            tm.assoc(key, value)
        return tm.persistent()

    @classmethod
    def from_dict(cls, d: Dict[K, V]) -> "PersistentHashMap[K, V]":
        return TransientHashMap(d).persistent()

    def __iter__(self) -> Iterator[K]:
        return self.keys()

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, PersistentHashMap):
            return dict(self.items()) == dict(other.items())
        if isinstance(other, dict):
            return dict(self.items()) == other
        return False

    def __hash__(self) -> int:
        if self._hash is None:
            self._hash = hash(frozenset(self.items()))
        return self._hash

    def __repr__(self) -> str:
        items = ", ".join(f"{k!r}: {v!r}" for k, v in self.items())
        return f"PersistentHashMap({{{items}}})"
