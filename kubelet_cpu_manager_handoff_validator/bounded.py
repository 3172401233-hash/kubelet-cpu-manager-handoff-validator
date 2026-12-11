"""Bounded maps, queues and rings with item-count and serialized-byte caps."""

from __future__ import annotations

import dataclasses
import sys
from collections import deque
from enum import Enum
from typing import Any, Deque, Dict, Iterator, List

from .errors import CapacityExceeded


def jsonable(value: Any) -> Any:
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {key: jsonable(item) for key, item in dataclasses.asdict(value).items()}
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {str(key): jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted(jsonable(item) for item in value)
    if isinstance(value, bytes):
        return value.hex()
    return value


def estimate_bytes(value: Any) -> int:
    """Estimate retained object bytes from actual Python object sizes."""
    seen: set[int] = set()

    def size(item: Any) -> int:
        if item is None or isinstance(item, bool):
            return sys.getsizeof(item)
        if isinstance(item, Enum):
            return size(item.value)
        if isinstance(item, str):
            return sys.getsizeof(item) + len(item.encode("utf-8"))
        if isinstance(item, bytes):
            return sys.getsizeof(item) + len(item)
        if isinstance(item, int):
            return sys.getsizeof(item)
        if dataclasses.is_dataclass(item) and not isinstance(item, type):
            marker = id(item)
            if marker in seen:
                return 0
            seen.add(marker)
            total = sys.getsizeof(item)
            for field in dataclasses.fields(item):
                total += size(getattr(item, field.name))
            return total
        if isinstance(item, dict):
            total = sys.getsizeof(item)
            for key, val in item.items():
                total += size(key) + size(val)
            return total
        if isinstance(item, (list, tuple, set, frozenset)):
            total = sys.getsizeof(item)
            for val in item:
                total += size(val)
            return total
        return sys.getsizeof(item)

    return size(value) + 32


class BoundedMap:
    def __init__(self, name: str, max_items: int, max_bytes: int) -> None:
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._data: Dict[Any, Any] = {}
        self._bytes = 0
        self.rejected = 0

    @staticmethod
    def _entry_size(key: Any, value: Any) -> int:
        return estimate_bytes(key) + estimate_bytes(value)

    def put(self, key: Any, value: Any) -> Any:
        if key in self._data:
            old = self._data[key]
            self._bytes -= self._entry_size(key, old)

        size = self._entry_size(key, value)
        if key not in self._data and len(self._data) >= self.max_items:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} item limit {self.max_items} reached",
                details={"surface": self.name, "limit": "items",
                        "maxItems": self.max_items,
                        "currentItems": len(self._data)},
            )
        if self._bytes + size > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} byte limit {self.max_bytes} reached",
                details={"surface": self.name, "limit": "bytes",
                        "maxBytes": self.max_bytes,
                        "currentBytes": self._bytes,
                        "incomingBytes": size},
            )

        self._data[key] = value
        self._bytes += size
        return value

    def get(self, key: Any, default: Any = None) -> Any:
        return self._data.get(key, default)

    def require(self, key: Any) -> Any:
        try:
            return self._data[key]
        except KeyError as exc:
            raise KeyError(f"{self.name} missing key {key!r}") from exc

    def remove(self, key: Any) -> Any:
        value = self._data.pop(key)
        self._bytes -= self._entry_size(key, value)
        return value

    def contains(self, key: Any) -> bool:
        return key in self._data

    def __contains__(self, key: Any) -> bool:
        return key in self._data

    def __getitem__(self, key: Any) -> Any:
        return self._data[key]

    def __setitem__(self, key: Any, value: Any) -> None:
        self.put(key, value)

    def __delitem__(self, key: Any) -> None:
        self.remove(key)

    def __len__(self) -> int:
        return len(self._data)

    def items(self) -> Iterator[Tuple[Any, Any]]:
        return iter(self._data.items())

    def keys(self) -> Any:
        return self._data.keys()

    def values(self) -> Any:
        return self._data.values()

    def list_values(self) -> List[Any]:
        return list(self._data.values())

    def memory_bytes(self) -> int:
        return max(0, self._bytes)

    def usage(self) -> Dict[str, int]:
        return {
            "items": len(self._data),
            "maxItems": self.max_items,
            "bytes": self.memory_bytes(),
            "maxBytes": self.max_bytes,
            "rejected": self.rejected,
        }

    def snapshot(self) -> Dict[Any, Any]:
        return dict(self._data)

    def clear(self) -> None:
        self._data.clear()
        self._bytes = 0


class BoundedQueue:
    def __init__(self, name: str, max_items: int, max_bytes: int) -> None:
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._items: Deque[Any] = deque()
        self._bytes = 0
        self.rejected = 0

    def push(self, item: Any) -> Any:
        size = estimate_bytes(item)
        if len(self._items) >= self.max_items:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} item limit {self.max_items} reached",
                details={"surface": self.name, "limit": "items",
                        "maxItems": self.max_items,
                        "currentItems": len(self._items)},
            )
        if self._bytes + size > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} byte limit {self.max_bytes} reached",
                details={"surface": self.name, "limit": "bytes",
                        "maxBytes": self.max_bytes,
                        "currentBytes": self._bytes,
                        "incomingBytes": size},
            )
        self._items.append(item)
        self._bytes += size
        return item

    def pop_left(self) -> Any:
        item = self._items.popleft()
        self._bytes -= estimate_bytes(item)
        return item

    def peek(self) -> Any:
        return self._items[0]

    def list(self) -> List[Any]:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def memory_bytes(self) -> int:
        return max(0, self._bytes)

    def usage(self) -> Dict[str, int]:
        return {
            "items": len(self._items),
            "maxItems": self.max_items,
            "bytes": self.memory_bytes(),
            "maxBytes": self.max_bytes,
            "rejected": self.rejected,
        }

    def clear(self) -> None:
        self._items.clear()
        self._bytes = 0


class BoundedRing:
    """Bounded audit/WAL ring with deterministic oldest-first eviction."""

    def __init__(self, name: str, max_items: int, max_bytes: int) -> None:
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._items: Deque[Any] = deque()
        self._bytes = 0
        self.evicted = 0
        self.rejected = 0

    def add(self, item: Any) -> Any:
        size = estimate_bytes(item)
        if size > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} item larger than byte budget",
                details={"surface": self.name, "itemBytes": size,
                        "maxBytes": self.max_bytes},
            )
        self._items.append(item)
        self._bytes += size
        while len(self._items) > self.max_items or self._bytes > self.max_bytes:
            old = self._items.popleft()
            self._bytes -= estimate_bytes(old)
            self.evicted += 1
        return item

    def list(self) -> List[Any]:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def memory_bytes(self) -> int:
        return max(0, self._bytes)

    def usage(self) -> Dict[str, int]:
        return {
            "items": len(self._items),
            "maxItems": self.max_items,
            "bytes": self.memory_bytes(),
            "maxBytes": self.max_bytes,
            "evicted": self.evicted,
            "rejected": self.rejected,
        }
