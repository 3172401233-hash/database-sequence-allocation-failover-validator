"""有界内存记账和等待队列。

所有缓存、等待者和授权记录都通过这里记账；超过条目数或字节预算时立即拒绝，
而不是让队列/缓存无界增长。
"""

from collections import OrderedDict
from dataclasses import dataclass, fields, is_dataclass
import sys
from typing import Any, Dict, Optional


class ResourceLimitExceeded(Exception):
    """条目数或字节内存上限被突破。"""


def estimate_bytes(value: Any, seen: Optional[set] = None) -> int:
    """保守估算一个纯 Python 对象图占用的字节数。"""
    if seen is None:
        seen = set()
    object_id = id(value)
    if object_id in seen:
        return 0
    seen.add(object_id)

    if value is None or isinstance(value, (bool, int, float, str, bytes, bytearray)):
        return sys.getsizeof(value)

    if is_dataclass(value) and not isinstance(value, type):
        total = sys.getsizeof(value)
        for field in fields(value):
            try:
                field_value = getattr(value, field.name)
            except AttributeError:
                continue
            total += estimate_bytes(field_value, seen)
        return total

    if isinstance(value, dict):
        total = sys.getsizeof(value)
        for key, item in value.items():
            total += estimate_bytes(key, seen)
            total += estimate_bytes(item, seen)
        return total

    if isinstance(value, (list, tuple, set, frozenset)):
        total = sys.getsizeof(value)
        for item in value:
            total += estimate_bytes(item, seen)
        return total

    return sys.getsizeof(value)


@dataclass
class MemorySnapshot:
    name: str
    limit_bytes: int
    used_bytes: int
    peak_bytes: int
    charges: int


class MemoryBudget:
    """单个组件的真实字节预算和峰值记录。"""

    def __init__(self, name: str, limit_bytes: int):
        self.name = name
        self.limit_bytes = limit_bytes
        self.used_bytes = 0
        self.peak_bytes = 0
        self._charge_sizes: Dict[str, int] = {}

    def charge(self, item: Any, key: str) -> int:
        if key in self._charge_sizes:
            return self._charge_sizes[key]
        size = estimate_bytes(item)
        if self.used_bytes + size > self.limit_bytes:
            raise ResourceLimitExceeded(
                "%s memory limit exceeded: used=%d charge=%d limit=%d"
                % (self.name, self.used_bytes, size, self.limit_bytes)
            )
        self.used_bytes += size
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)
        self._charge_sizes[key] = size
        return size

    def release(self, key: str) -> int:
        size = self._charge_sizes.pop(key, 0)
        self.used_bytes = max(0, self.used_bytes - size)
        return size

    def snapshot(self) -> MemorySnapshot:
        return MemorySnapshot(
            name=self.name,
            limit_bytes=self.limit_bytes,
            used_bytes=self.used_bytes,
            peak_bytes=self.peak_bytes,
            charges=len(self._charge_sizes),
        )


class BoundedWaitQueue:
    """带条目数和字节预算的等待分配队列。"""

    def __init__(self, name: str, max_items: int, memory_limit_bytes: int):
        self.name = name
        self.max_items = max_items
        self.budget = MemoryBudget(name + "-waiters", memory_limit_bytes)
        self._items: "OrderedDict[str, Any]" = OrderedDict()
        self.total_added = 0
        self.total_completed = 0
        self.total_rejected = 0

    def add(self, waiter: Any) -> None:
        waiter_id = waiter.waiter_id
        if waiter_id in self._items:
            raise ValueError("duplicate waiter id: %s" % waiter_id)
        if len(self._items) >= self.max_items:
            self.total_rejected += 1
            raise ResourceLimitExceeded(
                "%s waiter queue full: max_items=%d" % (self.name, self.max_items)
            )
        self.budget.charge(waiter, waiter_id)
        self._items[waiter_id] = waiter
        self.total_added += 1

    def complete(self, waiter_id: str) -> Optional[Any]:
        waiter = self._items.pop(waiter_id, None)
        if waiter is not None:
            self.budget.release(waiter_id)
            self.total_completed += 1
        return waiter

    def __len__(self) -> int:
        return len(self._items)

    def snapshot(self) -> Dict[str, Any]:
        memory = self.budget.snapshot()
        return {
            "name": self.name,
            "length": len(self._items),
            "max_items": self.max_items,
            "used_bytes": memory.used_bytes,
            "peak_bytes": memory.peak_bytes,
            "limit_bytes": memory.limit_bytes,
            "total_added": self.total_added,
            "total_completed": self.total_completed,
            "total_rejected": self.total_rejected,
        }
