"""核心协议对象与不变量追踪。

本模块只描述可验证的序列代次块协议，不依赖网络或第三方库。
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional


class SequenceFailoverError(Exception):
    """序列故障切换校验中的基础错误。"""


class FencedEpochError(SequenceFailoverError):
    """使用旧代次访问当前权威节点。"""

    def __init__(self, message: str, current_epoch: Optional[int] = None):
        super().__init__(message)
        self.current_epoch = current_epoch


class StaleBlockError(SequenceFailoverError):
    """本地块已被栅栏、耗尽或租约过期，不能继续发号。"""


class DuplicateIdError(SequenceFailoverError):
    """同一个已确认 ID 被发放给两个不同分配记录。"""


class BlockCapacityError(SequenceFailoverError):
    """本地块缓存或权威授权记录达到硬上限。"""


@dataclass(frozen=True)
class Range:
    """闭区间整数 ID 范围。"""

    start: int
    end: int

    def __post_init__(self) -> None:
        if not isinstance(self.start, int) or not isinstance(self.end, int):
            raise TypeError("range endpoints must be integers")
        if self.start < 1 or self.end < self.start:
            raise ValueError("invalid range: [%s, %s]" % (self.start, self.end))

    @property
    def length(self) -> int:
        return self.end - self.start + 1

    def contains(self, value: int) -> bool:
        return self.start <= value <= self.end


@dataclass(frozen=True)
class BlockTicket:
    """权威节点持久化授予的一段不重叠 ID 范围。

    epoch 是选举代次/栅栏 token；block_id 在单个序列内单调且唯一。
    范围一旦授予，其端点不会被修改，因此旧票据不能通过本地改写续命。
    """

    sequence_name: str
    epoch: int
    block_id: int
    owner_role: str
    owner_id: str
    start: int
    end: int
    granted_at: float
    ttl_seconds: float
    from_reclaim: bool = False

    @property
    def range(self) -> Range:
        return Range(self.start, self.end)

    def __post_init__(self) -> None:
        if self.epoch < 0 or self.block_id < 0:
            raise ValueError("epoch and block_id must be non-negative")
        if self.ttl_seconds <= 0:
            raise ValueError("lease ttl must be positive")
        Range(self.start, self.end)


@dataclass
class LocalBlock:
    """节点、代理或客户端持有的可消费块。

    分配严格按游标顺序进行，因此 ``cursor`` 之前的 ID 均已交给调用方；
    栅栏对账时只需上报游标，未消费后缀即可安全进入回收池。
    """

    ticket: BlockTicket
    expires_at: float
    cursor: int
    issued_count: int = 0
    renewals: int = 0
    last_renewed_at: float = 0.0
    status: str = "ACTIVE"

    def __post_init__(self) -> None:
        if self.cursor < self.ticket.start or self.cursor > self.ticket.end + 1:
            raise ValueError("cursor is outside ticket range")

    @property
    def block_id(self) -> int:
        return self.ticket.block_id

    @property
    def epoch(self) -> int:
        return self.ticket.epoch

    @property
    def remaining(self) -> int:
        return max(0, self.ticket.end - self.cursor + 1)

    def is_usable(self, now: float, current_epoch: int) -> bool:
        return (
            self.status == "ACTIVE"
            and self.ticket.epoch == current_epoch
            and self.cursor <= self.ticket.end
            and now < self.expires_at
        )

    def allocate(self, now: float, current_epoch: int) -> int:
        if not self.is_usable(now, current_epoch):
            reasons = []
            if self.status != "ACTIVE":
                reasons.append("status=%s" % self.status)
            if self.ticket.epoch != current_epoch:
                reasons.append("epoch=%s current=%s" % (self.ticket.epoch, current_epoch))
            if self.cursor > self.ticket.end:
                reasons.append("exhausted")
            if now >= self.expires_at:
                reasons.append("lease expired at %s" % self.expires_at)
            raise StaleBlockError(
                "block %s cannot allocate: %s" % (self.block_id, ", ".join(reasons))
            )
        value = self.cursor
        self.cursor += 1
        self.issued_count += 1
        if self.cursor > self.ticket.end:
            self.status = "EXHAUSTED"
        return value

    def mark_fenced(self) -> None:
        self.status = "FENCED"


@dataclass(frozen=True)
class GenerationFence:
    """新代次生效的栅栏消息。"""

    sequence_name: str
    epoch: int
    leader_id: str
    issued_at: float
    reason: str = "primary-failover"


@dataclass(frozen=True)
class AllocationRecord:
    """一次已发放 ID 的可审计轨迹。"""

    sequence_name: str
    value: int
    epoch: int
    block_id: int
    owner_role: str
    owner_id: str
    allocated_at: float
    connection_id: Optional[str] = None
    safe_reclaimed: bool = False


@dataclass
class Waiter:
    """一个等待分配的请求状态；队列容量由 BoundedWaitQueue 强制。"""

    waiter_id: str
    owner_role: str
    owner_id: str
    created_at: float
    deadline: float
    requested_size: int = 1
    connection_id: Optional[str] = None
    state: str = "WAITING"


class FakeClock:
    """确定性虚拟时钟，用于故障切换时序校验。"""

    def __init__(self, start: float = 0.0):
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        if seconds < 0:
            raise ValueError("clock cannot move backwards")
        self.now += seconds
        return self.now


class UniqueLedger:
    """按序列保存所有已确认 ID，发现重复时返回旧记录而不是覆盖。"""

    def __init__(self) -> None:
        self._records: Dict[str, Dict[int, AllocationRecord]] = {}

    def record(self, allocation: AllocationRecord) -> Optional[AllocationRecord]:
        table = self._records.setdefault(allocation.sequence_name, {})
        existing = table.get(allocation.value)
        if existing is not None:
            return existing
        table[allocation.value] = allocation
        return None

    def assert_unique(self, allocation: AllocationRecord) -> None:
        existing = self.record(allocation)
        if existing is not None:
            raise DuplicateIdError(
                "duplicate ID %s in sequence %s: existing=%s new=%s"
                % (
                    allocation.value,
                    allocation.sequence_name,
                    existing,
                    allocation,
                )
            )

    def values(self, sequence_name: str = "SEQ") -> List[int]:
        return sorted(self._records.get(sequence_name, {}).keys())

    def records(self, sequence_name: str = "SEQ") -> List[AllocationRecord]:
        table = self._records.get(sequence_name, {})
        return [table[value] for value in sorted(table)]

    def __len__(self) -> int:
        return sum(len(table) for table in self._records.values())


@dataclass
class FailoverTiming:
    started_at: float = 0.0
    election_completed_at: float = 0.0
    epoch_committed_at: float = 0.0
    fence_delivered_at: float = 0.0
    reconciled_at: float = 0.0
    first_new_epoch_allocation_at: Optional[float] = None
    deadline_seconds: float = 5.0

    @property
    def recovery_seconds(self) -> Optional[float]:
        if self.first_new_epoch_allocation_at is None:
            return None
        return self.first_new_epoch_allocation_at - self.started_at

    @property
    def cutover_seconds(self) -> float:
        return self.fence_delivered_at - self.started_at

    def passes_deadline(self) -> bool:
        recovery = self.recovery_seconds
        return recovery is not None and recovery <= self.deadline_seconds
