"""序列权威节点与持久化分配状态的本地模型。

真实实现中，``SequenceStore`` 对应共识日志/持久化系统表中的序列状态；
本模块用单个进程内对象模拟该状态。块授权会立即推进不相交范围，
因此新旧代次不可能从同一个未协调高水位重复发号。
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional
import time

from .limits import FailoverLimits
from .memory import MemoryBudget, ResourceLimitExceeded
from .protocol import (
    BlockCapacityError,
    BlockTicket,
    FencedEpochError,
    Range,
)


@dataclass
class ReclaimInterval:
    """旧块中已经确认游标之后的未使用后缀。"""

    start: int
    end: int
    source_epoch: int
    source_block_id: int
    owner_id: str = ""

    @property
    def length(self) -> int:
        return self.end - self.start + 1


@dataclass
class AuthorityBlockRecord:
    """权威侧保存的块授权/租约/对账状态。"""

    ticket: BlockTicket
    lease_expires_at: float
    reported_cursor: Optional[int] = None
    reconciled: bool = False


@dataclass
class ReclaimReport:
    block_id: int
    epoch: int
    cursor: int
    reclaimed_range: Optional[Range]


class SequenceStore:
    """共识提交后的序列元数据：代次、下一高水位和安全回收区间。"""

    def __init__(
        self,
        sequence_name: str = "SEQ",
        limits: Optional[FailoverLimits] = None,
        initial_next_value: int = 1,
    ):
        self.sequence_name = sequence_name
        self.limits = limits or FailoverLimits()
        self.epoch = 0
        self.next_value = initial_next_value
        self.block_counter = 0
        self.reclaim_intervals: List[ReclaimInterval] = []
        self.block_records: Dict[int, AuthorityBlockRecord] = {}
        self.memory = MemoryBudget(
            "authority-" + sequence_name,
            self.limits.authority_memory_limit_bytes,
        )
        self.epoch_history: List[int] = [0]

    def bump_epoch(self, new_epoch: int) -> int:
        if new_epoch <= self.epoch:
            raise FencedEpochError(
                "epoch must increase: current=%s requested=%s"
                % (self.epoch, new_epoch),
                current_epoch=self.epoch,
            )
        self.epoch = new_epoch
        self.epoch_history.append(new_epoch)
        return self.epoch

    def add_reclaim_interval(self, interval: ReclaimInterval) -> None:
        """加入并合并相邻/重叠的安全回收区间。"""
        candidates = sorted(
            self.reclaim_intervals + [interval],
            key=lambda item: item.start,
        )
        merged: List[ReclaimInterval] = []
        for candidate in candidates:
            if merged and candidate.start <= merged[-1].end + 1:
                last = merged[-1]
                merged_owner = (
                    last.owner_id if last.owner_id == candidate.owner_id else ""
                )
                merged[-1] = ReclaimInterval(
                    start=last.start,
                    end=max(last.end, candidate.end),
                    source_epoch=last.source_epoch,
                    source_block_id=last.source_block_id,
                    owner_id=merged_owner,
                )
            else:
                merged.append(candidate)
        self.reclaim_intervals = merged

    def take_grant_range(self, size: int) -> tuple:
        """从最低可用回收区间或单调高水位取一段不相交范围。"""
        for index, interval in enumerate(self.reclaim_intervals):
            if interval.length >= size:
                start = interval.start
                end = start + size - 1
                if end == interval.end:
                    del self.reclaim_intervals[index]
                else:
                    self.reclaim_intervals[index] = ReclaimInterval(
                        start=end + 1,
                        end=interval.end,
                        source_epoch=interval.source_epoch,
                        source_block_id=interval.source_block_id,
                    )
                return Range(start, end), True

        grant_range = Range(self.next_value, self.next_value + size - 1)
        self.next_value += size
        return grant_range, False

    def take_handoff_range(self, owner_id: str) -> Optional[Range]:
        """取出某所有者经栅栏对账后的专属未消费残段。"""
        for index, interval in enumerate(self.reclaim_intervals):
            if interval.owner_id == owner_id:
                del self.reclaim_intervals[index]
                return Range(interval.start, interval.end)
        return None

    def evict_reconciled_blocks(self) -> int:
        evicted = 0
        for block_id, record in list(self.block_records.items()):
            if record.reconciled:
                self.memory.release("authority-block-%s" % block_id)
                del self.block_records[block_id]
                evicted += 1
        return evicted

    def register_block(self, record: AuthorityBlockRecord) -> None:
        block_id = record.ticket.block_id
        if block_id in self.block_records:
            raise BlockCapacityError("duplicate authority block %s" % block_id)
        if len(self.block_records) >= self.limits.max_authority_blocks:
            self.evict_reconciled_blocks()
        if len(self.block_records) >= self.limits.max_authority_blocks:
            raise BlockCapacityError(
                "authority block registry full: max=%d"
                % self.limits.max_authority_blocks
            )
        try:
            self.memory.charge(record, "authority-block-%s" % block_id)
        except ResourceLimitExceeded:
            raise BlockCapacityError("authority memory budget exhausted")
        self.block_records[block_id] = record

    def report_usage(
        self, block_id: int, cursor: int
    ) -> Optional[ReclaimReport]:
        record = self.block_records.get(block_id)
        if record is None:
            # 已对账并淘汰的块收到重复上报时，幂等成功。
            return None
        ticket = record.ticket
        if cursor < ticket.start or cursor > ticket.end + 1:
            raise ValueError(
                "usage cursor %s outside block %s range [%s,%s]"
                % (cursor, block_id, ticket.start, ticket.end)
            )
        record.reported_cursor = cursor
        if ticket.epoch >= self.epoch or record.reconciled:
            return ReclaimReport(block_id, ticket.epoch, cursor, None)

        reclaimed_range = None
        if cursor <= ticket.end:
            reclaimed_range = Range(cursor, ticket.end)
            self.add_reclaim_interval(
                ReclaimInterval(
                    start=cursor,
                    end=ticket.end,
                    source_epoch=ticket.epoch,
                    source_block_id=block_id,
                    owner_id=ticket.owner_id,
                )
            )
        record.reconciled = True
        return ReclaimReport(block_id, ticket.epoch, cursor, reclaimed_range)

    def state_snapshot(self) -> Dict[str, object]:
        return {
            "sequence_name": self.sequence_name,
            "epoch": self.epoch,
            "next_value": self.next_value,
            "block_counter": self.block_counter,
            "reclaim_intervals": [
                {
                    "start": item.start,
                    "end": item.end,
                    "length": item.length,
                    "source_epoch": item.source_epoch,
                    "source_block_id": item.source_block_id,
                }
                for item in self.reclaim_intervals
            ],
            "active_block_records": len(self.block_records),
            "authority_memory_peak_bytes": self.memory.peak_bytes,
            "authority_memory_used_bytes": self.memory.used_bytes,
            "authority_memory_limit_bytes": self.memory.limit_bytes,
        }


class SequenceAuthority:
    """当前代次的序列主节点；旧实例在故障切换后被置为 inactive。"""

    def __init__(
        self,
        store: SequenceStore,
        node_id: str,
        limits: Optional[FailoverLimits] = None,
        clock=None,
        active: bool = True,
    ):
        self.store = store
        self.node_id = node_id
        self.limits = limits or store.limits
        self.clock = clock or time.monotonic
        self.active = active
        self.grant_count = 0
        self.reclaim_grant_count = 0
        self.clamped_request_count = 0
        self.renew_count = 0
        self.reject_stale_count = 0

    @property
    def epoch(self) -> int:
        return self.store.epoch

    def _require_active(self) -> None:
        if not self.active:
            self.reject_stale_count += 1
            raise FencedEpochError(
                "authority %s is no longer leader; current epoch=%s"
                % (self.node_id, self.store.epoch),
                current_epoch=self.store.epoch,
            )

    def _clamp_size(self, requested_size: Optional[int]) -> int:
        size = requested_size or self.limits.default_block_size
        if size < self.limits.min_block_size:
            size = self.limits.min_block_size
        if size > self.limits.max_block_size:
            self.clamped_request_count += 1
            size = self.limits.max_block_size
        return size

    def grant_block(
        self,
        owner_role: str,
        owner_id: str,
        requested_size: Optional[int] = None,
        now: Optional[float] = None,
        ttl_seconds: Optional[float] = None,
        prefer_handoff: bool = True,
    ) -> BlockTicket:
        self._require_active()
        now = self.clock() if now is None else now
        ttl = (
            self.limits.lease_ttl_seconds
            if ttl_seconds is None
            else ttl_seconds
        )
        size = self._clamp_size(requested_size)
        handoff_range = (
            self.store.take_handoff_range(owner_id) if prefer_handoff else None
        )
        if handoff_range is not None:
            grant_range = handoff_range
            from_reclaim = True
        else:
            grant_range, from_reclaim = self.store.take_grant_range(size)
        block_id = self.store.block_counter
        self.store.block_counter += 1
        ticket = BlockTicket(
            sequence_name=self.store.sequence_name,
            epoch=self.store.epoch,
            block_id=block_id,
            owner_role=owner_role,
            owner_id=owner_id,
            start=grant_range.start,
            end=grant_range.end,
            granted_at=now,
            ttl_seconds=ttl,
            from_reclaim=from_reclaim,
        )
        record = AuthorityBlockRecord(
            ticket=ticket,
            lease_expires_at=now + ttl,
        )
        self.store.register_block(record)
        self.grant_count += 1
        if from_reclaim:
            self.reclaim_grant_count += 1
        return ticket

    def renew_lease(
        self, block_id: int, now: Optional[float] = None, ttl: Optional[float] = None
    ) -> float:
        self._require_active()
        now = self.clock() if now is None else now
        ttl = self.limits.lease_ttl_seconds if ttl is None else ttl
        record = self.store.block_records.get(block_id)
        if record is None:
            raise BlockCapacityError("unknown or evicted block %s" % block_id)
        if record.ticket.epoch != self.store.epoch:
            self.reject_stale_count += 1
            raise FencedEpochError(
                "block %s epoch %s is stale; current epoch=%s"
                % (block_id, record.ticket.epoch, self.store.epoch),
                current_epoch=self.store.epoch,
            )
        record.lease_expires_at = now + ttl
        self.renew_count += 1
        return record.lease_expires_at

    def report_usage(
        self, block_id: int, cursor: int
    ) -> Optional[ReclaimReport]:
        # 新主共享持久化 store，因此可以对账旧代次块；旧主自身不会被调用为新主。
        return self.store.report_usage(block_id, cursor)
