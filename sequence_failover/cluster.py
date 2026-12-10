"""集群级编排：权威主、节点/代理/客户端缓存、轨迹和故障切换脚本。"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional
import time

from .authority import SequenceAuthority, SequenceStore
from .limits import FailoverLimits
from .owners import CacheOwner
from .protocol import (
    AllocationRecord,
    DuplicateIdError,
    FailoverTiming,
    GenerationFence,
    UniqueLedger,
)


@dataclass
class FailoverHandle:
    """一次脚本化故障切换的分阶段句柄。"""

    cluster: "SequenceCluster"
    timing: FailoverTiming
    new_leader_id: str
    fence: Optional[GenerationFence] = None
    committed_at: Optional[float] = None
    delivered: bool = False

    def commit_election(self, now: float) -> GenerationFence:
        store = self.cluster.store
        new_epoch = store.epoch + 1
        store.bump_epoch(new_epoch)

        old_authority = self.cluster.authority
        old_authority.active = False
        self.cluster.old_authorities.append(old_authority)

        new_authority = SequenceAuthority(
            store=store,
            node_id=self.new_leader_id,
            limits=self.cluster.limits,
            clock=self.cluster.clock,
            active=True,
        )
        self.cluster.authority = new_authority
        for owner in self.cluster.owners.values():
            owner.authority = new_authority

        self.committed_at = now
        self.timing.election_completed_at = now
        self.timing.epoch_committed_at = now
        self.fence = GenerationFence(
            sequence_name=store.sequence_name,
            epoch=new_epoch,
            leader_id=self.new_leader_id,
            issued_at=now,
            reason="primary-failover",
        )
        self.cluster.fences.append(self.fence)
        self.cluster.failover_count += 1
        return self.fence

    def deliver_fences(self, now: float) -> List[List[object]]:
        if self.fence is None:
            raise RuntimeError("election has not been committed")
        results = []
        for owner in self.cluster.owners.values():
            results.append(owner.receive_fence(self.fence, now=now))
        self.delivered = True
        self.timing.fence_delivered_at = now
        self.timing.reconciled_at = (
            now + self.cluster.limits.usage_report_delay_seconds
        )
        return results

    def mark_recovered(self, now: float) -> None:
        self.timing.first_new_epoch_allocation_at = now


class SequenceCluster:
    """可重复运行的本地序列分配集群模型。"""

    def __init__(
        self,
        limits: Optional[FailoverLimits] = None,
        clock=None,
        sequence_name: str = "SEQ",
    ):
        self.limits = limits or FailoverLimits()
        self.clock = clock or time.monotonic
        self.store = SequenceStore(sequence_name, self.limits)
        self.authority = SequenceAuthority(
            store=self.store,
            node_id="primary-1",
            limits=self.limits,
            clock=self.clock,
            active=True,
        )
        self.old_authorities: List[SequenceAuthority] = []
        self.owners: Dict[str, CacheOwner] = {}
        self.ledger = UniqueLedger()
        self.trace: List[AllocationRecord] = []
        self.fences: List[GenerationFence] = []
        self.failover_count = 0

    def add_owner(
        self,
        role: str,
        owner_id: str,
        clock=None,
    ) -> CacheOwner:
        owner = CacheOwner(
            role=role,
            owner_id=owner_id,
            authority=self.authority,
            limits=self.limits,
            clock=clock or self.clock,
        )
        if owner_id in self.owners:
            raise ValueError("duplicate owner id: %s" % owner_id)
        self.owners[owner_id] = owner
        return owner

    def allocate(
        self,
        owner_id: str,
        connection_id: Optional[str] = None,
        requested_size: Optional[int] = None,
        now: Optional[float] = None,
    ) -> AllocationRecord:
        owner = self.owners[owner_id]
        allocation = owner.allocate(
            connection_id=connection_id,
            requested_size=requested_size,
            now=now,
        )
        self.trace.append(allocation)
        existing = self.ledger.record(allocation)
        if existing is not None:
            raise DuplicateIdError(
                "cluster invariant violation: %s duplicated by %s and %s"
                % (allocation.value, existing.owner_id, allocation.owner_id)
            )
        return allocation

    def begin_failover(self, new_leader_id: str = "primary-2", now: Optional[float] = None) -> FailoverHandle:
        started_at = self.clock() if now is None else now
        timing = FailoverTiming(
            started_at=started_at,
            deadline_seconds=self.limits.failover_deadline_seconds,
        )
        return FailoverHandle(
            cluster=self,
            timing=timing,
            new_leader_id=new_leader_id,
        )

    def run_immediate_failover(self, now: Optional[float] = None) -> FailoverHandle:
        """测试辅助：在同一逻辑时间提交选举并投递全部栅栏。"""
        moment = self.clock() if now is None else now
        handle = self.begin_failover(new_leader_id="primary-%d" % (self.failover_count + 2), now=moment)
        handle.commit_election(moment)
        handle.deliver_fences(moment)
        return handle

    def memory_snapshot(self) -> Dict[str, object]:
        owner_snapshots = {
            owner_id: owner.snapshot() for owner_id, owner in self.owners.items()
        }
        cache_peak = sum(
            int(item["cache"]["peak_bytes"]) for item in owner_snapshots.values()
        )
        waiter_peak = sum(
            int(item["waiters"]["peak_bytes"]) for item in owner_snapshots.values()
        )
        cache_used = sum(
            int(item["cache"]["used_bytes"]) for item in owner_snapshots.values()
        )
        waiter_used = sum(
            int(item["waiters"]["used_bytes"]) for item in owner_snapshots.values()
        )
        return {
            "authority": self.store.state_snapshot(),
            "owners": owner_snapshots,
            "cache_peak_bytes": cache_peak,
            "waiter_peak_bytes": waiter_peak,
            "cache_used_bytes": cache_used,
            "waiter_used_bytes": waiter_used,
            "total_peak_bytes": int(self.store.memory.peak_bytes) + cache_peak + waiter_peak,
            "total_used_bytes": int(self.store.memory.used_bytes) + cache_used + waiter_used,
        }
