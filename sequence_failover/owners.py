"""节点、代理和客户端共用的有界块缓存所有者。"""

from typing import Dict, List, Optional

from .authority import SequenceAuthority
from .limits import FailoverLimits
from .memory import MemoryBudget, ResourceLimitExceeded
from .protocol import (
    AllocationRecord,
    BlockCapacityError,
    FakeClock,
    GenerationFence,
    LocalBlock,
    Waiter,
    FencedEpochError,
    StaleBlockError,
)
from .memory import BoundedWaitQueue


class BlockCache:
    """按 block_id 保存本地块，条目数和字节数均有硬上限。"""

    def __init__(
        self,
        role: str,
        owner_id: str,
        max_blocks: int,
        memory: MemoryBudget,
    ):
        self.role = role
        self.owner_id = owner_id
        self.max_blocks = max_blocks
        self.memory = memory
        self._blocks: Dict[int, LocalBlock] = {}

    def add(self, block: LocalBlock) -> None:
        block_id = block.block_id
        if block_id in self._blocks:
            return
        if len(self._blocks) >= self.max_blocks:
            self.evict_terminal()
        if len(self._blocks) >= self.max_blocks:
            raise BlockCapacityError(
                "%s %s block cache full: max_blocks=%d"
                % (self.role, self.owner_id, self.max_blocks)
            )
        self.memory.charge(block, "block-%s" % block_id)
        self._blocks[block_id] = block

    def discard(self, block_id: int) -> Optional[LocalBlock]:
        block = self._blocks.pop(block_id, None)
        if block is not None:
            self.memory.release("block-%s" % block_id)
        return block

    def evict_terminal(self) -> int:
        evicted = 0
        for block_id, block in list(self._blocks.items()):
            if block.status in ("EXHAUSTED", "FENCED"):
                self.discard(block_id)
                evicted += 1
        return evicted

    def usable_block(self, now: float, current_epoch: int) -> Optional[LocalBlock]:
        candidates = [
            block
            for block in self._blocks.values()
            if block.is_usable(now, current_epoch)
        ]
        if not candidates:
            return None
        return max(candidates, key=lambda block: block.block_id)

    def all_blocks(self) -> List[LocalBlock]:
        return list(self._blocks.values())

    def fence_epoch(self, epoch: int) -> List[LocalBlock]:
        fenced = []
        for block in self._blocks.values():
            if block.epoch < epoch and block.status == "ACTIVE":
                block.mark_fenced()
                fenced.append(block)
        return fenced

    def __len__(self) -> int:
        return len(self._blocks)

    def snapshot(self) -> Dict[str, object]:
        memory = self.memory.snapshot()
        return {
            "max_blocks": self.max_blocks,
            "blocks": len(self._blocks),
            "active_blocks": sum(1 for b in self._blocks.values() if b.status == "ACTIVE"),
            "fenced_blocks": sum(1 for b in self._blocks.values() if b.status == "FENCED"),
            "exhausted_blocks": sum(1 for b in self._blocks.values() if b.status == "EXHAUSTED"),
            "used_bytes": memory.used_bytes,
            "peak_bytes": memory.peak_bytes,
            "limit_bytes": memory.limit_bytes,
        }


class CacheOwner:
    """代表一个节点、代理或客户端的序列块消费者。"""

    def __init__(
        self,
        role: str,
        owner_id: str,
        authority: SequenceAuthority,
        limits: Optional[FailoverLimits] = None,
        clock=None,
        memory: Optional[MemoryBudget] = None,
        wait_queue: Optional[BoundedWaitQueue] = None,
    ):
        if role not in ("node", "proxy", "client"):
            raise ValueError("role must be node, proxy or client: %r" % role)
        self.role = role
        self.owner_id = owner_id
        self.authority = authority
        self.limits = limits or authority.limits
        self.clock = clock or authority.clock
        memory_limit = self.limits.memory_limit_for_role(role)
        self.memory = memory or MemoryBudget("%s:%s" % (role, owner_id), memory_limit)
        self.waiters = wait_queue or BoundedWaitQueue(
            "%s:%s" % (role, owner_id),
            self.limits.max_waiters,
            self.limits.waiter_memory_limit_bytes,
        )
        self.cache = BlockCache(
            role,
            owner_id,
            max_blocks={
                "node": self.limits.max_node_blocks,
                "proxy": self.limits.max_proxy_blocks,
                "client": self.limits.max_client_blocks,
            }[role],
            memory=self.memory,
        )
        self.current_epoch = authority.epoch
        self._active_block: Optional[LocalBlock] = None
        self.allocation_count = 0
        self.refill_count = 0
        self.fence_count = 0
        self.fenced_block_count = 0
        self.stale_reject_count = 0
        self._waiter_sequence = 0

    def new_waiter(
        self,
        connection_id: Optional[str] = None,
        requested_size: int = 1,
        now: Optional[float] = None,
        deadline_seconds: Optional[float] = None,
    ) -> Waiter:
        now = self.clock() if now is None else now
        self._waiter_sequence += 1
        deadline = now + (
            deadline_seconds
            if deadline_seconds is not None
            else self.limits.failover_deadline_seconds
        )
        waiter = Waiter(
            waiter_id="%s-%s-waiter-%06d"
            % (self.role, self.owner_id, self._waiter_sequence),
            owner_role=self.role,
            owner_id=self.owner_id,
            created_at=now,
            deadline=deadline,
            requested_size=requested_size,
            connection_id=connection_id,
        )
        self.waiters.add(waiter)
        return waiter

    def complete_waiter(self, waiter_id: str) -> Optional[Waiter]:
        return self.waiters.complete(waiter_id)

    def _maybe_renew(self, block: LocalBlock, now: float) -> None:
        due_for_heartbeat = (
            now - block.last_renewed_at >= self.limits.heartbeat_interval_seconds
        )
        near_expiry = block.expires_at - now <= self.limits.lease_ttl_seconds / 2.0
        if not due_for_heartbeat and not near_expiry:
            return
        expires_at = self.authority.renew_lease(
            block.block_id, now=now, ttl=self.limits.lease_ttl_seconds
        )
        block.expires_at = expires_at
        block.last_renewed_at = now
        block.renewals += 1

    def _report_and_discard(self, block: LocalBlock, now: float) -> None:
        self.authority.report_usage(block.block_id, block.cursor)
        self.cache.discard(block.block_id)
        if self._active_block is block:
            self._active_block = None
        self.fenced_block_count += 1

    def _adopt_epoch(self, epoch: int, fence: Optional[GenerationFence] = None) -> None:
        if epoch <= self.current_epoch:
            return
        self.current_epoch = epoch
        self.fence_count += 1
        old_blocks = self.cache.fence_epoch(epoch)
        for block in old_blocks:
            self._report_and_discard(block, self.clock())

    def receive_fence(self, fence: GenerationFence, now: Optional[float] = None) -> List[LocalBlock]:
        now = self.clock() if now is None else now
        if fence.epoch <= self.current_epoch:
            return []
        self.current_epoch = fence.epoch
        self.fence_count += 1
        fenced = self.cache.fence_epoch(fence.epoch)
        for block in fenced:
            self._report_and_discard(block, now)
        if self._active_block is not None and self._active_block.status == "FENCED":
            self._active_block = None
        return fenced

    def _new_block(self, now: float, requested_size: Optional[int]) -> LocalBlock:
        ticket = self.authority.grant_block(
            owner_role=self.role,
            owner_id=self.owner_id,
            requested_size=requested_size,
            now=now,
            ttl_seconds=self.limits.lease_ttl_seconds,
        )
        block = LocalBlock(
            ticket=ticket,
            expires_at=ticket.granted_at + ticket.ttl_seconds,
            cursor=ticket.start,
            last_renewed_at=now,
        )
        self.cache.add(block)
        self.refill_count += 1
        self._active_block = block
        return block

    def _make_record(
        self, block: LocalBlock, value: int, now: float, connection_id: Optional[str]
    ) -> AllocationRecord:
        return AllocationRecord(
            sequence_name=block.ticket.sequence_name,
            value=value,
            epoch=block.epoch,
            block_id=block.block_id,
            owner_role=self.role,
            owner_id=self.owner_id,
            allocated_at=now,
            connection_id=connection_id,
            safe_reclaimed=block.ticket.from_reclaim,
        )

    def _prepare_block(self, now: float, requested_size: Optional[int]) -> LocalBlock:
        block = self.cache.usable_block(now, self.current_epoch)
        if block is not None:
            try:
                self._maybe_renew(block, now)
            except FencedEpochError as exc:
                self.stale_reject_count += 1
                self._adopt_epoch(exc.current_epoch or self.current_epoch)
                block = None
            if block is not None and block.is_usable(now, self.current_epoch):
                return block

        # 没有当前可用块：先尝试续期/隔离所有旧块，再申请新代次块。
        for candidate in self.cache.all_blocks():
            if candidate.epoch != self.current_epoch:
                self._report_and_discard(candidate, now)
                continue
            if candidate.is_usable(now, self.current_epoch):
                return candidate
            try:
                expires_at = self.authority.renew_lease(
                    candidate.block_id,
                    now=now,
                    ttl=self.limits.lease_ttl_seconds,
                )
                candidate.expires_at = expires_at
                candidate.last_renewed_at = now
                candidate.renewals += 1
                if candidate.is_usable(now, self.current_epoch):
                    return candidate
            except FencedEpochError as exc:
                self.stale_reject_count += 1
                self._adopt_epoch(exc.current_epoch or self.current_epoch)
                break

        self.cache.evict_terminal()
        return self._new_block(now, requested_size)

    def allocate(
        self,
        connection_id: Optional[str] = None,
        requested_size: Optional[int] = None,
        now: Optional[float] = None,
    ) -> AllocationRecord:
        now = self.clock() if now is None else now
        block = self._active_block
        if block is not None and block.is_usable(now, self.current_epoch):
            if now - block.last_renewed_at >= self.limits.heartbeat_interval_seconds:
                try:
                    self._maybe_renew(block, now)
                except FencedEpochError as exc:
                    self.stale_reject_count += 1
                    self._adopt_epoch(exc.current_epoch or self.current_epoch)
                    self._active_block = None
                    block = None
            if block is not None and block.is_usable(now, self.current_epoch):
                value = block.allocate(now, self.current_epoch)
                if block.status == "EXHAUSTED":
                    self._active_block = None
                self.allocation_count += 1
                return self._make_record(block, value, now, connection_id)

        block = self._prepare_block(now, requested_size)
        self._active_block = block
        try:
            value = block.allocate(now, self.current_epoch)
        except StaleBlockError:
            # 单次竞争/时钟边界重试：隔离旧块并申请新块。
            self.stale_reject_count += 1
            if block.status == "FENCED" or block.epoch != self.current_epoch:
                self._report_and_discard(block, now)
            block = self._new_block(now, requested_size)
            self._active_block = block
            value = block.allocate(now, self.current_epoch)

        self.allocation_count += 1
        return self._make_record(block, value, now, connection_id)

    def snapshot(self) -> Dict[str, object]:
        memory = self.memory.snapshot()
        return {
            "role": self.role,
            "owner_id": self.owner_id,
            "current_epoch": self.current_epoch,
            "allocation_count": self.allocation_count,
            "refill_count": self.refill_count,
            "fence_count": self.fence_count,
            "fenced_block_count": self.fenced_block_count,
            "stale_reject_count": self.stale_reject_count,
            "cache": self.cache.snapshot(),
            "waiters": self.waiters.snapshot(),
            "memory_used_bytes": memory.used_bytes,
            "memory_peak_bytes": memory.peak_bytes,
            "memory_limit_bytes": memory.limit_bytes,
        }
