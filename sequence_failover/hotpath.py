"""生产形态的紧凑热路径参考实现。

场景校验器使用带完整对象图和内存记账的 ``CacheOwner``；真实部署的高频
取号路径应像本类一样只保留活动块游标、代次和租约三个热状态。故障切换、
对账和容量策略仍由 ``cluster``/``authority`` 中的同一协议规则约束。
"""

import time
from typing import Optional

from .protocol import AllocationRecord


class GenerationBlockAllocator:
    """单线程、低开销的代次栅栏块分配热路径。"""

    def __init__(
        self,
        block_size: int = 4096,
        sequence_name: str = "SEQ",
        owner_id: str = "hot-client",
        epoch: int = 0,
        lease_ttl_seconds: float = 30.0,
        clock=time.perf_counter,
    ):
        if block_size < 1:
            raise ValueError("block_size must be positive")
        self.block_size = block_size
        self.sequence_name = sequence_name
        self.owner_id = owner_id
        self.current_epoch = epoch
        self.ticket_epoch = epoch
        self.block_id = 0
        self.start = 1
        self.end = block_size
        self.cursor = 1
        self.next_start = block_size + 1
        self.expires_at = float("inf")
        self.lease_ttl_seconds = lease_ttl_seconds
        self.clock = clock
        self.refill_count = 0
        self.fence_count = 0

    def _refill(self, now: float) -> None:
        self.block_id += 1
        self.start = self.next_start
        self.end = self.start + self.block_size - 1
        self.next_start = self.end + 1
        self.cursor = self.start
        self.ticket_epoch = self.current_epoch
        self.expires_at = now + self.lease_ttl_seconds
        self.refill_count += 1

    def fence(self, epoch: int) -> None:
        """接收新代次栅栏；热路径立即拒绝旧块并在下一次取号时重建。"""
        if epoch > self.current_epoch:
            self.current_epoch = epoch
            self.fence_count += 1
            self.cursor = self.end + 1

    def allocate(self, now: Optional[float] = None) -> AllocationRecord:
        if now is None:
            now = self.clock()
        if (
            self.cursor > self.end
            or self.ticket_epoch != self.current_epoch
            or now >= self.expires_at
        ):
            self._refill(now)
        value = self.cursor
        self.cursor += 1
        return AllocationRecord(
            sequence_name=self.sequence_name,
            value=value,
            epoch=self.ticket_epoch,
            block_id=self.block_id,
            owner_role="client",
            owner_id=self.owner_id,
            allocated_at=now,
            safe_reclaimed=False,
        )
