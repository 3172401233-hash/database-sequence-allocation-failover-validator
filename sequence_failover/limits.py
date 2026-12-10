"""硬约束与仿真/基准参数。

这里的时间单位是秒。默认值面向本地确定性校验：故障切换各阶段的上界之和
远小于 5 秒；生产部署时应把这些值替换为真实选举、心跳和网络 SLA。
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class FailoverLimits:
    # 序列块大小：批量取号降低远端调用，但单块不能无限大。
    default_block_size: int = 512
    min_block_size: int = 1
    max_block_size: int = 4096

    # 块租约与心跳。租约到期后，未收到新代次栅栏的缓存也不能继续发号。
    lease_ttl_seconds: float = 1.0
    heartbeat_interval_seconds: float = 0.25

    # 故障切换时间预算（确定性模型中的有界延迟）。
    election_delay_seconds: float = 0.80
    epoch_commit_delay_seconds: float = 0.10
    fence_propagation_seconds: float = 0.15
    usage_report_delay_seconds: float = 0.10
    reconciliation_delay_seconds: float = 0.20
    failover_deadline_seconds: float = 5.0

    # 各层缓存和等待状态的条目数硬上限。
    max_node_blocks: int = 8
    max_proxy_blocks: int = 16
    max_client_blocks: int = 2
    max_authority_blocks: int = 1024
    max_waiters: int = 256
    max_pending_reports: int = 256

    # 各类状态的保守字节上限。估算值使用 sys.getsizeof 并递归计入字段/容器。
    authority_memory_limit_bytes: int = 32 * 1024 * 1024
    node_memory_limit_bytes: int = 8 * 1024 * 1024
    proxy_memory_limit_bytes: int = 8 * 1024 * 1024
    client_memory_limit_bytes: int = 2 * 1024 * 1024
    waiter_memory_limit_bytes: int = 4 * 1024 * 1024

    # 性能验收阈值。
    min_throughput_ratio: float = 0.85
    max_p99_ratio: float = 1.10
    benchmark_allocations: int = 50_000
    benchmark_rounds: int = 3
    benchmark_warmup: int = 5_000

    def memory_limit_for_role(self, role: str) -> int:
        role = role.lower()
        if role == "authority":
            return self.authority_memory_limit_bytes
        if role == "node":
            return self.node_memory_limit_bytes
        if role == "proxy":
            return self.proxy_memory_limit_bytes
        if role == "client":
            return self.client_memory_limit_bytes
        if role == "waiter":
            return self.waiter_memory_limit_bytes
        raise ValueError("unknown memory role: %r" % role)
