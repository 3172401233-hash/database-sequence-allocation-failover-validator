"""可复现的旧协议故障轨迹。

该模块不实现安全协议，只构造题目描述的三类失效：
1. 新旧主节点对同一未协调范围重复发号；
2. 旧主恢复后继续使用旧 epoch 块；
3. 代理把过期块重新发给新连接。
"""

from typing import List

from .protocol import AllocationRecord


LEGACY_CUTOVER_AT = 1.0
LEGACY_NEW_EPOCH = 1


def _record(
    value: int,
    epoch: int,
    block_id: int,
    role: str,
    owner: str,
    at: float,
    connection: str,
) -> AllocationRecord:
    return AllocationRecord(
        sequence_name="SEQ",
        value=value,
        epoch=epoch,
        block_id=block_id,
        owner_role=role,
        owner_id=owner,
        allocated_at=at,
        connection_id=connection,
        safe_reclaimed=False,
    )


def build_legacy_failure_trace() -> List[AllocationRecord]:
    trace: List[AllocationRecord] = []

    # 切换前：代理缓存持有旧块 [200,299]，并已发给旧连接。
    for offset, value in enumerate(range(200, 206)):
        trace.append(
            _record(
                value, 0, 10, "proxy", "proxy-cache",
                at=0.10 + offset * 0.01, connection="conn-old-1",
            )
        )

    # 切换前：旧主本地块 [1000,1099] 已开始发放。
    for offset, value in enumerate(range(1000, 1004)):
        trace.append(
            _record(
                value, 0, 20, "node", "old-primary",
                at=0.20 + offset * 0.01, connection="db-session-old",
            )
        )

    # t=1.0 主节点切换。旧系统没有持久化单调高水位/代次栅栏：
    # 新主从相同起点授予了重叠块 [1000,1099]。
    for offset, value in enumerate(range(1000, 1005)):
        trace.append(
            _record(
                value, 1, 30, "node", "new-primary",
                at=1.10 + offset * 0.01, connection="db-session-new",
            )
        )

    # 代理缓存未按代次失效，把同一个旧块重新发给新连接。
    for offset, value in enumerate(range(200, 204)):
        trace.append(
            _record(
                value, 0, 10, "proxy", "proxy-cache",
                at=1.25 + offset * 0.01, connection="conn-new-2",
            )
        )

    # 旧主在 t=2.0 恢复，继续分配自己的旧范围，与新主已发 ID 冲突。
    for offset, value in enumerate(range(1002, 1006)):
        trace.append(
            _record(
                value, 0, 20, "node", "old-primary",
                at=2.00 + offset * 0.01, connection="db-session-old-recovered",
            )
        )

    # 新主继续向更高编号推进，形成旧范围长期回退。
    for offset, value in enumerate(range(1005, 1010)):
        trace.append(
            _record(
                value, 1, 30, "node", "new-primary",
                at=2.20 + offset * 0.01, connection="db-session-new-2",
            )
        )

    return trace
