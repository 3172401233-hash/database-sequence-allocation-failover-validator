"""对任意分配轨迹执行最终不变量检查。"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .protocol import AllocationRecord


@dataclass
class TraceAnalysis:
    passed: bool
    total_records: int
    unique_values: int
    duplicate_values: Dict[int, List[AllocationRecord]] = field(default_factory=dict)
    stale_epoch_records: List[AllocationRecord] = field(default_factory=list)
    owner_regressions: List[Dict[str, object]] = field(default_factory=list)
    reclaimed_hole_reuses: List[AllocationRecord] = field(default_factory=list)
    order_inversions: List[Dict[str, object]] = field(default_factory=list)
    violations: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, object]:
        return {
            "passed": self.passed,
            "total_records": self.total_records,
            "unique_values": self.unique_values,
            "duplicate_count": sum(len(records) - 1 for records in self.duplicate_values.values()),
            "duplicate_values": {
                str(value): [_record_dict(item) for item in records]
                for value, records in self.duplicate_values.items()
            },
            "stale_epoch_count": len(self.stale_epoch_records),
            "stale_epoch_records": [_record_dict(item) for item in self.stale_epoch_records],
            "owner_regression_count": len(self.owner_regressions),
            "owner_regressions": self.owner_regressions,
            "reclaimed_hole_reuse_count": len(self.reclaimed_hole_reuses),
            "order_inversion_count": len(self.order_inversions),
            "order_inversions": self.order_inversions[:50],
            "violations": self.violations,
        }


def _record_dict(record: AllocationRecord) -> Dict[str, object]:
    return {
        "sequence_name": record.sequence_name,
        "value": record.value,
        "epoch": record.epoch,
        "block_id": record.block_id,
        "owner_role": record.owner_role,
        "owner_id": record.owner_id,
        "allocated_at": record.allocated_at,
        "connection_id": record.connection_id,
        "safe_reclaimed": record.safe_reclaimed,
    }


def analyze_allocation_trace(
    records: List[AllocationRecord],
    *,
    cutover_at: Optional[float] = None,
    new_epoch: Optional[int] = None,
) -> TraceAnalysis:
    """检查重复 ID、切换后旧代次分配、单所有者序号回退。

    跨缓存块的全局数值交错属于块缓存的正常空洞/乱序；只有同一所有者轨迹
    回退或旧代次在切换后继续发号才算协议违规。安全回收的空洞复用单独统计。
    """
    duplicates: Dict[int, List[AllocationRecord]] = {}
    for record in records:
        duplicates.setdefault(record.value, []).append(record)
    duplicate_values = {
        value: group for value, group in duplicates.items() if len(group) > 1
    }

    stale_records: List[AllocationRecord] = []
    if new_epoch is not None:
        for record in records:
            after_cutover = cutover_at is None or record.allocated_at >= cutover_at
            if record.epoch < new_epoch and after_cutover:
                stale_records.append(record)

    owner_last_value: Dict[str, int] = {}
    owner_regressions: List[Dict[str, object]] = []
    reclaimed: List[AllocationRecord] = []
    order_inversions: List[Dict[str, object]] = []
    global_max = 0

    for index, record in enumerate(records):
        owner_key = "%s/%s" % (record.owner_role, record.owner_id)
        last_value = owner_last_value.get(owner_key)
        if last_value is not None and record.value <= last_value:
            owner_regressions.append(
                {
                    "index": index,
                    "owner": owner_key,
                    "previous_value": last_value,
                    "value": record.value,
                    "epoch": record.epoch,
                    "connection_id": record.connection_id,
                }
            )
        owner_last_value[owner_key] = max(last_value or record.value, record.value)

        if record.safe_reclaimed:
            reclaimed.append(record)
        if record.value < global_max:
            order_inversions.append(
                {
                    "index": index,
                    "value": record.value,
                    "global_max_before": global_max,
                    "owner": owner_key,
                    "epoch": record.epoch,
                    "safe_reclaimed": record.safe_reclaimed,
                }
            )
        global_max = max(global_max, record.value)

    violations: List[str] = []
    for value, group in sorted(duplicate_values.items()):
        owners = sorted({item.owner_id for item in group})
        violations.append(
            "duplicate confirmed ID %s issued %d times by owners %s"
            % (value, len(group), owners)
        )
    for record in stale_records:
        violations.append(
            "old epoch %s cache %s/%s continued allocation at t=%.3f "
            "after new epoch %s cutover"
            % (
                record.epoch,
                record.owner_role,
                record.owner_id,
                record.allocated_at,
                new_epoch,
            )
        )
    for regression in owner_regressions:
        violations.append(
            "owner %s sequence regressed from %s to %s"
            % (
                regression["owner"],
                regression["previous_value"],
                regression["value"],
            )
        )

    return TraceAnalysis(
        passed=not violations,
        total_records=len(records),
        unique_values=len(duplicates),
        duplicate_values=duplicate_values,
        stale_epoch_records=stale_records,
        owner_regressions=owner_regressions,
        reclaimed_hole_reuses=reclaimed,
        order_inversions=order_inversions,
        violations=violations,
    )
