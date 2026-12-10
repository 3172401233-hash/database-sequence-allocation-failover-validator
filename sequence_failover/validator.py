"""可运行的故障切换校验套件。

每个场景返回 JSON 可序列化的指标；任何不变量失败都会由 ``run_check``
捕获并使总报告 ``success=False``。
"""

import random
import time
import traceback
from typing import Any, Dict, List, Optional

from .benchmark import run_performance_benchmark
from .cluster import SequenceCluster
from .legacy import (
    LEGACY_CUTOVER_AT,
    LEGACY_NEW_EPOCH,
    build_legacy_failure_trace,
)
from .limits import FailoverLimits
from .memory import MemoryBudget, ResourceLimitExceeded
from .protocol import (
    BlockCapacityError,
    FencedEpochError,
    FakeClock,
    StaleBlockError,
    Waiter,
)
from .trace import analyze_allocation_trace


def run_check(name: str, function) -> Dict[str, Any]:
    try:
        details = function() or {}
        return {"name": name, "passed": True, "details": _json_safe(details)}
    except Exception as exc:  # noqa: BLE001 - validator must report all failures
        return {
            "name": name,
            "passed": False,
            "error": "%s: %s" % (type(exc).__name__, exc),
            "traceback": traceback.format_exc(),
            "details": {},
        }


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    if hasattr(value, "to_dict"):
        return _json_safe(value.to_dict())
    if hasattr(value, "__dataclass_fields__"):
        return _json_safe(asdict(value))
    return repr(value)


def _owner_specs() -> List[tuple]:
    return [
        ("node", "node-a"),
        ("node", "node-b"),
        ("proxy", "proxy-a"),
        ("proxy", "proxy-b"),
        ("proxy", "proxy-c"),
        ("client", "client-a"),
        ("client", "client-b"),
        ("client", "client-c"),
    ]


def _timing_dict(timing) -> Dict[str, Any]:
    return {
        "started_at": timing.started_at,
        "election_completed_at": timing.election_completed_at,
        "epoch_committed_at": timing.epoch_committed_at,
        "fence_delivered_at": timing.fence_delivered_at,
        "reconciled_at": timing.reconciled_at,
        "first_new_epoch_allocation_at": timing.first_new_epoch_allocation_at,
        "deadline_seconds": timing.deadline_seconds,
        "recovery_seconds": timing.recovery_seconds,
        "cutover_seconds": timing.cutover_seconds,
        "passes_deadline": timing.passes_deadline(),
    }


def _assert_memory_within_limits(cluster: SequenceCluster) -> Dict[str, Any]:
    snapshot = cluster.memory_snapshot()
    authority = snapshot["authority"]
    assert int(authority["authority_memory_peak_bytes"]) <= int(
        authority["authority_memory_limit_bytes"]
    ), "authority memory cap exceeded"
    for owner_id, owner_snapshot in snapshot["owners"].items():
        assert int(owner_snapshot["memory_peak_bytes"]) <= int(
            owner_snapshot["memory_limit_bytes"]
        ), "owner %s cache memory cap exceeded" % owner_id
        waiters = owner_snapshot["waiters"]
        assert int(waiters["peak_bytes"]) <= int(waiters["limit_bytes"]), (
            "owner %s waiter memory cap exceeded" % owner_id
        )
        assert int(owner_snapshot["cache"]["blocks"]) <= int(
            owner_snapshot["cache"]["max_blocks"]
        ), "owner %s block count cap exceeded" % owner_id
        assert int(waiters["length"]) <= int(waiters["max_items"]), (
            "owner %s waiter count cap exceeded" % owner_id
        )
    return snapshot


def validate_legacy_detection() -> Dict[str, Any]:
    trace = build_legacy_failure_trace()
    analysis = analyze_allocation_trace(
        trace,
        cutover_at=LEGACY_CUTOVER_AT,
        new_epoch=LEGACY_NEW_EPOCH,
    )
    duplicate_values = sorted(analysis.duplicate_values.keys())
    assert not analysis.passed, "legacy trace should contain protocol violations"
    assert duplicate_values == [200, 201, 202, 203, 1000, 1001, 1002, 1003, 1004, 1005], (
        "unexpected duplicate set: %s" % duplicate_values
    )
    assert len(analysis.stale_epoch_records) == 8
    assert any("proxy-cache" in violation for violation in analysis.violations)
    return {
        "detector_passed": True,
        "trace_records": analysis.total_records,
        "detected_duplicate_values": duplicate_values,
        "detected_stale_epoch_records": len(analysis.stale_epoch_records),
        "violations": analysis.violations,
    }


def validate_clean_workload() -> Dict[str, Any]:
    limits = FailoverLimits(default_block_size=128, max_block_size=1024)
    clock = FakeClock(100.0)
    cluster = SequenceCluster(limits=limits, clock=clock)
    specs = _owner_specs()
    owner_ids = [owner_id for _, owner_id in specs]
    for role, owner_id in specs:
        cluster.add_owner(role, owner_id)

    rng = random.Random(76735)
    total = 12_000
    for index in range(total):
        owner_id = rng.choice(owner_ids)
        clock.advance(rng.uniform(0.001, 0.020))
        cluster.allocate(
            owner_id,
            connection_id="conn-%04d" % (index % 64),
            now=clock.now,
        )

    analysis = analyze_allocation_trace(cluster.trace)
    assert analysis.passed, "clean workload violations: %s" % analysis.violations[:10]
    assert len(cluster.ledger) == total
    snapshot = _assert_memory_within_limits(cluster)
    return {
        "allocations": total,
        "unique_confirmed_ids": len(cluster.ledger),
        "high_water_value": cluster.store.next_value - 1,
        "granted_blocks": cluster.store.block_counter,
        "owner_regressions": len(analysis.owner_regressions),
        "order_inversions_across_caches": len(analysis.order_inversions),
        "memory": {
            "total_peak_bytes": snapshot["total_peak_bytes"],
            "authority_peak_bytes": snapshot["authority"]["authority_memory_peak_bytes"],
            "cache_peak_bytes": snapshot["cache_peak_bytes"],
            "waiter_peak_bytes": snapshot["waiter_peak_bytes"],
        },
    }


def validate_failover_properties() -> Dict[str, Any]:
    limits = FailoverLimits(
        default_block_size=64,
        max_block_size=256,
        lease_ttl_seconds=5.0,
    )
    clock = FakeClock(0.0)
    cluster = SequenceCluster(limits=limits, clock=clock)
    specs = _owner_specs()
    owner_ids = [owner_id for _, owner_id in specs]
    for role, owner_id in specs:
        cluster.add_owner(role, owner_id)

    rng = random.Random(99173)

    def allocate_random(count: int, tag: str) -> int:
        for index in range(count):
            owner_id = rng.choice(owner_ids)
            clock.advance(rng.uniform(0.002, 0.015))
            cluster.allocate(
                owner_id,
                connection_id="%s-%04d" % (tag, index),
                now=clock.now,
            )
        return count

    for owner_id in owner_ids:
        cluster.allocate(owner_id, connection_id="bootstrap", now=clock.now)
    initial_count = len(cluster.trace)
    allocate_random(160, "pre-failover")

    timings = []
    cutover_points = []
    stale_after_cutover = 0
    old_authority_rejections = 0

    for round_index in range(3):
        started_at = clock.now
        handle = cluster.begin_failover(
            new_leader_id="primary-%d" % (round_index + 2),
            now=started_at,
        )
        clock.advance(
            limits.election_delay_seconds + limits.epoch_commit_delay_seconds
        )
        commit_at = clock.now
        fence = handle.commit_election(commit_at)

        captured_blocks = []
        for owner_id in owner_ids:
            for block in cluster.owners[owner_id].cache.all_blocks():
                captured_blocks.append((owner_id, block))

        clock.advance(limits.fence_propagation_seconds * 0.5)
        allocate_random(24, "propagation-%d" % round_index)

        clock.advance(limits.fence_propagation_seconds * 0.5)
        deliver_at = clock.now
        handle.deliver_fences(deliver_at)
        cutover_points.append((deliver_at, fence.epoch))

        bad_records = [
            record
            for record in cluster.trace
            if record.allocated_at >= deliver_at and record.epoch < fence.epoch
        ]
        stale_after_cutover += len(bad_records)
        assert not bad_records, "stale epoch allocation after fence delivery"

        for owner_id, block in captured_blocks:
            try:
                block.allocate(deliver_at + 0.01, block.epoch)
            except StaleBlockError:
                pass
            else:
                raise AssertionError(
                    "old block %s/%s still allocates after fence"
                    % (owner_id, block.block_id)
                )

        old_authority = cluster.old_authorities[-1]
        try:
            old_authority.grant_block(
                "node", "recovered-old-primary", now=deliver_at
            )
        except FencedEpochError as exc:
            old_authority_rejections += 1
            assert exc.current_epoch == fence.epoch
        else:
            raise AssertionError("recovered old authority granted a block")

        clock.advance(0.05)
        first_recovery_at = None
        for index in range(240):
            owner_id = rng.choice(owner_ids)
            clock.advance(rng.uniform(0.001, 0.010))
            cluster.allocate(
                owner_id,
                connection_id="post-%d-%04d" % (round_index, index),
                now=clock.now,
            )
            if index == 0:
                first_recovery_at = clock.now
                handle.mark_recovered(first_recovery_at)

        assert handle.timing.passes_deadline(), "failover exceeded 5 seconds"
        timings.append(_timing_dict(handle.timing))

    analysis = analyze_allocation_trace(cluster.trace)
    assert analysis.passed, "failover trace violations: %s" % analysis.violations[:20]
    assert len(cluster.ledger) == len(cluster.trace)
    reclaimed_records = [record for record in cluster.trace if record.safe_reclaimed]
    assert reclaimed_records, "expected old unused suffix handoff/reuse"
    snapshot = _assert_memory_within_limits(cluster)

    return {
        "rounds": 3,
        "allocations": len(cluster.trace),
        "unique_confirmed_ids": len(cluster.ledger),
        "initial_allocations": initial_count,
        "cutover_points": [
            {"at": at, "epoch": epoch} for at, epoch in cutover_points
        ],
        "stale_after_cutover": stale_after_cutover,
        "old_authority_rejections": old_authority_rejections,
        "reclaimed_handoff_allocations": len(reclaimed_records),
        "owner_regressions": len(analysis.owner_regressions),
        "failover_timings": timings,
        "max_recovery_seconds": max(
            item["recovery_seconds"] for item in timings if item["recovery_seconds"] is not None
        ),
        "memory": {
            "total_peak_bytes": snapshot["total_peak_bytes"],
            "authority_peak_bytes": snapshot["authority"]["authority_memory_peak_bytes"],
            "cache_peak_bytes": snapshot["cache_peak_bytes"],
            "waiter_peak_bytes": snapshot["waiter_peak_bytes"],
        },
    }


def validate_proxy_cache_handoff() -> Dict[str, Any]:
    limits = FailoverLimits(
        default_block_size=16,
        max_block_size=64,
        lease_ttl_seconds=2.0,
    )
    clock = FakeClock(0.0)
    cluster = SequenceCluster(limits=limits, clock=clock)
    proxy = cluster.add_owner("proxy", "proxy-edge", clock=clock)

    for _ in range(5):
        cluster.allocate(
            "proxy-edge", connection_id="old-connection", now=clock.now
        )
    old_block = proxy.cache.all_blocks()[0]

    handle = cluster.run_immediate_failover(now=1.0)
    assert handle.timing.fence_delivered_at == 1.0

    first_new = cluster.allocate(
        "proxy-edge", connection_id="new-connection", now=1.1
    )
    assert first_new.value == 6, first_new
    assert first_new.epoch == 1
    assert first_new.safe_reclaimed is True

    for expected_value in range(7, 17):
        record = cluster.allocate(
            "proxy-edge", connection_id="new-connection", now=1.1
        )
        assert record.value == expected_value
        assert record.epoch == 1

    try:
        old_block.allocate(1.2, 0)
    except StaleBlockError:
        pass
    else:
        raise AssertionError("stale proxy block was reissued")

    analysis = analyze_allocation_trace(
        cluster.trace, cutover_at=1.0, new_epoch=1
    )
    assert analysis.passed, analysis.violations
    return {
        "old_prefix_values": [1, 2, 3, 4, 5],
        "new_generation_handoff_values": list(range(6, 17)),
        "first_new_connection_id": first_new.connection_id,
        "duplicate_count": sum(len(group) - 1 for group in analysis.duplicate_values.values()),
        "stale_epoch_records_after_cutover": len(analysis.stale_epoch_records),
        "high_water_after_handoff": cluster.store.next_value - 1,
        "reclaim_intervals_remaining": len(cluster.store.reclaim_intervals),
    }


def validate_block_size_cap_and_space() -> Dict[str, Any]:
    limits = FailoverLimits(default_block_size=64, max_block_size=4096)
    cluster = SequenceCluster(limits=limits)
    cluster.add_owner("client", "space-client")

    record = cluster.allocate(
        "space-client", requested_size=10**12, now=0.0
    )
    active_block = cluster.owners["space-client"]._active_block
    assert record.value == 1
    assert active_block is not None
    assert active_block.ticket.start == 1
    assert active_block.ticket.end == 4096
    assert cluster.authority.clamped_request_count == 1
    assert cluster.store.next_value == 4097

    for _ in range(5):
        cluster.authority.grant_block(
            "client", "space-client", requested_size=10**18, now=0.0
        )
    assert cluster.authority.clamped_request_count == 6
    assert cluster.store.next_value == 4097 + 5 * 4096
    return {
        "requested_huge_size": 10**12,
        "granted_block_size": 4096,
        "max_block_size": limits.max_block_size,
        "clamped_requests": cluster.authority.clamped_request_count,
        "high_water_value": cluster.store.next_value - 1,
    }


def validate_memory_bounds() -> Dict[str, Any]:
    limits = FailoverLimits(
        max_waiters=3,
        max_client_blocks=1,
        max_node_blocks=2,
        max_proxy_blocks=2,
    )
    cluster = SequenceCluster(limits=limits)
    owner = cluster.add_owner("client", "bounded-client")

    waiters = [
        owner.new_waiter(connection_id="conn-%d" % index, now=0.0)
        for index in range(3)
    ]
    try:
        owner.new_waiter(connection_id="overflow", now=0.0)
    except ResourceLimitExceeded:
        pass
    else:
        raise AssertionError("waiter queue did not enforce its cap")
    assert len(owner.waiters) == 3
    assert owner.waiters.total_rejected == 1
    owner.complete_waiter(waiters[0].waiter_id)
    assert len(owner.waiters) == 2

    cluster.allocate("bounded-client", now=0.0)
    assert len(owner.cache) == 1
    try:
        owner._new_block(now=0.0, requested_size=16)
    except BlockCapacityError:
        pass
    else:
        raise AssertionError("block cache did not enforce max_blocks")
    assert len(owner.cache) == 1

    tiny_budget = MemoryBudget("tiny-test", 128)
    try:
        tiny_budget.charge(
            Waiter(
                waiter_id="tiny",
                owner_role="client",
                owner_id="tiny",
                created_at=0.0,
                deadline=1.0,
            ),
            "tiny",
        )
    except ResourceLimitExceeded:
        pass
    else:
        raise AssertionError("byte memory budget did not enforce limit")

    snapshot = _assert_memory_within_limits(cluster)
    return {
        "waiter_cap": limits.max_waiters,
        "waiters_rejected": owner.waiters.total_rejected,
        "client_block_cap": limits.max_client_blocks,
        "cache_blocks_after_overflow_attempt": len(owner.cache),
        "memory_snapshot": snapshot["owners"]["bounded-client"],
        "total_peak_bytes": snapshot["total_peak_bytes"],
    }


def validate_failover_timing() -> Dict[str, Any]:
    limits = FailoverLimits(
        lease_ttl_seconds=2.0,
        heartbeat_interval_seconds=10.0,
    )
    clock = FakeClock(10.0)
    cluster = SequenceCluster(limits=limits, clock=clock)
    specs = [
        ("node", "timing-node"),
        ("proxy", "timing-proxy"),
        ("client", "timing-client"),
    ]
    owner_ids = [owner_id for _, owner_id in specs]
    for role, owner_id in specs:
        cluster.add_owner(role, owner_id)
    for owner_id in owner_ids:
        cluster.allocate(owner_id, now=10.0)

    started_at = 10.2
    clock.advance(0.2)
    handle = cluster.begin_failover("primary-timing-2", now=started_at)
    clock.advance(
        limits.election_delay_seconds + limits.epoch_commit_delay_seconds
    )
    commit_at = clock.now
    fence = handle.commit_election(commit_at)

    clock.advance(limits.fence_propagation_seconds * 0.5)
    mid_records = [
        cluster.allocate(owner_id, now=clock.now) for owner_id in owner_ids
    ]
    assert all(record.epoch == 0 for record in mid_records)

    clock.advance(limits.fence_propagation_seconds * 0.5)
    delivered_at = clock.now
    handle.deliver_fences(delivered_at)

    clock.advance(0.05)
    recovered_at = clock.now
    new_records = [
        cluster.allocate(owner_id, now=recovered_at) for owner_id in owner_ids
    ]
    handle.mark_recovered(recovered_at)
    assert all(record.epoch == fence.epoch for record in new_records)
    assert handle.timing.passes_deadline()

    stale_after_delivery = [
        record
        for record in cluster.trace
        if record.allocated_at >= delivered_at and record.epoch < fence.epoch
    ]
    assert not stale_after_delivery

    old_authority = cluster.old_authorities[-1]
    try:
        old_authority.grant_block("node", "old-timing-primary", now=recovered_at)
    except FencedEpochError:
        pass
    else:
        raise AssertionError("old authority remained active")

    worst_case_seconds = (
        limits.election_delay_seconds
        + limits.epoch_commit_delay_seconds
        + limits.fence_propagation_seconds
        + limits.usage_report_delay_seconds
        + limits.reconciliation_delay_seconds
    )
    assert worst_case_seconds <= limits.failover_deadline_seconds
    stale_quiesce_seconds = max(
        handle.timing.cutover_seconds,
        limits.lease_ttl_seconds,
    )
    assert stale_quiesce_seconds <= limits.failover_deadline_seconds
    return {
        "deadline_seconds": limits.failover_deadline_seconds,
        "recovery_seconds": handle.timing.recovery_seconds,
        "cutover_delivery_seconds": handle.timing.cutover_seconds,
        "worst_case_phase_seconds": worst_case_seconds,
        "stale_quiesce_seconds": stale_quiesce_seconds,
        "pre_delivery_old_epoch_allocations": len(mid_records),
        "post_delivery_new_epoch_allocations": len(new_records),
        "stale_after_delivery": len(stale_after_delivery),
        "timing": _timing_dict(handle.timing),
    }


def run_validation(
    include_benchmark: bool = True,
    benchmark_limits: Optional[FailoverLimits] = None,
) -> Dict[str, Any]:
    started = time.time()
    checks = [
        run_check("legacy-failure-is-detected", validate_legacy_detection),
        run_check("clean-workload-uniqueness", validate_clean_workload),
        run_check("failover-generation-properties", validate_failover_properties),
        run_check("proxy-stale-cache-handoff", validate_proxy_cache_handoff),
        run_check("block-size-cap-and-space", validate_block_size_cap_and_space),
        run_check("bounded-memory-and-wait-queues", validate_memory_bounds),
        run_check("failover-deadline", validate_failover_timing),
    ]

    performance = None
    if include_benchmark:
        performance = run_performance_benchmark(benchmark_limits)
        checks.append(
            {
                "name": "performance-slo",
                "passed": bool(performance["passed"]),
                "details": {
                    "throughput_ratio": performance["throughput_ratio"],
                    "required_throughput_ratio": performance[
                        "throughput_required_ratio"
                    ],
                    "throughput_passed": performance["throughput_passed"],
                    "p99_latency_ratio": performance["p99_latency_ratio"],
                    "required_max_p99_ratio": performance[
                        "p99_required_max_ratio"
                    ],
                    "p99_passed": performance["p99_passed"],
                    "candidate_median_throughput": performance["candidate"][
                        "median_throughput_per_second"
                    ],
                    "baseline_median_throughput": performance["baseline"][
                        "median_throughput_per_second"
                    ],
                    "candidate_pooled_p99_ns": performance["candidate"][
                        "pooled_p99_latency_ns"
                    ],
                    "baseline_pooled_p99_ns": performance["baseline"][
                        "pooled_p99_latency_ns"
                    ],
                },
            }
        )

    return {
        "schema": "database-sequence-allocation-failover-validator/v1",
        "success": all(check["passed"] for check in checks),
        "duration_seconds": time.time() - started,
        "checks": checks,
        "performance": performance,
    }
