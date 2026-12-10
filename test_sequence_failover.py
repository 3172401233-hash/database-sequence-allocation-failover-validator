"""Sequence failover validator 的单元/场景测试。"""

import json
import tempfile
import unittest
from pathlib import Path

from sequence_failover.cli import main as cli_main
from sequence_failover.limits import FailoverLimits
from sequence_failover.memory import ResourceLimitExceeded
from sequence_failover.protocol import (
    FencedEpochError,
    FakeClock,
    StaleBlockError,
)
from sequence_failover.benchmark import run_performance_benchmark
from sequence_failover.cluster import SequenceCluster
from sequence_failover.validator import (
    run_validation,
    validate_block_size_cap_and_space,
    validate_clean_workload,
    validate_failover_properties,
    validate_failover_timing,
    validate_legacy_detection,
    validate_memory_bounds,
    validate_proxy_cache_handoff,
)


class LegacyDetectionTests(unittest.TestCase):
    def test_legacy_failure_trace_is_detected(self):
        details = validate_legacy_detection()
        self.assertTrue(details["detector_passed"])
        self.assertEqual(
            details["detected_duplicate_values"],
            [200, 201, 202, 203, 1000, 1001, 1002, 1003, 1004, 1005],
        )
        self.assertEqual(details["detected_stale_epoch_records"], 8)


class ProtocolScenarioTests(unittest.TestCase):
    def test_proxy_stale_cache_is_fenced_and_residual_is_handoff(self):
        details = validate_proxy_cache_handoff()
        self.assertEqual(details["new_generation_handoff_values"][0], 6)
        self.assertEqual(details["new_generation_handoff_values"], list(range(6, 17)))
        self.assertEqual(details["duplicate_count"], 0)
        self.assertEqual(details["stale_epoch_records_after_cutover"], 0)

    def test_clean_workload_has_unique_ids_and_bounded_memory(self):
        details = validate_clean_workload()
        self.assertEqual(details["allocations"], 12_000)
        self.assertEqual(details["unique_confirmed_ids"], 12_000)
        self.assertEqual(details["owner_regressions"], 0)
        self.assertLess(details["memory"]["total_peak_bytes"], 64 * 1024 * 1024)

    def test_three_random_failovers_preserve_uniqueness_and_deadline(self):
        details = validate_failover_properties()
        self.assertEqual(details["rounds"], 3)
        self.assertEqual(
            details["unique_confirmed_ids"], details["allocations"]
        )
        self.assertEqual(details["stale_after_cutover"], 0)
        self.assertEqual(details["old_authority_rejections"], 3)
        self.assertEqual(details["owner_regressions"], 0)
        self.assertGreater(details["reclaimed_handoff_allocations"], 0)
        self.assertLessEqual(details["max_recovery_seconds"], 5.0)

    def test_failover_timing_is_within_five_seconds(self):
        details = validate_failover_timing()
        self.assertLessEqual(details["recovery_seconds"], 5.0)
        self.assertLessEqual(details["worst_case_phase_seconds"], 5.0)
        self.assertEqual(details["stale_after_delivery"], 0)

    def test_huge_preallocation_request_is_capped(self):
        details = validate_block_size_cap_and_space()
        self.assertEqual(details["granted_block_size"], 4096)
        self.assertEqual(details["clamped_requests"], 6)

    def test_waiter_and_cache_caps_are_enforced(self):
        details = validate_memory_bounds()
        self.assertEqual(details["waiters_rejected"], 1)
        self.assertEqual(details["cache_blocks_after_overflow_attempt"], 1)


class ClusterDirectTests(unittest.TestCase):
    def test_old_authority_cannot_grant_after_failover(self):
        clock = FakeClock(0.0)
        cluster = SequenceCluster(
            FailoverLimits(default_block_size=16, max_block_size=64),
            clock=clock,
        )
        cluster.add_owner("client", "c1")
        cluster.allocate("c1", now=0.0)
        handle = cluster.run_immediate_failover(now=1.0)

        with self.assertRaises(FencedEpochError) as context:
            cluster.old_authorities[-1].grant_block("client", "rogue", now=1.1)
        self.assertEqual(context.exception.current_epoch, handle.fence.epoch)

        record = cluster.allocate("c1", now=1.1)
        self.assertEqual(record.epoch, 1)

    def test_stale_local_block_rejects_allocation_after_fence(self):
        cluster = SequenceCluster(
            FailoverLimits(default_block_size=8, max_block_size=32)
        )
        owner = cluster.add_owner("proxy", "p1")
        cluster.allocate("p1", now=0.0)
        old_block = owner.cache.all_blocks()[0]
        cluster.run_immediate_failover(now=1.0)
        with self.assertRaises(StaleBlockError):
            old_block.allocate(1.1, 0)

    def test_expired_lease_renewal_discovers_new_epoch(self):
        clock = FakeClock(0.0)
        cluster = SequenceCluster(
            FailoverLimits(default_block_size=8, max_block_size=32, lease_ttl_seconds=1.0),
            clock=clock,
        )
        cluster.add_owner("client", "lease-client")
        cluster.allocate("lease-client", now=0.0)

        handle = cluster.begin_failover("primary-2", now=0.0)
        clock.advance(1.1)
        handle.commit_election(clock.now)

        record = cluster.allocate("lease-client", now=clock.now)
        self.assertEqual(record.epoch, 1)
        self.assertEqual(record.value, 2)
        self.assertTrue(record.safe_reclaimed)


class ValidationReportTests(unittest.TestCase):
    def test_run_validation_without_benchmark_passes(self):
        report = run_validation(include_benchmark=False)
        self.assertTrue(report["success"], report["checks"])
        self.assertEqual(len(report["checks"]), 7)

    def test_cli_writes_json_report_and_returns_zero(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "report.json"
            exit_code = cli_main(
                ["--no-benchmark", "--output", str(output), "--quiet"]
            )
            self.assertEqual(exit_code, 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["success"])

    def test_benchmark_reports_slo_ratios(self):
        report = run_performance_benchmark(
            FailoverLimits(
                benchmark_allocations=5_000,
                benchmark_rounds=1,
                benchmark_warmup=500,
                default_block_size=4096,
                max_block_size=4096,
            )
        )
        self.assertIn("throughput_ratio", report)
        self.assertIn("p99_latency_ratio", report)
        self.assertGreater(report["throughput_ratio"], 0.0)
        self.assertGreater(report["p99_latency_ratio"], 0.0)


if __name__ == "__main__":
    unittest.main()
