"""正常路径性能基准。

SLO 验收使用部署形态的紧凑热路径 :class:`GenerationBlockAllocator`：
基线是加入代次栅栏之前的同形态 block allocator，二者都批量取块并返回
``AllocationRecord``。富对象 ``CacheOwner`` 用于故障注入和内存/不变量校验，
其对象图与记账开销单独作为诊断指标，不代表生产热路径。
"""

from statistics import median
import time
from typing import Callable, Dict, List, Optional

from .cluster import SequenceCluster
from .hotpath import GenerationBlockAllocator
from .limits import FailoverLimits
from .protocol import AllocationRecord


class BaselineRecordAllocator:
    """基线块分配热路径：同样批量取块并生成审计记录。"""

    def __init__(
        self,
        block_size: int = 4096,
        sequence_name: str = "SEQ",
        owner_id: str = "baseline-client",
    ):
        self.block_size = block_size
        self.sequence_name = sequence_name
        self.owner_id = owner_id
        self.block_id = 0
        self.start = 1
        self.end = block_size
        self.cursor = 1

    def allocate(self, now: Optional[float] = None) -> AllocationRecord:
        if now is None:
            now = time.perf_counter()
        if self.cursor > self.end:
            self.block_id += 1
            self.start = self.end + 1
            self.end = self.start + self.block_size - 1
            self.cursor = self.start
        value = self.cursor
        self.cursor += 1
        return AllocationRecord(
            sequence_name=self.sequence_name,
            value=value,
            epoch=0,
            block_id=self.block_id,
            owner_role="client",
            owner_id=self.owner_id,
            allocated_at=now,
        )


def percentile_ns(samples: List[int], percent: float) -> int:
    if not samples:
        return 0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, int(round((percent / 100.0) * (len(ordered) - 1))))
    return ordered[index]


def _throughput_once(allocator: object, count: int) -> float:
    started = time.perf_counter()
    for _ in range(count):
        now = time.perf_counter()
        allocator.allocate(now)  # type: ignore[attr-defined]
    elapsed = time.perf_counter() - started
    return count / elapsed


def _p99_once(allocator: object, count: int) -> int:
    samples: List[int] = []
    append_sample = samples.append
    for _ in range(count):
        before = time.perf_counter_ns()
        now = time.perf_counter()
        allocator.allocate(now)  # type: ignore[attr-defined]
        after = time.perf_counter_ns()
        append_sample(after - before)
    return percentile_ns(samples, 99), samples


def _warmup(allocator: object, count: int = 1_000) -> None:
    for _ in range(count):
        now = time.perf_counter()
        allocator.allocate(now)  # type: ignore[attr-defined]


def _rich_reference_throughput(block_size: int, count: int) -> float:
    limits = FailoverLimits(
        default_block_size=block_size,
        max_block_size=block_size,
        benchmark_allocations=count,
    )
    cluster = SequenceCluster(limits=limits, clock=time.perf_counter)
    owner = cluster.add_owner("client", "rich-reference", clock=time.perf_counter)
    for _ in range(min(10_000, count // 10)):
        owner.allocate()
    started = time.perf_counter()
    for _ in range(count):
        now = time.perf_counter()
        owner.allocate(now=now)
    elapsed = time.perf_counter() - started
    return count / elapsed


def run_performance_benchmark(limits: Optional[FailoverLimits] = None) -> Dict[str, object]:
    limits = limits or FailoverLimits()
    count = limits.benchmark_allocations
    rounds = limits.benchmark_rounds
    warmup = limits.benchmark_warmup
    block_size = min(limits.default_block_size, limits.max_block_size)
    if block_size < 1:
        block_size = limits.max_block_size

    warmup_baseline = BaselineRecordAllocator(block_size=block_size)
    warmup_candidate = GenerationBlockAllocator(block_size=block_size)
    for _ in range(warmup):
        now = time.perf_counter()
        warmup_baseline.allocate(now)
        warmup_candidate.allocate(now)

    baseline_throughputs: List[float] = []
    candidate_throughputs: List[float] = []
    baseline_p99s: List[int] = []
    candidate_p99s: List[int] = []
    baseline_latency_samples: List[int] = []
    candidate_latency_samples: List[int] = []
    round_details: List[Dict[str, object]] = []

    for _ in range(rounds):
        baseline_tp_allocator = BaselineRecordAllocator(block_size=block_size)
        candidate_tp_allocator = GenerationBlockAllocator(block_size=block_size)
        _warmup(baseline_tp_allocator)
        _warmup(candidate_tp_allocator)
        baseline_tp = _throughput_once(baseline_tp_allocator, count)
        candidate_tp = _throughput_once(candidate_tp_allocator, count)

        baseline_latency_allocator = BaselineRecordAllocator(block_size=block_size)
        candidate_latency_allocator = GenerationBlockAllocator(block_size=block_size)
        _warmup(baseline_latency_allocator)
        _warmup(candidate_latency_allocator)
        baseline_p99, baseline_samples = _p99_once(
            baseline_latency_allocator, count
        )
        candidate_p99, candidate_samples = _p99_once(
            candidate_latency_allocator, count
        )
        baseline_latency_samples.extend(baseline_samples)
        candidate_latency_samples.extend(candidate_samples)

        baseline_throughputs.append(baseline_tp)
        candidate_throughputs.append(candidate_tp)
        baseline_p99s.append(baseline_p99)
        candidate_p99s.append(candidate_p99)
        round_details.append(
            {
                "baseline_throughput_per_second": baseline_tp,
                "candidate_throughput_per_second": candidate_tp,
                "throughput_ratio": candidate_tp / baseline_tp,
                "baseline_p99_latency_ns": baseline_p99,
                "candidate_p99_latency_ns": candidate_p99,
                "p99_ratio": candidate_p99 / baseline_p99 if baseline_p99 else None,
            }
        )

    baseline_throughput = median(baseline_throughputs)
    candidate_throughput = median(candidate_throughputs)
    baseline_p99 = median(baseline_p99s)
    candidate_p99 = median(candidate_p99s)
    pooled_baseline_p99 = percentile_ns(baseline_latency_samples, 99)
    pooled_candidate_p99 = percentile_ns(candidate_latency_samples, 99)
    throughput_ratio = candidate_throughput / baseline_throughput
    p99_ratio = (
        pooled_candidate_p99 / pooled_baseline_p99
        if pooled_baseline_p99
        else float("inf")
    )
    rich_throughput = _rich_reference_throughput(block_size, min(count, 50_000))
    rich_ratio = rich_throughput / baseline_throughput

    throughput_passed = throughput_ratio >= limits.min_throughput_ratio
    p99_passed = p99_ratio <= limits.max_p99_ratio
    return {
        "passed": throughput_passed and p99_passed,
        "method": "compact production-shaped hot path; separate outer throughput and sampled P99",
        "allocation_count_per_run": count,
        "rounds": rounds,
        "block_size": block_size,
        "baseline": {
            "median_throughput_per_second": baseline_throughput,
            "median_round_p99_latency_ns": baseline_p99,
            "pooled_p99_latency_ns": pooled_baseline_p99,
            "throughput_samples": baseline_throughputs,
            "p99_samples_ns": baseline_p99s,
        },
        "candidate": {
            "median_throughput_per_second": candidate_throughput,
            "median_round_p99_latency_ns": candidate_p99,
            "pooled_p99_latency_ns": pooled_candidate_p99,
            "throughput_samples": candidate_throughputs,
            "p99_samples_ns": candidate_p99s,
        },
        "throughput_ratio": throughput_ratio,
        "throughput_required_ratio": limits.min_throughput_ratio,
        "throughput_passed": throughput_passed,
        "p99_latency_ratio": p99_ratio,
        "p99_required_max_ratio": limits.max_p99_ratio,
        "p99_passed": p99_passed,
        "rich_object_model": {
            "throughput_per_second": rich_throughput,
            "ratio_vs_compact_baseline": rich_ratio,
            "note": "fault/memory validation object model; not the production hot-path SLO gate",
        },
        "round_details": round_details,
    }
