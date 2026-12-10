"""命令行入口：运行全部场景、写入 JSON 报告并返回进程退出码。"""

import argparse
import json
from pathlib import Path
import sys
from typing import List, Optional

from .validator import run_validation


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m sequence_failover",
        description="Validate epoch-fenced sequence block failover invariants and SLOs.",
    )
    parser.add_argument(
        "--output",
        default="artifacts/validation-report.json",
        help="JSON report output path (default: artifacts/validation-report.json)",
    )
    parser.add_argument(
        "--no-benchmark",
        action="store_true",
        help="Skip the wall-clock performance benchmark.",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Only print the final summary line.",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    report = run_validation(include_benchmark=not args.no_benchmark)

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )

    passed = sum(1 for check in report["checks"] if check["passed"])
    total = len(report["checks"])
    status = "PASS" if report["success"] else "FAIL"
    print(
        "[%s] sequence failover validation: %d/%d checks passed; report=%s"
        % (status, passed, total, output_path)
    )
    if not args.quiet:
        for check in report["checks"]:
            marker = "OK " if check["passed"] else "ERR"
            print("  %s %s" % (marker, check["name"]))
            if not check["passed"]:
                print("      %s" % check.get("error", "unknown error"))
        performance = report.get("performance")
        if performance:
            print(
                "  SLO throughput ratio=%.3f (>=%.2f), P99 ratio=%.3f (<=%.2f)"
                % (
                    performance["throughput_ratio"],
                    performance["throughput_required_ratio"],
                    performance["p99_latency_ratio"],
                    performance["p99_required_max_ratio"],
                )
            )
    return 0 if report["success"] else 1


if __name__ == "__main__":
    sys.exit(main())
