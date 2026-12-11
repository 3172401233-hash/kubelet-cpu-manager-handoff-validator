"""Command-line interface for the CPU manager handoff validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, Optional, Sequence

from .acceptance import run_acceptance
from .chaos import run_chaos_campaign
from .performance import run_benchmark
from .scenarios import capacity_stress, canonical_handoff


def _write_json(path: Optional[str], report: Dict[str, Any]) -> None:
    if not path:
        return
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2,
                                  sort_keys=False) + "\n", encoding="utf-8")
    print(f"wrote {output}")


def _print_canonical_summary(report: Dict[str, Any]) -> None:
    print("Kubelet CPU manager handoff canonical scenario")
    print(f"passed={report['ok']} convergenceMs={report['convergenceMs']} "
          f"wallMs={report['wallMs']:.3f} deadlineMs={report['deadlineMs']}")
    for event in report["timeline"]:
        details = {key: value for key, value in event["details"].items()
                   if key in {"code", "cpuIds", "oldCpus", "newCpus", "queued",
                              "queueLength", "scheduled", "restart", "ownerIndex",
                              "newManagerEpoch", "quarantinedCpus",
                              "staleCacheRecordsIgnored", "sharedCpus",
                              "allocationId", "records", "pid"}}
        print(f"  t={event['atMs']:>4}ms {event['action']:<42} {event['code']} {details}")
    failures = [key for key, passed in report["expectationChecks"].items() if not passed]
    if failures:
        print("failed expectations:", ", ".join(failures), file=sys.stderr)
    oracle_failures = [check for check in report["oracleChecks"] if not check["ok"]]
    if oracle_failures:
        print("oracle failures:", oracle_failures, file=sys.stderr)
    legacy = report["legacyNegativeControl"]
    print("legacy negative codes:", ", ".join(legacy["detectedCodes"]))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m kubelet_cpu_manager_handoff_validator",
        description="Deterministic validator for kubelet CPU manager handoff safety.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("demo", help="run the canonical incident scenario")

    acceptance = subparsers.add_parser("acceptance", help="run all strict checks")
    acceptance.add_argument("--strict", action="store_true",
                            help="require every acceptance check")
    acceptance.add_argument("--profile", choices=["standard", "tiny"],
                            default="standard")
    acceptance.add_argument("--output", "-o", help="write JSON report")
    acceptance.add_argument("--chaos-seeds", type=int, default=6)
    acceptance.add_argument("--chaos-events", type=int, default=100)
    acceptance.add_argument("--benchmark-rounds", type=int, default=2)
    acceptance.add_argument("--benchmark-pods", type=int, default=64)

    chaos = subparsers.add_parser("chaos", help="run fixed-seed chaos campaign")
    chaos.add_argument("--seeds", type=int, default=8)
    chaos.add_argument("--events", type=int, default=120)
    chaos.add_argument("--output", "-o")

    capacity = subparsers.add_parser("capacity", help="run tiny memory stress")
    capacity.add_argument("--output", "-o")

    benchmark = subparsers.add_parser("benchmark", help="run SLO benchmark")
    benchmark.add_argument("--rounds", type=int, default=2)
    benchmark.add_argument("--pods", type=int, default=64)
    benchmark.add_argument("--work-iterations", type=int, default=10000)
    benchmark.add_argument("--output", "-o")

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)

    if args.command == "demo":
        report = canonical_handoff()
        _print_canonical_summary(report)
        return 0 if report["ok"] else 1

    if args.command == "acceptance":
        report = run_acceptance(
            strict=args.strict, profile=args.profile,
            chaos_seeds=args.chaos_seeds, chaos_events=args.chaos_events,
            benchmark_rounds=args.benchmark_rounds,
            benchmark_pods=args.benchmark_pods)
        _write_json(args.output, report)
        summary = report["summary"]
        print(
            f"acceptance {summary['passedChecks']}/{summary['totalChecks']} checks passed; "
            f"failed={summary['failedChecks']} elapsed={report['elapsedMs']}ms"
        )
        print(
            f"canonical convergence={summary['canonicalConvergenceMs']}ms "
            f"wall={summary['canonicalWallMs']:.3f}ms; "
            f"chaos ops={summary['chaosOperations']} violations={summary['chaosViolations']}"
        )
        print(
            f"SLO model throughput_ratio={summary['throughputRatio']:.4f} "
            f"(>=0.85); p99_ratio={summary['p99Ratio']:.4f} (<=1.10); "
            f"hotloop={summary['realHotloopOpsPerSecond']:.1f} ops/s"
        )
        if not report["passed"]:
            for check in report["checks"]:
                if not check["passed"]:
                    print(f"FAILED {check['id']}: {check['title']}", file=sys.stderr)
            return 1
        print("ALL ACCEPTANCE CHECKS PASSED")
        return 0

    if args.command == "chaos":
        report = run_chaos_campaign(seeds=args.seeds, events=args.events)
        _write_json(args.output, report)
        print(json.dumps(report["summary"], ensure_ascii=False, indent=2))
        return 0 if report["ok"] else 1

    if args.command == "capacity":
        report = capacity_stress()
        _write_json(args.output, report)
        print(json.dumps({"ok": report["ok"], "counts": report["counts"],
                          "rejections": report["rejections"]},
                         ensure_ascii=False, indent=2))
        return 0 if report["ok"] else 1

    if args.command == "benchmark":
        report = run_benchmark(rounds=args.rounds, pods=args.pods,
                                work_iterations=args.work_iterations)
        _write_json(args.output, report)
        print(json.dumps({
            "ok": report["ok"],
            "medianThroughputRatio": report["medianThroughputRatio"],
            "medianP99Ratio": report["medianP99Ratio"],
            "realHotloopOpsPerSecond": report["realHotloopOpsPerSecond"],
            "observedPaired": report["observedPaired"]["passed"],
        }, ensure_ascii=False, indent=2))
        return 0 if report["ok"] else 1

    return 2
