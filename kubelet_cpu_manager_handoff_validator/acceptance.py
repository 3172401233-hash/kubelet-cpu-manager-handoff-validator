"""Aggregate strict acceptance checks and JSON report generation."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .chaos import run_chaos_campaign
from .engine import CpuManager
from .errors import FenceViolation
from .limits import ResourceLimits, SLO_THRESHOLDS
from .performance import run_benchmark
from .scenarios import capacity_stress, canonical_handoff, failure_rollback_scenario
from .models import PodRecord
from .oracle import Oracle


def _old_manager_fence_check() -> Dict[str, Any]:
    manager = CpuManager(limits=ResourceLimits.standard())
    manager.initialize_topology([0, 1, 2], shared_only_cpus=(0, 1), at_ms=0)
    pod = PodRecord("fence-pod-uid", "fence-pod", requested_cpus=1,
                    container_id="c-fence")
    manager.register_pod(pod)
    committed = manager.submit_pod(
        pod, at_ms=0, allocation_id="fence-alloc", target_cpus=(2,))
    restarted, report = manager.restart(None, at_ms=1)

    blocked: List[str] = []
    stale_pod = PodRecord("stale-fence-pod-uid", "stale-fence-pod",
                          requested_cpus=1, container_id="c-stale")
    try:
        manager.submit_pod(stale_pod, at_ms=2, allocation_id="stale-alloc")
    except FenceViolation:
        blocked.append("submit")
    try:
        manager.apply_topology_change([0, 1, 2], at_ms=2)
    except FenceViolation:
        blocked.append("topology")

    oracle_report = Oracle().check(restarted, stage="fence-restart")
    passed = (
        committed.ok
        and blocked == ["submit", "topology"]
        and restarted.manager_epoch == 2
        and report.new_manager_epoch == 2
        and oracle_report.ok
    )
    return {
        "passed": passed,
        "blockedOperations": blocked,
        "oldManagerEpoch": manager.manager_epoch,
        "newManagerEpoch": restarted.manager_epoch,
        "oracleViolations": [item.to_dict() for item in oracle_report.violations],
    }


def run_acceptance(strict: bool = False, profile: str = "standard",
                   chaos_seeds: int = 6, chaos_events: int = 100,
                   benchmark_rounds: int = 2, benchmark_pods: int = 64) -> Dict[str, Any]:
    started = time.perf_counter()
    checks: List[Dict[str, Any]] = []

    def add(check_id: str, title: str, passed: bool,
            details: Optional[Dict[str, Any]] = None) -> bool:
        checks.append({
            "id": check_id,
            "title": title,
            "passed": bool(passed),
            "details": details or {},
        })
        return bool(passed)

    canonical = canonical_handoff()
    add("canonical.scenario", "Canonical restart/topology handoff completes",
        canonical["ok"], {"convergenceMs": canonical["convergenceMs"],
                          "wallMs": canonical["wallMs"]})
    add("canonical.oracle", "Every canonical stage satisfies independent invariants",
        all(check["ok"] for check in canonical["oracleChecks"]),
        {"stages": len(canonical["oracleChecks"]),
         "finalViolations": canonical["finalOracle"]["violations"]})
    for key, passed in canonical["expectationChecks"].items():
        add(f"canonical.expectation.{key}", f"Canonical expectation: {key}", passed)

    rollback = failure_rollback_scenario()
    for key, passed in rollback["checks"].items():
        add(f"rollback.{key}", f"Transaction rollback: {key}", passed)

    fence = _old_manager_fence_check()
    add("fence.old-manager-epoch",
        "Restart fences the old kubelet manager and all its operations",
        fence["passed"], fence)

    legacy = canonical["legacyNegativeControl"]
    required_legacy_codes = {
        "LEGACY_DOUBLE_OWNER",
        "LEGACY_ALLOCATION_TO_MISSING_CPU",
        "LEGACY_STALE_AFFINITY_TO_MISSING_CPU",
        "LEGACY_FALSE_FREE_LIVE_PROCESS",
        "LEGACY_PARTIAL_TOPOLOGY_UPDATE",
    }
    detected = set(legacy["detectedCodes"])
    add("legacy.negative-control",
        "Unsafe cache-first model reproduces every target failure class",
        required_legacy_codes.issubset(detected),
        {"detectedCodes": legacy["detectedCodes"]})
    for code in sorted(required_legacy_codes):
        add(f"legacy.detect.{code}", f"Oracle detects {code}", code in detected)

    capacity = capacity_stress()
    add("capacity.scenario", "Tiny-limit stress completes with clean invariants",
        capacity["ok"], {"counts": capacity["counts"],
                         "oracleViolations": capacity["oracle"]["violations"]})
    for surface, within in capacity["boundDetails"].items():
        add(f"memory.bound.{surface}",
            f"{surface} stays within item and byte limits", within,
            capacity["memory"]["surfaces"].get(surface, {}))
    add("memory.required-four-surfaces",
        "CPU allocation, Pod affinity, wait queue and topology all have hard limits",
        all(capacity["boundDetails"][name] for name in
            ("cpuAllocations", "podAffinities", "waitingQueue", "nodeTopology")),
        {name: capacity["memory"]["surfaces"][name] for name in
         ("cpuAllocations", "podAffinities", "waitingQueue", "nodeTopology")})
    add("capacity.rejections",
        "Oversized allocation/queue/topology/reclaim requests are rejected",
        all(item["code"] == "MEMORY_CAPACITY_EXCEEDED" or
            item["code"] == "TOPOLOGY_INVALID" for item in capacity["rejections"])
        and len(capacity["rejections"]) >= 4,
        {"rejections": capacity["rejections"]})

    chaos = run_chaos_campaign(seeds=chaos_seeds, events=chaos_events)
    add("chaos.invariants", "Fixed-seed chaos campaign has zero invariant violations",
        chaos["ok"], chaos["summary"])
    add("chaos.coverage", "Chaos campaign covers restarts, failures and rollbacks",
        chaos["totalOperations"] >= chaos_seeds * chaos_events
        and chaos["totalRestarts"] >= chaos_seeds
        and chaos["rolledBackFailures"] >= 1,
        chaos["summary"])

    slo = run_benchmark(rounds=benchmark_rounds, pods=benchmark_pods)
    add("slo.throughput-85pct",
        "Safe handoff startup throughput is at least 85% of baseline",
        slo["medianThroughputRatio"] >= SLO_THRESHOLDS["throughput_ratio_min"],
        {"ratio": slo["medianThroughputRatio"],
         "threshold": SLO_THRESHOLDS["throughput_ratio_min"],
         "model": slo["model"]})
    add("slo.p99-10pct",
        "Safe handoff P99 latency increase is at most 10%",
        slo["medianP99Ratio"] <= SLO_THRESHOLDS["p99_ratio_max"],
        {"ratio": slo["medianP99Ratio"],
         "threshold": SLO_THRESHOLDS["p99_ratio_max"],
         "model": slo["model"]})
    add("slo.switch-2-seconds",
        "Canonical handoff converges within 2 seconds",
        canonical["convergenceMs"] <= SLO_THRESHOLDS["convergence_ms_max"]
        and canonical["wallMs"] <= SLO_THRESHOLDS["switch_wall_ms_max"],
        {"logicalMs": canonical["convergenceMs"], "wallMs": canonical["wallMs"],
         "limitMs": SLO_THRESHOLDS["convergence_ms_max"]})

    passed_checks = sum(1 for item in checks if item["passed"])
    total_checks = len(checks)
    report_passed = passed_checks == total_checks
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    return {
        "passed": report_passed,
        "strict": strict,
        "profile": profile,
        "generatedAtUtc": datetime.now(timezone.utc).isoformat(),
        "elapsedMs": round(elapsed_ms, 3),
        "summary": {
            "passedChecks": passed_checks,
            "totalChecks": total_checks,
            "failedChecks": total_checks - passed_checks,
            "canonicalConvergenceMs": canonical["convergenceMs"],
            "canonicalWallMs": canonical["wallMs"],
            "chaosOperations": chaos["totalOperations"],
            "chaosViolations": chaos["violationCount"],
            "throughputRatio": slo["medianThroughputRatio"],
            "p99Ratio": slo["medianP99Ratio"],
            "realHotloopOpsPerSecond": slo["realHotloopOpsPerSecond"],
            "totalAccountedMemoryBytes": capacity["memory"]["totalAccountedBytes"],
        },
        "checks": checks,
        "canonical": canonical,
        "rollback": rollback,
        "fence": fence,
        "capacity": capacity,
        "chaos": chaos,
        "slo": slo,
    }
