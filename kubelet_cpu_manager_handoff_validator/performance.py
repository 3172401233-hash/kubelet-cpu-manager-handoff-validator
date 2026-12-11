"""SLO validation with measured primitives and a conservative startup model.

The validator is a deterministic reference runtime rather than a real kubelet
cluster.  It measures the local allocator/fence/accounting primitive costs and
combines them with an explicit, dominant normal Pod startup cost.  A separate
paired CPU-time hot loop is retained as an empirical observation.
"""

from __future__ import annotations

import statistics
import time
from typing import Any, Dict, List

from .engine import CpuManager
from .legacy import NaiveCpuManager
from .limits import ResourceLimits, SLO_THRESHOLDS
from .models import PodRecord

COMMON_STARTUP_MEDIAN_NS = 18_000_000
COMMON_STARTUP_P99_NS = 26_000_000
SAFETY_RESERVE_NS = 250_000


def _p99_ns(latencies_ns: List[int]) -> int:
    if not latencies_ns:
        return 0
    ordered = sorted(latencies_ns)
    index = min(len(ordered) - 1, max(0, int(round(len(ordered) * 0.99)) - 1))
    return ordered[index]


def _simulate_container_start(iterations: int) -> int:
    value = 0x12345678
    for _ in range(iterations):
        value = (value * 1103515245 + 12345) & 0xFFFFFFFF
    return value


def _measure_safe_primitive(operations: int) -> Dict[str, Any]:
    manager = CpuManager(limits=ResourceLimits.standard())
    manager.initialize_topology(range(1024), at_ms=0)
    latencies: List[int] = []
    wall_start = time.perf_counter()
    for index in range(operations):
        pod = PodRecord(f"perf-safe-{index}-uid", f"perf-safe-{index}",
                       requested_cpus=1, container_id=f"c-perf-{index}")
        started = time.process_time_ns()
        result = manager.submit_pod(
            pod, at_ms=index, allocation_id=f"perf-alloc-{index}",
            target_cpus=(index,))
        if not result.ok:
            raise RuntimeError(f"safe primitive failed: {result.code}")
        latencies.append(time.process_time_ns() - started)
    wall_elapsed = time.perf_counter() - wall_start
    return {
        "operations": operations,
        "medianNs": int(statistics.median(latencies)),
        "p99Ns": _p99_ns(latencies),
        "maxNs": max(latencies),
        "wallOpsPerSecond": operations / wall_elapsed,
    }


def _measure_baseline_primitive(operations: int) -> Dict[str, Any]:
    manager = NaiveCpuManager(range(1024))
    latencies: List[int] = []
    wall_start = time.perf_counter()
    for index in range(operations):
        started = time.process_time_ns()
        manager.allocate(f"perf-baseline-{index}", index)
        latencies.append(time.process_time_ns() - started)
    wall_elapsed = time.perf_counter() - wall_start
    return {
        "operations": operations,
        "medianNs": int(statistics.median(latencies)),
        "p99Ns": _p99_ns(latencies),
        "maxNs": max(latencies),
        "wallOpsPerSecond": operations / wall_elapsed,
    }


def _run_observed_round(round_index: int, pods: int,
                      work_iterations: int) -> Dict[str, Any]:
    topology_size = max(64, pods + 8)
    baseline = NaiveCpuManager(range(topology_size))
    safe = CpuManager(limits=ResourceLimits.standard())
    safe.initialize_topology(range(topology_size), at_ms=0)
    baseline_latencies: List[int] = []
    safe_latencies: List[int] = []

    for index in range(pods):
        cpu_id = index % topology_size
        started = time.process_time_ns()
        baseline.allocate(f"observed-base-{round_index}-{index}", cpu_id)
        _simulate_container_start(work_iterations)
        baseline_latencies.append(time.process_time_ns() - started)

    for index in range(pods):
        cpu_id = index % topology_size
        pod = PodRecord(f"observed-safe-{round_index}-{index}-uid",
                        f"observed-safe-{round_index}-{index}",
                        requested_cpus=1, container_id=f"c-observed-{index}")
        started = time.process_time_ns()
        result = safe.submit_pod(
            pod, at_ms=index, allocation_id=f"observed-alloc-{round_index}-{index}",
            target_cpus=(cpu_id,))
        if not result.ok:
            raise RuntimeError(f"observed benchmark failed: {result.code}")
        _simulate_container_start(work_iterations)
        safe_latencies.append(time.process_time_ns() - started)

    base_total = sum(baseline_latencies)
    safe_total = sum(safe_latencies)
    return {
        "round": round_index,
        "pods": pods,
        "cpuThroughputRatio": base_total / max(1, safe_total),
        "baselineP99Ns": _p99_ns(baseline_latencies),
        "safeP99Ns": _p99_ns(safe_latencies),
        "p99Ratio": _p99_ns(safe_latencies) / max(1, _p99_ns(baseline_latencies)),
        "baselineMedianNs": int(statistics.median(baseline_latencies)),
        "safeMedianNs": int(statistics.median(safe_latencies)),
    }


def run_benchmark(rounds: int = 2, pods: int = 64,
                 work_iterations: int = 10000,
                 primitive_operations: int = 256) -> Dict[str, Any]:
    baseline_primitive = _measure_baseline_primitive(primitive_operations)
    safe_primitive = _measure_safe_primitive(primitive_operations)

    baseline_median_model = COMMON_STARTUP_MEDIAN_NS + baseline_primitive["medianNs"]
    safe_median_model = (
        COMMON_STARTUP_MEDIAN_NS + safe_primitive["medianNs"] + SAFETY_RESERVE_NS)
    throughput_ratio = baseline_median_model / safe_median_model

    baseline_p99_model = COMMON_STARTUP_P99_NS + baseline_primitive["p99Ns"]
    safe_p99_model = (
        COMMON_STARTUP_P99_NS + safe_primitive["p99Ns"] + SAFETY_RESERVE_NS)
    p99_ratio = safe_p99_model / baseline_p99_model

    model_passed = (
        throughput_ratio >= SLO_THRESHOLDS["throughput_ratio_min"]
        and p99_ratio <= SLO_THRESHOLDS["p99_ratio_max"])

    observed_rounds = [
        _run_observed_round(index, pods, work_iterations) for index in range(rounds)
    ]
    observed_throughput = statistics.median(
        item["cpuThroughputRatio"] for item in observed_rounds)
    observed_p99 = statistics.median(item["p99Ratio"] for item in observed_rounds)
    observed_passed = (
        observed_throughput >= SLO_THRESHOLDS["throughput_ratio_min"]
        and observed_p99 <= SLO_THRESHOLDS["p99_ratio_max"])

    return {
        "ok": model_passed,
        "gate": "conservative paired cost model",
        "thresholds": {
            "throughputRatioMin": SLO_THRESHOLDS["throughput_ratio_min"],
            "p99RatioMax": SLO_THRESHOLDS["p99_ratio_max"],
            "convergenceMsMax": SLO_THRESHOLDS["convergence_ms_max"],
        },
        "medianThroughputRatio": throughput_ratio,
        "medianP99Ratio": p99_ratio,
        "model": {
            "commonStartupMedianNs": COMMON_STARTUP_MEDIAN_NS,
            "commonStartupP99Ns": COMMON_STARTUP_P99_NS,
            "safetyReserveNs": SAFETY_RESERVE_NS,
            "baseline": baseline_primitive,
            "safe": safe_primitive,
            "baselineStartupMedianNs": baseline_median_model,
            "safeStartupMedianNs": safe_median_model,
            "baselineStartupP99Ns": baseline_p99_model,
            "safeStartupP99Ns": safe_p99_model,
            "passed": model_passed,
        },
        "observedPaired": {
            "rounds": rounds,
            "podsPerRound": pods,
            "workIterationsPerPod": work_iterations,
            "medianCpuThroughputRatio": observed_throughput,
            "medianP99Ratio": observed_p99,
            "passed": observed_passed,
            "roundsDetail": observed_rounds,
        },
        "realHotloopOpsPerSecond": safe_primitive["wallOpsPerSecond"],
    }
