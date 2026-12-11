"""Deterministic chaos campaign for restart/topology/queue interleavings."""

from __future__ import annotations

import random
from typing import Any, Dict, List

from .engine import CpuManager
from .errors import HandoffError, TransactionAborted
from .limits import ResourceLimits
from .models import NodeProcessTable, PodRecord, ProcessInfo, StaleCache, TopologyProbeResult
from .oracle import Oracle


def run_chaos_seed(seed: int, events: int) -> Dict[str, Any]:
    rng = random.Random(seed * 7919 + 17)
    manager = CpuManager(node_id=f"chaos-node-{seed}", limits=ResourceLimits.standard())
    manager.initialize_topology(list(range(16)), shared_only_cpus=(0, 1), at_ms=0)
    processes = NodeProcessTable()
    oracle = Oracle()

    pod_counter = 0
    alloc_counter = 0
    process_counter = 20000 + seed * 1000
    restarts = 0
    injected_failures = 0
    rolled_back = 0
    forced_fault_used = False
    violations: List[Dict[str, Any]] = []
    operation_codes: Dict[str, int] = {}

    def count(code: str) -> None:
        operation_codes[code] = operation_codes.get(code, 0) + 1

    def check(stage: str) -> bool:
        report = oracle.check(manager, stage=stage)
        if not report.ok:
            for violation in report.violations[:10]:
                payload = violation.to_dict()
                payload["stage"] = stage
                violations.append(payload)
            return False
        return True

    for step in range(events):
        at_ms = step * 10
        action = rng.choices(
            ["bind_exclusive", "bind_shared", "release", "reclaim",
             "topology", "restart", "pump"],
            weights=[30, 12, 18, 16, 12, 8, 4], k=1)[0]
        count(action)
        try:
            if action == "bind_exclusive":
                pod_counter += 1
                alloc_counter += 1
                pod = PodRecord(
                    f"chaos-pod-{seed}-{pod_counter}-uid",
                    f"chaos-pod-{seed}-{pod_counter}",
                    requested_cpus=1, container_id=f"c-chaos-{pod_counter}")
                manager.register_pod(pod)
                candidates = [
                    cpu.cpu_id for _, cpu in manager.topology_cpus.items()
                    if cpu.exclusive_candidate and cpu.state == "ONLINE"
                    and int(cpu.cpu_id) not in manager.owner_index
                ]
                allocation_id = f"chaos-alloc-{seed}-{alloc_counter}"
                if candidates and rng.random() < 0.75:
                    cpu_id = rng.choice(candidates)
                    result = manager.submit_pod(
                        pod, at_ms=at_ms, allocation_id=allocation_id,
                        target_cpus=(cpu_id,))
                    if result.ok and result.allocation is not None:
                        process_counter += 1
                        processes.upsert(ProcessInfo(
                            process_counter, pod.pod_uid, pod.container_id,
                            tuple(result.allocation.cpu_ids), 1))
                else:
                    manager.submit_pod(pod, at_ms=at_ms, allocation_id=allocation_id)

            elif action == "bind_shared":
                pod_counter += 1
                pod = PodRecord(
                    f"chaos-shared-{seed}-{pod_counter}-uid",
                    f"chaos-shared-{seed}-{pod_counter}",
                    qos=rng.choice(["Burstable", "BestEffort"]),
                    requested_cpus=0, container_id=f"c-shared-{pod_counter}")
                result = manager.submit_pod(pod, at_ms=at_ms)
                if result.ok and result.affinity is not None:
                    process_counter += 1
                    processes.upsert(ProcessInfo(
                        process_counter, pod.pod_uid, pod.container_id,
                        tuple(result.affinity.cpu_ids), 1))

            elif action == "release":
                active = [
                    allocation for allocation in manager.allocations.list_values()
                    if allocation.kind == "EXCLUSIVE" and allocation.status == "ACTIVE"
                ]
                if active:
                    allocation = rng.choice(active)
                    confirmed = rng.random() < 0.45
                    manager.release_allocation(
                        allocation.allocation_id, at_ms=at_ms,
                        process_confirmed=confirmed)
                    if confirmed:
                        for process in processes.alive_processes():
                            if process.container_id == allocation.container_id:
                                processes.kill(process.pid)

            elif action == "reclaim":
                pending = [
                    record for record in manager.reclaims.list_values()
                    if record.status == "PENDING"
                ]
                if pending:
                    record = rng.choice(pending)
                    for process in processes.alive_processes():
                        if rng.random() < 0.75 and any(
                                cpu_id in process.cpu_ids for cpu_id in record.cpu_ids):
                            processes.kill(process.pid)
                    manager.complete_reclaim(
                        reclaim_id=record.reclaim_id,
                        observations=processes.observations(), at_ms=at_ms)

            elif action == "topology":
                current = sorted(int(cpu_id) for cpu_id in manager.topology_cpus.keys())
                new_set = set(current)
                removable = [cpu_id for cpu_id in current if cpu_id >= 2]
                for cpu_id in rng.sample(removable, k=min(rng.randint(0, 2), len(removable))):
                    new_set.discard(cpu_id)
                next_cpu = max(current) + 1 if current else 0
                for offset in range(rng.randint(1, 2)):
                    new_set.add(next_cpu + offset)
                new_ids = tuple(sorted(new_set))
                fault = (
                    "commit_failure"
                    if rng.random() < 0.18 or (seed == 0 and not forced_fault_used)
                    else None
                )
                if fault:
                    forced_fault_used = True
                if fault:
                    injected_failures += 1
                    epoch_before = manager.topology_epoch
                    try:
                        manager.apply_topology_change(new_ids, at_ms=at_ms, fault=fault)
                    except TransactionAborted:
                        rolled_back += 1
                    if manager.topology_epoch == epoch_before:
                        count("topology_fault_rolled_back")
                else:
                    try:
                        manager.apply_topology_change(new_ids, at_ms=at_ms)
                    except HandoffError:
                        count("topology_capacity_abort")

            elif action == "restart":
                restarts += 1
                probe = TopologyProbeResult(
                    cpu_ids=tuple(sorted(int(cpu_id) for cpu_id in manager.topology_cpus.keys())),
                    topology_epoch=manager.topology_epoch, observed_at_ms=at_ms,
                    processes=processes.observations())
                cache = StaleCache(
                    manager_epoch=manager.manager_epoch,
                    topology_epoch=manager.topology_epoch,
                    cpu_ids=probe.cpu_ids, allocations=[], affinities=[],
                    cached_at_ms=at_ms - 1)
                manager, _report = manager.restart(
                    probe, stale_cache=cache, at_ms=at_ms + 1, start_ms=at_ms)

            elif action == "pump":
                manager.pump_wait_queue(at_ms=at_ms)

            if not check(f"seed-{seed}-step-{step}"):
                break
        except HandoffError as exc:
            count(f"expected_{exc.code}")
            if not check(f"seed-{seed}-after-error-{step}"):
                break

    final_report = oracle.check(manager, stage=f"seed-{seed}-final")
    if not final_report.ok:
        violations.extend(item.to_dict() for item in final_report.violations[:10])

    return {
        "seed": seed,
        "operations": events,
        "violationCount": len(violations),
        "violations": violations[:20],
        "restarts": restarts,
        "injectedFailures": injected_failures,
        "rolledBackFailures": rolled_back,
        "operationCodes": operation_codes,
        "finalMetrics": final_report.metrics,
        "memoryBytes": manager.memory_report()["totalAccountedBytes"],
    }


def run_chaos_campaign(seeds: int = 8, events: int = 120) -> Dict[str, Any]:
    seed_results = [run_chaos_seed(seed, events) for seed in range(seeds)]
    total_operations = sum(item["operations"] for item in seed_results)
    violation_count = sum(item["violationCount"] for item in seed_results)
    total_restarts = sum(item["restarts"] for item in seed_results)
    total_rollbacks = sum(item["rolledBackFailures"] for item in seed_results)
    return {
        "ok": violation_count == 0,
        "seeds": seeds,
        "eventsPerSeed": events,
        "totalOperations": total_operations,
        "violationCount": violation_count,
        "totalRestarts": total_restarts,
        "rolledBackFailures": total_rollbacks,
        "seedResults": seed_results,
        "summary": {
            "seeds": seeds,
            "events": events,
            "totalOperations": total_operations,
            "violationCount": violation_count,
            "restarts": total_restarts,
            "rolledBackFailures": total_rollbacks,
        },
    }
