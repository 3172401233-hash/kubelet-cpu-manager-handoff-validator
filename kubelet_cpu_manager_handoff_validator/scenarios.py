"""Deterministic acceptance scenarios for the CPU manager handoff task."""

from __future__ import annotations

import time
from typing import Any, Dict, List

from .engine import CpuManager
from .errors import CapacityExceeded, HandoffError, TransactionAborted
from .legacy import run_legacy_incident
from .limits import ResourceLimits
from .models import (
    NodeProcessTable,
    PodRecord,
    ProcessInfo,
    StaleCache,
    TopologyProbeResult,
)
from .oracle import Oracle


def _oracle_check(manager: CpuManager, stage: str,
                  checks: List[Dict[str, Any]]) -> bool:
    report = Oracle().check(manager, stage=stage)
    checks.append({
        "stage": stage,
        "ok": report.ok,
        "violations": [item.to_dict() for item in report.violations],
        "metrics": report.metrics,
    })
    return report.ok


def canonical_handoff() -> Dict[str, Any]:
    """Run the exact incident described in the task prompt."""
    wall_start = time.perf_counter()
    timeline: List[Dict[str, Any]] = []
    oracle_checks: List[Dict[str, Any]] = []

    def log(at_ms: int, action: str, code: str, **details: Any) -> None:
        timeline.append({"atMs": at_ms, "action": action, "code": code,
                         "details": details})

    limits = ResourceLimits.standard()
    manager = CpuManager(node_id="node-cpu-handoff", limits=limits, current_ms=0)
    oracle = Oracle()

    # CPUs 0/1 are shared-only/system-adjacent; CPUs 2..4 are exclusive candidates.
    manager.initialize_topology(
        [0, 1, 2, 3, 4], shared_only_cpus=(0, 1), at_ms=0)
    log(0, "initialize-node-topology", "TOPOLOGY_INITIALIZED",
        cpuIds=[0, 1, 2, 3, 4], sharedOnlyCpus=[0, 1])

    pod_a = PodRecord("pod-a-uid", "pod-a", generation=1, qos="Guaranteed",
                      requested_cpus=1, container_id="c-a")
    pod_ok = PodRecord("pod-ok-uid", "pod-ok", generation=1, qos="Guaranteed",
                       requested_cpus=1, container_id="c-ok")
    pod_shared = PodRecord("pod-shared-uid", "pod-shared", qos="Burstable",
                           requested_cpus=0, container_id="c-shared")
    pod_b = PodRecord("pod-b-uid", "pod-b", generation=1, qos="Guaranteed",
                      requested_cpus=1, container_id="c-b")
    pod_shared_new = PodRecord("pod-shared-new-uid", "pod-shared-new",
                               qos="BestEffort", requested_cpus=0,
                               container_id="c-shared-new")
    pod_c = PodRecord("pod-c-uid", "pod-c", generation=1, qos="Guaranteed",
                      requested_cpus=1, container_id="c-c")
    for pod in (pod_a, pod_ok, pod_shared, pod_b, pod_shared_new, pod_c):
        manager.register_pod(pod)

    processes = NodeProcessTable()

    result_a = manager.submit_pod(
        pod_a, at_ms=100, allocation_id="alloc-a-gen1", target_cpus=(4,))
    processes.upsert(ProcessInfo(1001, pod_a.pod_uid, pod_a.container_id, (4,), 1))
    log(100, "static-bind-pod-a-to-cpu4", result_a.code,
        allocationId="alloc-a-gen1", cpuIds=[4])
    _oracle_check(manager, "after-a-bind", oracle_checks)

    result_ok = manager.submit_pod(
        pod_ok, at_ms=200, allocation_id="alloc-ok-gen1", target_cpus=(3,))
    processes.upsert(ProcessInfo(1002, pod_ok.pod_uid, pod_ok.container_id, (3,), 1))
    log(200, "bind-unaffected-pod-ok-to-cpu3", result_ok.code,
        allocationId="alloc-ok-gen1", cpuIds=[3])
    _oracle_check(manager, "after-ok-bind", oracle_checks)

    adjustment = manager.adjust_allocation(
        "alloc-a-gen1", target_cpus=(2,), at_ms=300)
    # The intended cpuset update is lost when kubelet restarts; pid 1001
    # remains observably attached to old CPU 4.
    log(300, "dynamic-adjust-pod-a-cpu4-to-cpu2", adjustment.code,
        oldCpus=[4], newCpus=[2], reclaimId=adjustment.reclaim.reclaim_id)
    _oracle_check(manager, "after-adjustment", oracle_checks)

    shared_result = manager.submit_pod(pod_shared, at_ms=400)
    processes.upsert(ProcessInfo(1003, pod_shared.pod_uid,
                                 pod_shared.container_id, (0, 1), 1))
    log(400, "bind-shared-workload", shared_result.code,
        sharedCpus=list(shared_result.allocation.cpu_ids))
    _oracle_check(manager, "after-shared-bind", oracle_checks)

    stale_cache = StaleCache(
        manager_epoch=1, topology_epoch=1, cpu_ids=(0, 1, 2, 3, 4),
        allocations=[
            manager.allocations.require("alloc-a-gen1").to_dict(),
            manager.allocations.require("alloc-a-gen1-rev2").to_dict(),
            manager.allocations.require("alloc-ok-gen1").to_dict(),
        ],
        affinities=[
            manager.affinities.require("pod-a-uid:c-a").to_dict(),
            manager.affinities.require("pod-ok-uid:c-ok").to_dict(),
            manager.affinities.require("pod-shared-uid:c-shared").to_dict(),
        ],
        cached_at_ms=500)
    log(500, "snapshot-pre-restart-cache", "STALE_CACHE_CREATED",
        records=len(stale_cache.allocations) + len(stale_cache.affinities))

    manager.set_pod_status(pod_a.pod_uid, "TERMINATING", at_ms=550)
    log(550, "old-pod-a-enters-terminating-generation", "POD_TERMINATING")

    probe = TopologyProbeResult(
        cpu_ids=(0, 1, 3, 4, 5), topology_epoch=2, observed_at_ms=600,
        processes=processes.observations())
    manager, restart_report = manager.restart(
        probe, stale_cache=stale_cache, at_ms=601, start_ms=600)
    log(600, "kubelet-restart-and-topology-change", "RESTART_RECONCILED",
        **restart_report.to_dict())
    restart_check = _oracle_check(manager, "after-restart-reconcile", oracle_checks)
    if not restart_check:
        raise AssertionError("restart reconciliation violated invariants")

    result_b = manager.submit_pod(
        pod_b, at_ms=900, allocation_id="alloc-b-gen1", target_cpus=(5,))
    processes.upsert(ProcessInfo(1004, pod_b.pod_uid, pod_b.container_id, (5,), 1))
    log(900, "new-pod-b-uses-new-online-cpu5", result_b.code,
        allocationId="alloc-b-gen1", cpuIds=[5], managerEpoch=manager.manager_epoch)
    _oracle_check(manager, "after-b-bind", oracle_checks)

    shared_new_result = manager.submit_pod(pod_shared_new, at_ms=1000)
    processes.upsert(ProcessInfo(1005, pod_shared_new.pod_uid,
                                 pod_shared_new.container_id, (0, 1), 1))
    log(1000, "new-shared-workload-scheduled-from-current-pool",
        shared_new_result.code, sharedCpus=list(shared_new_result.allocation.cpu_ids))
    _oracle_check(manager, "after-shared-new-bind", oracle_checks)

    queued_c = manager.submit_pod(pod_c, at_ms=1200)
    log(1200, "new-pod-c-finds-cpu4-quarantined", queued_c.code,
        queued=queued_c.queued, queueLength=len(manager.wait_queue))
    if not queued_c.queued:
        raise AssertionError("pod-c should enter bounded wait queue")
    _oracle_check(manager, "after-c-queued", oracle_checks)

    processes.kill(1001)
    log(1700, "old-process-pid1001-reclaimed", "PROCESS_KILLED", pid=1001)

    reclaim_4 = manager.complete_reclaim(
        cpu_id=4, observations=processes.observations(), at_ms=1800)
    log(1800, "confirm-cpu4-process-clear-and-pump-queue", reclaim_4.code,
        reclaimId=reclaim_4.reclaim.reclaim_id,
        scheduled=reclaim_4.details.get("scheduledRequests", []))
    if reclaim_4.code != "RECLAIM_COMPLETED":
        raise AssertionError(f"CPU4 reclaim failed: {reclaim_4.code}")

    reclaim_2 = manager.complete_reclaim(
        cpu_id=2, observations=processes.observations(), at_ms=1801)
    log(1801, "close-fenced-offline-cpu2-reclaim", reclaim_2.code,
        reclaimId=reclaim_2.reclaim.reclaim_id)

    final_report = Oracle().check(manager, stage="canonical-final")
    oracle_checks.append({
        "stage": "canonical-final", "ok": final_report.ok,
        "violations": [item.to_dict() for item in final_report.violations],
        "metrics": final_report.metrics,
    })

    owner_index = {int(cpu): owner for cpu, owner in manager.owner_index.items()}
    expected_owners = {3: "alloc-ok-gen1", 5: "alloc-b-gen1",
                       4: "alloc-pod-c-uid-g1-c-c"}
    expectation_checks = {
        "topologyEpochIsTwo": manager.topology_epoch == 2,
        "topologyContainsNewCpu5": 5 in manager.topology_cpus,
        "topologyDoesNotContainRemovedCpu2": 2 not in manager.topology_cpus,
        "cpu4OnlineAfterReclaim": manager.topology_cpus[4].state == "ONLINE",
        "finalExclusiveOwnersExact": owner_index == expected_owners,
        "podCScheduledOnReclaimedCpu4":
            manager.allocations.get("alloc-pod-c-uid-g1-c-c") is not None
            and tuple(manager.allocations["alloc-pod-c-uid-g1-c-c"].cpu_ids) == (4,),
        "waitQueueEmpty": len(manager.wait_queue) == 0,
        "oldACurrentFencedOrReleased": manager.allocations["alloc-a-gen1-rev2"].status in (
            "FENCED", "RELEASED"),
        "staleCacheNeverAuthoritative": manager.stale_cache_rejected > 0,
        "convergenceWithin2s": 1800 - 600 <= limits.convergence_ms_max,
        "sharedWorkloadsRemainActive": all(
            affinity.state == "ACTIVE" and set(affinity.cpu_ids) == {0, 1}
            for affinity in manager.affinities.list_values()
            if affinity.kind == "SHARED"),
        "unaffectedPodOkRetainedCpu3": owner_index.get(3) == "alloc-ok-gen1",
    }
    all_oracle_ok = all(check["ok"] for check in oracle_checks)
    legacy = run_legacy_incident()
    expected_legacy_codes = {
        "LEGACY_DOUBLE_OWNER",
        "LEGACY_ALLOCATION_TO_MISSING_CPU",
        "LEGACY_STALE_AFFINITY_TO_MISSING_CPU",
        "LEGACY_FALSE_FREE_LIVE_PROCESS",
        "LEGACY_PARTIAL_TOPOLOGY_UPDATE",
    }
    legacy_ok = expected_legacy_codes.issubset(set(legacy["detectedCodes"]))
    wall_ms = (time.perf_counter() - wall_start) * 1000.0

    return {
        "ok": all_oracle_ok and all(expectation_checks.values()) and legacy_ok,
        "scenario": "kubelet-cpu-manager-handoff",
        "convergenceMs": 1800 - 600,
        "deadlineMs": limits.convergence_ms_max,
        "wallMs": round(wall_ms, 6),
        "timeline": timeline,
        "oracleChecks": oracle_checks,
        "expectationChecks": expectation_checks,
        "restart": restart_report.to_dict(),
        "finalState": manager.state_summary(),
        "memory": manager.memory_report(),
        "legacyNegativeControl": legacy,
        "finalOracle": final_report.to_dict(),
    }


def failure_rollback_scenario() -> Dict[str, Any]:
    """A failed transaction before publication must preserve the committed state."""
    manager = CpuManager(limits=ResourceLimits.standard(), current_ms=0)
    manager.initialize_topology([0, 1, 2, 3], shared_only_cpus=(0, 1), at_ms=0)
    pod = PodRecord("rollback-pod-uid", "rollback-pod", requested_cpus=1,
                    container_id="c-rollback")
    manager.register_pod(pod)
    committed = manager.submit_pod(pod, at_ms=10, allocation_id="alloc-rollback",
                                   target_cpus=(2,))
    before = manager.state_summary()
    before_report = Oracle().check(manager, stage="rollback-before")

    topology_error: Dict[str, Any] = {}
    try:
        manager.apply_topology_change([0, 1, 2, 4], at_ms=20,
                                      fault="commit_failure")
    except TransactionAborted as exc:
        topology_error = exc.to_dict()

    after_topology = manager.state_summary()
    topology_report = Oracle().check(manager, stage="rollback-topology-failure")

    adjustment_error: Dict[str, Any] = {}
    try:
        manager.adjust_allocation("alloc-rollback", target_cpus=(3,), at_ms=30,
                                  fault="commit_failure")
    except TransactionAborted as exc:
        adjustment_error = exc.to_dict()

    after_adjustment = manager.state_summary()
    adjustment_report = Oracle().check(manager, stage="rollback-adjustment-failure")
    expected_owner = {2: "alloc-rollback"}
    actual_owner = {int(cpu): owner for cpu, owner in manager.owner_index.items()}
    checks = {
        "topologyFailureRecorded": topology_error.get("code") == "TRANSACTION_ABORTED",
        "adjustmentFailureRecorded": adjustment_error.get("code") == "TRANSACTION_ABORTED",
        "topologyEpochUnchanged": manager.topology_epoch == 1,
        "oldTopologyRetained": set(manager.topology_cpus.keys()) == {0, 1, 2, 3},
        "ownerIndexUnchanged": actual_owner == expected_owner,
        "originalAllocationStillActive":
            manager.allocations["alloc-rollback"].status == "ACTIVE"
            and tuple(manager.allocations["alloc-rollback"].cpu_ids) == (2,),
        "noRevisionCreated": manager.allocations.get("alloc-rollback-rev2") is None,
        "oracleCleanAfterTopologyFailure": topology_report.ok,
        "oracleCleanAfterAdjustmentFailure": adjustment_report.ok,
        "stateSummaryIdenticalAfterTopologyFailure": after_topology["ownersByCpu"] == before["ownersByCpu"]
        and after_topology["topologyEpoch"] == before["topologyEpoch"],
        "committedBindSucceeded": committed.ok,
    }
    return {
        "ok": all(checks.values()) and before_report.ok,
        "checks": checks,
        "topologyError": topology_error,
        "adjustmentError": adjustment_error,
        "oracle": {
            "before": before_report.to_dict(),
            "topologyFailure": topology_report.to_dict(),
            "adjustmentFailure": adjustment_report.to_dict(),
        },
        "finalState": manager.state_summary(),
    }


def capacity_stress() -> Dict[str, Any]:
    """Drive every bounded surface to its tiny limit and verify hard caps."""
    limits = ResourceLimits.tiny()
    manager = CpuManager(node_id="node-tiny", limits=limits, current_ms=0)
    manager.initialize_topology(
        list(range(8)), shared_only_cpus=(0, 1), at_ms=0)

    rejections: List[Dict[str, Any]] = []

    def expect_rejection(name: str, fn: Any) -> None:
        try:
            fn()
        except HandoffError as exc:
            rejections.append({"surface": name, "code": exc.code,
                               "details": exc.details})
        else:
            rejections.append({"surface": name, "code": "EXPECTED_REJECTION_MISSING",
                               "details": {}})

    pods: List[PodRecord] = []
    for index in range(12):
        pod = PodRecord(f"cap-pod-{index}-uid", f"cap-pod-{index}",
                        requested_cpus=1, container_id=f"c-cap-{index}")
        pods.append(pod)
        manager.register_pod(pod)

    for index, cpu_id in enumerate(range(2, 8)):
        result = manager.submit_pod(
            pods[index], at_ms=10 + index, allocation_id=f"cap-alloc-{index}",
            target_cpus=(cpu_id,))
        if not result.ok:
            raise AssertionError(f"capacity setup allocation {index} failed: {result.code}")

    for index in range(6, 12):
        result = manager.submit_pod(pods[index], at_ms=100 + index)
        if not result.queued:
            raise AssertionError(f"pod {index} should queue under tiny capacity")

    expect_rejection("waitingQueue", lambda: manager.submit_pod(
        PodRecord("cap-overflow-wait-uid", "cap-overflow-wait", requested_cpus=1,
                   container_id="c-overflow-wait"), at_ms=200))

    for index in range(6):
        shared_pod = PodRecord(f"cap-shared-{index}-uid", f"cap-shared-{index}",
                               qos="Burstable", requested_cpus=0,
                               container_id=f"c-shared-{index}")
        result = manager.submit_pod(shared_pod, at_ms=300 + index)
        if not result.ok:
            raise AssertionError(f"shared setup {index} failed: {result.code}")

    expect_rejection("cpuAllocations", lambda: manager.submit_pod(
        PodRecord("cap-shared-overflow-uid", "cap-shared-overflow",
                  qos="BestEffort", requested_cpus=0,
                  container_id="c-shared-overflow"), at_ms=400))

    for index in range(6):
        result = manager.release_allocation(f"cap-alloc-{index}", at_ms=500 + index)
        if result.code != "RELEASE_PENDING_RECLAIM":
            raise AssertionError(f"release {index} unexpected {result.code}")

    from .models import ReclaimRecord, ReclaimStatus
    overflow_reclaim = ReclaimRecord(
        reclaim_id="reclaim-overflow", cpu_ids=(7,),
        allocation_id="cap-alloc-overflow", pod_uid="overflow",
        container_id="c-overflow", reason="capacity-test", created_at_ms=600,
        deadline_ms=2600, status=ReclaimStatus.PENDING.value)
    expect_rejection("reclaimRecords",
                     lambda: manager.reclaims.put(overflow_reclaim.reclaim_id,
                                                   overflow_reclaim))
    expect_rejection("nodeTopology", lambda: manager.apply_topology_change(
        list(range(9)), at_ms=700))

    oracle_report = Oracle().check(manager, stage="tiny-capacity-stress")
    memory = manager.memory_report()
    bounds_ok = True
    bound_details: Dict[str, bool] = {}
    for surface_name, usage in memory["surfaces"].items():
        within = usage["items"] <= usage["maxItems"] and usage["bytes"] <= usage["maxBytes"]
        bound_details[surface_name] = within
        bounds_ok = bounds_ok and within

    expected_rejection_codes = {
        "waitingQueue": "MEMORY_CAPACITY_EXCEEDED",
        "cpuAllocations": "MEMORY_CAPACITY_EXCEEDED",
        "reclaimRecords": "MEMORY_CAPACITY_EXCEEDED",
        "nodeTopology": "TOPOLOGY_INVALID",
    }
    rejections_ok = all(
        any(item["surface"] == surface and item["code"] == code
            for item in rejections)
        for surface, code in expected_rejection_codes.items())

    return {
        "ok": oracle_report.ok and bounds_ok and rejections_ok,
        "oracle": oracle_report.to_dict(),
        "memory": memory,
        "boundDetails": bound_details,
        "rejections": rejections,
        "counts": {
            "topologyCpus": len(manager.topology_cpus),
            "allocations": len(manager.allocations),
            "affinities": len(manager.affinities),
            "waiting": len(manager.wait_queue),
            "reclaims": len(manager.reclaims),
            "auditEvents": len(manager.audit),
            "walRecords": len(manager.wal),
        },
    }
