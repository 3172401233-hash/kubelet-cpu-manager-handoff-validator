"""Independent invariant checker for CPU manager handoff state."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence

from .models import AllocationKind, AllocationStatus, AffinityStatus, CpuState


@dataclass
class Violation:
    code: str
    message: str
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


@dataclass
class OracleReport:
    ok: bool
    violations: List[Violation] = field(default_factory=list)
    metrics: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ok": self.ok,
            "violations": [item.to_dict() for item in self.violations],
            "metrics": self.metrics,
        }

    def codes(self) -> List[str]:
        return [item.code for item in self.violations]


class Oracle:
    """Checks authoritative records rather than trusting engine claims."""

    def __init__(self, *, strict_memory: bool = True) -> None:
        self.strict_memory = strict_memory

    def check(self, manager: Any, *, stage: str = "state") -> OracleReport:
        violations: List[Violation] = []
        limits = manager.limits

        def add(code: str, message: str, **details: Any) -> None:
            violations.append(Violation(code, message, details))

        topology = {cpu_id: cpu for cpu_id, cpu in manager.topology_cpus.items()}
        allocations = {item.allocation_id: item for item in manager.allocations.list_values()}
        affinities = {item.key: item for item in manager.affinities.list_values()}

        # Memory ceilings are enforced by containers; Oracle independently
        # verifies the reported accounting and hard limits.
        memory = manager.memory_report()
        for surface_name, usage in memory["surfaces"].items():
            if usage["items"] > usage["maxItems"]:
                add("MEMORY_ITEM_LIMIT_EXCEEDED",
                    f"{surface_name} item count {usage['items']} > {usage['maxItems']}",
                    surface=surface_name, usage=usage)
            if usage["bytes"] > usage["maxBytes"]:
                add("MEMORY_BYTE_LIMIT_EXCEEDED",
                    f"{surface_name} bytes {usage['bytes']} > {usage['maxBytes']}",
                    surface=surface_name, usage=usage)

        # Topology identity and state validity.
        if len(topology) != len(manager.topology_cpus):
            add("TOPOLOGY_DUPLICATE_KEY", "topology map contains duplicate CPU keys")
        for cpu_id, cpu in topology.items():
            if cpu.cpu_id != cpu_id:
                add("TOPOLOGY_KEY_MISMATCH", "topology key/value CPU id mismatch",
                    key=cpu_id, cpuId=cpu.cpu_id)
            if cpu.state not in {state.value for state in CpuState}:
                add("TOPOLOGY_STATE_INVALID", "unknown CPU state",
                    cpuId=cpu_id, state=cpu.state)

        # Allocation-level ownership and existence checks.
        ownership_owners: Dict[int, str] = {}
        for allocation in allocations.values():
            if not allocation.cpu_ids:
                add("ALLOCATION_EMPTY_CPU_SET", "allocation has no CPUs",
                    allocationId=allocation.allocation_id)
            if allocation.kind == AllocationKind.EXCLUSIVE.value:
                terminal_fence = allocation.status in {
                    AllocationStatus.FENCED.value, AllocationStatus.RELEASED.value,
                    AllocationStatus.SUPERSEDED.value}
                for cpu_id in allocation.cpu_ids:
                    cpu = topology.get(cpu_id)
                    if allocation.status in (
                        AllocationStatus.ACTIVE.value,
                        AllocationStatus.RELEASING.value,
                    ):
                        if cpu is None:
                            add("EXCLUSIVE_ALLOCATION_POINTS_TO_MISSING_CPU",
                                "exclusive allocation references absent CPU",
                                allocationId=allocation.allocation_id, cpuId=cpu_id,
                                topologyEpoch=manager.topology_epoch)
                        elif allocation.status == AllocationStatus.ACTIVE.value and cpu.state != CpuState.ONLINE.value:
                            add("ACTIVE_ALLOCATION_ON_NON_ONLINE_CPU",
                                "active allocation references non-online CPU",
                                allocationId=allocation.allocation_id, cpuId=cpu_id,
                                state=cpu.state)
                        elif allocation.status == AllocationStatus.RELEASING.value and cpu.state != CpuState.QUARANTINED.value:
                            add("RELEASING_CPU_NOT_QUARANTINED",
                                "releasing exclusive CPU must be quarantined",
                                allocationId=allocation.allocation_id, cpuId=cpu_id,
                                state=cpu.state)
                        if cpu_id in ownership_owners:
                            add("DOUBLE_EXCLUSIVE_OWNER",
                                "one online CPU has two active exclusive allocations",
                                cpuId=cpu_id,
                                firstOwner=ownership_owners[cpu_id],
                                secondOwner=allocation.allocation_id)
                        else:
                            ownership_owners[cpu_id] = allocation.allocation_id
                    elif terminal_fence and cpu is not None and cpu.state == CpuState.ONLINE.value:
                        # Historical records may mention CPUs; this is only a
                        # problem if a current affinity still treats it active.
                        pass
            elif allocation.kind == AllocationKind.SHARED.value:
                if allocation.status == AllocationStatus.ACTIVE.value:
                    for cpu_id in allocation.cpu_ids:
                        if cpu_id not in topology:
                            add("SHARED_ALLOCATION_MISSING_CPU",
                                "shared allocation references absent CPU",
                                allocationId=allocation.allocation_id, cpuId=cpu_id)

        # Derived owner index must equal active exclusive ownership exactly.
        indexed_owners: Dict[int, str] = {
            int(cpu_id): owner for cpu_id, owner in manager.owner_index.items()
        }
        for cpu_id, owner_id in ownership_owners.items():
            if indexed_owners.get(cpu_id) != owner_id:
                add("OWNER_INDEX_DRIFT", "owner index missing or points elsewhere",
                    cpuId=cpu_id, expectedOwner=owner_id,
                    actualOwner=indexed_owners.get(cpu_id))
        for cpu_id, owner_id in indexed_owners.items():
            if cpu_id not in ownership_owners:
                add("OWNER_INDEX_STALE", "owner index contains CPU without active allocation",
                    cpuId=cpu_id, ownerAllocationId=owner_id)
            elif ownership_owners[cpu_id] != owner_id:
                add("OWNER_INDEX_CONFLICT", "owner index conflict",
                    cpuId=cpu_id, owner=owner_id, expected=ownership_owners[cpu_id])

        # Affinity records must agree with current allocations and topology.
        for affinity in affinities.values():
            if affinity.state == AffinityStatus.ACTIVE.value:
                if affinity.kind == AllocationKind.EXCLUSIVE.value:
                    allocation = allocations.get(affinity.allocation_id or "")
                    if allocation is None:
                        add("AFFINITY_WITHOUT_ALLOCATION",
                            "active affinity has no allocation record",
                            affinityKey=affinity.key, allocationId=affinity.allocation_id)
                    else:
                        if allocation.status != AllocationStatus.ACTIVE.value:
                            add("AFFINITY_ALLOCATION_STATUS_MISMATCH",
                                "active affinity points to non-active allocation",
                                affinityKey=affinity.key,
                                allocationId=allocation.allocation_id,
                                allocationStatus=allocation.status)
                        if tuple(affinity.cpu_ids) != tuple(allocation.cpu_ids):
                            add("AFFINITY_ALLOCATION_CPU_MISMATCH",
                                "affinity and allocation CPU sets differ",
                                affinityKey=affinity.key,
                                affinityCpus=list(affinity.cpu_ids),
                                allocationCpus=list(allocation.cpu_ids))
                        if affinity.pod_uid != allocation.pod_uid or (
                            affinity.container_id != allocation.container_id):
                            add("AFFINITY_IDENTITY_MISMATCH",
                                "affinity and allocation Pod/container identity differ",
                                affinityKey=affinity.key)
                    if affinity.topology_epoch != manager.topology_epoch:
                        add("ACTIVE_AFFINITY_STALE_TOPOLOGY_EPOCH",
                            "active affinity still uses an old topology epoch",
                            affinityKey=affinity.key,
                            affinityTopologyEpoch=affinity.topology_epoch,
                            currentTopologyEpoch=manager.topology_epoch)
                    for cpu_id in affinity.cpu_ids:
                        cpu = topology.get(cpu_id)
                        if cpu is None:
                            add("ACTIVE_AFFINITY_POINTS_TO_MISSING_CPU",
                                "active Pod affinity references a CPU absent from topology",
                                affinityKey=affinity.key, cpuId=cpu_id)
                        elif cpu.state != CpuState.ONLINE.value:
                            add("ACTIVE_AFFINITY_ON_NON_ONLINE_CPU",
                                "active affinity references quarantined/offline CPU",
                                affinityKey=affinity.key, cpuId=cpu_id,
                                state=cpu.state)
                elif affinity.kind == AllocationKind.SHARED.value:
                    if affinity.topology_epoch != manager.topology_epoch:
                        add("SHARED_AFFINITY_STALE_TOPOLOGY_EPOCH",
                            "shared affinity was not refreshed after topology change",
                            affinityKey=affinity.key,
                            affinityTopologyEpoch=affinity.topology_epoch,
                            currentTopologyEpoch=manager.topology_epoch)
                    for cpu_id in affinity.cpu_ids:
                        if cpu_id not in topology:
                            add("SHARED_AFFINITY_MISSING_CPU",
                                "shared affinity references absent CPU",
                                affinityKey=affinity.key, cpuId=cpu_id)

        # Reclaim state must make quarantined CPUs explicit.
        pending_reclaim_cpus: set[int] = set()
        for record in manager.reclaims.list_values():
            if record.status == "PENDING":
                pending_reclaim_cpus.update(record.cpu_ids)
                for cpu_id in record.cpu_ids:
                    cpu = topology.get(cpu_id)
                    if cpu is not None and cpu.state == CpuState.ONLINE.value:
                        add("PENDING_RECLAIM_CPU_NOT_QUARANTINED",
                            "CPU with pending process reclaim remains online allocatable",
                            reclaimId=record.reclaim_id, cpuId=cpu_id)
            if record.status == "COMPLETED" and record.completed_at_ms is None:
                add("COMPLETED_RECLAIM_WITHOUT_TIMESTAMP", "completed reclaim lacks timestamp",
                    reclaimId=record.reclaim_id)
        for cpu_id, cpu in topology.items():
            if cpu.state == CpuState.QUARANTINED.value and cpu_id not in pending_reclaim_cpus:
                add("QUARANTINED_CPU_WITHOUT_RECLAIM",
                    "quarantined CPU has no pending reclaim record",
                    cpuId=cpu_id)

        # Waiting queue bounds are also checked through reported usage.
        for request in manager.wait_queue.list():
            if request.requested_cpus <= 0:
                add("WAIT_REQUEST_INVALID_SIZE", "waiting request has non-positive CPU count",
                    requestId=request.request_id)

        metrics = {
            "exclusiveOwnedCpus": len(ownership_owners),
            "activeExclusiveAllocations": sum(
                1 for item in allocations.values()
                if item.kind == AllocationKind.EXCLUSIVE.value
                and item.status == AllocationStatus.ACTIVE.value),
            "activeAffinities": sum(
                1 for item in affinities.values()
                if item.state == AffinityStatus.ACTIVE.value),
            "waitingRequests": len(manager.wait_queue),
            "topologyCpus": len(topology),
            "accountedBytes": memory["totalAccountedBytes"],
            "violationCount": len(violations),
            "stage": stage,
        }
        return OracleReport(ok=not violations, violations=violations, metrics=metrics)

    def assert_clean(self, manager: Any, *, stage: str = "state") -> OracleReport:
        report = self.check(manager, stage=stage)
        if not report.ok:
            codes = ", ".join(report.codes())
            raise AssertionError(f"CPU handoff invariant violation at {stage}: {codes}")
        return report


def analyze_legacy_records(*, topology_cpu_ids: Sequence[int],
                           allocation_records: Sequence[Dict[str, Any]],
                           affinity_records: Sequence[Dict[str, Any]],
                           process_observations: Sequence[Dict[str, Any]] = (),
                           partial_update: bool = False) -> OracleReport:
    """Analyze the deliberately unsafe negative-control model."""
    violations: List[Violation] = []
    topology = set(int(cpu) for cpu in topology_cpu_ids)
    owners: Dict[int, str] = {}
    for record in allocation_records:
        owner = record.get("allocationId") or record.get("owner") or "unknown"
        status = record.get("status", "ACTIVE")
        for cpu_raw in record.get("cpuIds", []):
            cpu_id = int(cpu_raw)
            if status == "ACTIVE" and cpu_id not in topology:
                violations.append(Violation(
                    "LEGACY_ALLOCATION_TO_MISSING_CPU",
                    "legacy allocator assigned a CPU absent from the new topology",
                    {"allocationId": owner, "cpuId": cpu_id}))
            if status == "ACTIVE":
                if cpu_id in owners and owners[cpu_id] != owner:
                    violations.append(Violation(
                        "LEGACY_DOUBLE_OWNER",
                        "legacy cache produced two active owners for one CPU",
                        {"cpuId": cpu_id, "first": owners[cpu_id], "second": owner}))
                owners[cpu_id] = owner
    for affinity in affinity_records:
        if affinity.get("state", "ACTIVE") != "ACTIVE":
            continue
        for cpu_raw in affinity.get("cpuIds", []):
            cpu_id = int(cpu_raw)
            if cpu_id not in topology:
                violations.append(Violation(
                    "LEGACY_STALE_AFFINITY_TO_MISSING_CPU",
                    "legacy Pod affinity still points to a removed CPU",
                    {"affinityKey": affinity.get("key"), "cpuId": cpu_id}))
    for process in process_observations:
        for cpu_raw in process.get("cpuIds", []):
            cpu_id = int(cpu_raw)
            if cpu_id in owners and owners[cpu_id] != process.get("podUid") and (
                process.get("kind") == "old-exclusive-process"
            ):
                violations.append(Violation(
                    "LEGACY_FALSE_FREE_LIVE_PROCESS",
                    "CPU was marked free while an old process still had affinity",
                    {"cpuId": cpu_id, "pid": process.get("pid"),
                     "ownerRecord": owners[cpu_id]}))
    if partial_update:
        violations.append(Violation(
            "LEGACY_PARTIAL_TOPOLOGY_UPDATE",
            "legacy update published topology but left allocation records partially changed",
            {}))
    return OracleReport(ok=not violations, violations=violations,
                        metrics={"legacyViolationCount": len(violations)})

