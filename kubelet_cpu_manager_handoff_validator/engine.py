"""Transactional CPU manager handoff runtime.

The engine is a deterministic reference model of a kubelet CPU manager.  Its
authoritative state is published as one critical-section transition.  Stale
in-memory caches and pre-restart lease tokens are fenced by manager/topology/
lease generations; CPU reuse is allowed only after topology and process
reclamation reconciliation.
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .bounded import BoundedMap, BoundedQueue, BoundedRing, estimate_bytes
from .errors import (
    CapacityExceeded,
    ConflictError,
    FenceViolation,
    HandoffError,
    InsufficientCpuCapacity,
    TopologyError,
    TransactionAborted,
)
from .limits import ResourceLimits
from .models import (
    AffinityState,
    AffinityStatus,
    Allocation,
    AllocationKind,
    AllocationStatus,
    AuditEvent,
    CpuState,
    CpuTopology,
    PodRecord,
    PodStatus,
    ReclaimRecord,
    ReclaimStatus,
    StaleCache,
    WaitRequest,
    WalRecord,
    affinity_key,
)


@dataclass
class BindResult:
    ok: bool
    code: str
    message: str = ""
    at_ms: int = 0
    allocation: Optional[Allocation] = None
    affinity: Optional[AffinityState] = None
    queued: bool = False
    wait_request: Optional[WaitRequest] = None
    wait_position: int = 0
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ok": self.ok,
            "code": self.code,
            "message": self.message,
            "atMs": self.at_ms,
            "allocation": self.allocation.to_dict() if self.allocation else None,
            "affinity": self.affinity.to_dict() if self.affinity else None,
            "queued": self.queued,
            "waitRequest": self.wait_request.to_dict() if self.wait_request else None,
            "waitPosition": self.wait_position,
            "details": self.details,
        }


@dataclass
class HandoffResult:
    ok: bool
    code: str
    message: str = ""
    at_ms: int = 0
    transaction_id: str = ""
    allocation: Optional[Allocation] = None
    old_allocation: Optional[Allocation] = None
    affinity: Optional[AffinityState] = None
    reclaim: Optional[ReclaimRecord] = None
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ok": self.ok,
            "code": self.code,
            "message": self.message,
            "atMs": self.at_ms,
            "transactionId": self.transaction_id,
            "allocation": self.allocation.to_dict() if self.allocation else None,
            "oldAllocation": self.old_allocation.to_dict() if self.old_allocation else None,
            "affinity": self.affinity.to_dict() if self.affinity else None,
            "reclaim": self.reclaim.to_dict() if self.reclaim else None,
            "details": self.details,
        }


@dataclass
class TopologyUpdateResult:
    ok: bool
    code: str
    message: str = ""
    at_ms: int = 0
    transaction_id: str = ""
    topology_epoch: int = 0
    cpu_ids: Tuple[int, ...] = ()
    migrated: List[Allocation] = field(default_factory=list)
    fenced: List[Allocation] = field(default_factory=list)
    reclaims: List[ReclaimRecord] = field(default_factory=list)
    shared_affinities_updated: int = 0
    scheduled_requests: List[str] = field(default_factory=list)
    rolled_back: bool = False
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ok": self.ok,
            "code": self.code,
            "message": self.message,
            "atMs": self.at_ms,
            "transactionId": self.transaction_id,
            "topologyEpoch": self.topology_epoch,
            "cpuIds": list(self.cpu_ids),
            "migrated": [item.to_dict() for item in self.migrated],
            "fenced": [item.to_dict() for item in self.fenced],
            "reclaims": [item.to_dict() for item in self.reclaims],
            "sharedAffinitiesUpdated": self.shared_affinities_updated,
            "scheduledRequests": self.scheduled_requests,
            "rolledBack": self.rolled_back,
            "details": self.details,
        }


@dataclass
class RestartReport:
    old_manager_epoch: int
    new_manager_epoch: int
    at_ms: int
    wall_ms: float
    loaded_allocations: int
    recovered_leases: int = 0
    fenced_allocations: int = 0
    quarantined_cpus: List[int] = field(default_factory=list)
    reclaim_records: int = 0
    stale_cache_records_ignored: int = 0
    shared_affinities_refreshed: int = 0
    scheduled_requests: List[str] = field(default_factory=list)
    orphan_cpus: List[int] = field(default_factory=list)
    process_conflicts: List[Dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "oldManagerEpoch": self.old_manager_epoch,
            "newManagerEpoch": self.new_manager_epoch,
            "atMs": self.at_ms,
            "wallMs": round(self.wall_ms, 6),
            "loadedAllocations": self.loaded_allocations,
            "recoveredLeases": self.recovered_leases,
            "fencedAllocations": self.fenced_allocations,
            "quarantinedCpus": self.quarantined_cpus,
            "reclaimRecords": self.reclaim_records,
            "staleCacheRecordsIgnored": self.stale_cache_records_ignored,
            "sharedAffinitiesRefreshed": self.shared_affinities_refreshed,
            "scheduledRequests": self.scheduled_requests,
            "orphanCpus": self.orphan_cpus,
            "processConflicts": self.process_conflicts,
        }


class CpuManager:
    """Authoritative CPU-manager state machine with bounded storage."""

    def __init__(self, node_id: str = "node-cpu-handoff",
                 limits: Optional[ResourceLimits] = None,
                 current_ms: int = 0) -> None:
        self.node_id = node_id
        self.limits = limits or ResourceLimits.standard()
        self._lock = __import__("threading").RLock()
        self._fenced = False
        self.current_ms = int(current_ms)
        self.manager_epoch = 1
        self.topology_epoch = 0
        self._seq = 0
        self._tx_seq = 0

        self.topology_cpus = BoundedMap(
            "node_topology", self.limits.max_topology_cpus,
            self.limits.max_topology_bytes)
        self.allocations = BoundedMap(
            "cpu_allocations", self.limits.max_allocations,
            self.limits.max_allocation_bytes)
        self.affinities = BoundedMap(
            "pod_affinities", self.limits.max_affinities,
            self.limits.max_affinity_bytes)
        self.wait_queue = BoundedQueue(
            "waiting_pod_queue", self.limits.max_waiting_entries,
            self.limits.max_waiting_bytes)
        self.reclaims = BoundedMap(
            "reclaim_records", self.limits.max_reclaims,
            self.limits.max_reclaim_bytes)
        self.owner_index = BoundedMap(
            "exclusive_owner_index", self.limits.max_owner_index_items,
            self.limits.max_owner_index_bytes)
        self.pods = BoundedMap(
            "pod_records", self.limits.max_affinities,
            self.limits.max_affinity_bytes)
        self.audit = BoundedRing(
            "audit_events", self.limits.max_audit_events,
            self.limits.max_audit_bytes)
        self.wal = BoundedRing(
            "wal_records", self.limits.max_wal_records,
            self.limits.max_wal_bytes)
        self.stale_cache_rejected = 0
        self._audit("MANAGER_INITIALIZED", "CPU manager created",
                    {"managerEpoch": self.manager_epoch})

    # ------------------------------------------------------------------
    # Basic plumbing
    # ------------------------------------------------------------------

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _next_tx(self) -> str:
        self._tx_seq += 1
        return f"tx-{self._tx_seq:06d}"

    def _ts(self, at_ms: Optional[int]) -> int:
        return self.current_ms if at_ms is None else int(at_ms)

    def _check_active(self) -> None:
        if self._fenced:
            raise FenceViolation(
                "this CPU manager incarnation was fenced after kubelet restart",
                details={"nodeId": self.node_id,
                         "managerEpoch": self.manager_epoch})

    def tick(self, delta_ms: int) -> None:
        with self._lock:
            self.current_ms += int(delta_ms)

    def _audit(self, code: str, message: str,
               details: Optional[Dict[str, Any]] = None,
               at_ms: Optional[int] = None) -> AuditEvent:
        event = AuditEvent(self._next_seq(), self._ts(at_ms), code, message,
                           details or {})
        self.audit.add(event)
        return event

    def _wal(self, kind: str, payload: Dict[str, Any],
             at_ms: Optional[int] = None) -> WalRecord:
        record = WalRecord(self._next_seq(), self._ts(at_ms), kind, payload)
        self.wal.add(record)
        return record

    def memory_report(self) -> Dict[str, Any]:
        surfaces = {
            "nodeTopology": self.topology_cpus.usage(),
            "cpuAllocations": self.allocations.usage(),
            "podAffinities": self.affinities.usage(),
            "waitingQueue": self.wait_queue.usage(),
            "reclaimRecords": self.reclaims.usage(),
            "ownerIndex": self.owner_index.usage(),
            "podRecords": self.pods.usage(),
            "auditRing": self.audit.usage(),
            "walRing": self.wal.usage(),
        }
        total_bytes = sum(item["bytes"] for item in surfaces.values())
        return {
            "nodeId": self.node_id,
            "managerEpoch": self.manager_epoch,
            "topologyEpoch": self.topology_epoch,
            "surfaces": surfaces,
            "totalAccountedBytes": total_bytes,
            "limits": self.limits.to_dict(),
            "staleCacheRejected": self.stale_cache_rejected,
        }

    def state_summary(self) -> Dict[str, Any]:
        return {
            "managerEpoch": self.manager_epoch,
            "topologyEpoch": self.topology_epoch,
            "cpus": [cpu.to_dict() for _, cpu in self.topology_cpus.items()],
            "ownersByCpu": {str(cpu): owner for cpu, owner in self.owner_index.items()},
            "allocations": [item.to_dict() for item in self.allocations.list_values()],
            "affinities": [item.to_dict() for item in self.affinities.list_values()],
            "waiting": [item.to_dict() for item in self.wait_queue.list()],
            "reclaims": [item.to_dict() for item in self.reclaims.list_values()],
        }

    # ------------------------------------------------------------------
    # Topology and Pod registration
    # ------------------------------------------------------------------

    def initialize_topology(self, cpu_ids: Sequence[int],
                            numa_nodes: Optional[Dict[int, int]] = None,
                            reserved_cpus: Sequence[int] = (),
                            shared_only_cpus: Sequence[int] = (),
                            at_ms: Optional[int] = None) -> Dict[int, CpuTopology]:
        with self._lock:
            self._check_active()
            if self.topology_epoch != 0:
                raise ConflictError("topology already initialized")
            ts = self._ts(at_ms)
            ids = tuple(sorted(set(int(cpu) for cpu in cpu_ids)))
            if len(ids) > self.limits.max_topology_cpus:
                raise TopologyError("topology exceeds CPU count limit")
            reserved = {int(cpu) for cpu in reserved_cpus}
            shared_only = {int(cpu) for cpu in shared_only_cpus}
            for cpu_id in ids:
                cpu = CpuTopology(
                    cpu_id=cpu_id,
                    numa_node=(numa_nodes or {}).get(cpu_id, 0),
                    state=CpuState.ONLINE.value,
                    cpu_epoch=1,
                    reserved=cpu_id in reserved,
                    exclusive_candidate=cpu_id not in shared_only,
                )
                self.topology_cpus.put(cpu_id, cpu)
            self.topology_epoch = 1
            self._wal("TOPOLOGY_INITIALIZED", {"cpuIds": list(ids)}, ts)
            self._audit("TOPOLOGY_INITIALIZED", "Initial CPU topology installed",
                        {"cpuIds": list(ids)}, ts)
            return self.topology_cpus.snapshot()

    def register_pod(self, pod: PodRecord) -> PodRecord:
        with self._lock:
            self._check_active()
            self.pods.put(pod.pod_uid, pod)
            self._audit("POD_REGISTERED", f"Pod {pod.name} registered",
                        pod.to_dict())
            return pod

    def set_pod_status(self, pod_uid: str, status: str,
                       at_ms: Optional[int] = None) -> None:
        with self._lock:
            pod = self.pods.get(pod_uid)
            if pod is None:
                raise KeyError(f"unknown pod {pod_uid}")
            pod.status = status
            self.pods.put(pod_uid, pod)
            self._audit("POD_STATUS_CHANGED", f"Pod {pod.name} status {status}",
                        {"podUid": pod_uid, "status": status}, at_ms)

    # ------------------------------------------------------------------
    # Allocation planning and commits
    # ------------------------------------------------------------------

    def _occupied_cpu_set_locked(self) -> set[int]:
        occupied: set[int] = set()
        for allocation in self.allocations.list_values():
            if allocation.kind == AllocationKind.EXCLUSIVE.value and allocation.status in (
                AllocationStatus.ACTIVE.value,
                AllocationStatus.RELEASING.value,
            ):
                occupied.update(allocation.cpu_ids)
        return occupied

    def _shared_pool_locked(self) -> Tuple[int, ...]:
        quarantined = {
            cpu.cpu_id for _, cpu in self.topology_cpus.items()
            if cpu.state == CpuState.QUARANTINED.value
        }
        return tuple(
            cpu.cpu_id
            for _, cpu in sorted(self.topology_cpus.items(), key=lambda item: item[0])
            if cpu.state == CpuState.ONLINE.value
            and cpu.cpu_id not in self.owner_index
            and cpu.cpu_id not in quarantined
        )

    def _select_cpus_locked(self, requested: int,
                            target: Optional[Sequence[int]] = None) -> Tuple[int, ...]:
        if requested <= 0:
            raise HandoffError("exclusive CPU request must be positive")
        if target is not None:
            selected = tuple(sorted(int(cpu) for cpu in target))
            if len(selected) != requested:
                raise TopologyError(
                    "target CPU count does not match requested count",
                    details={"requested": requested, "target": selected})
            for cpu_id in selected:
                cpu = self.topology_cpus.get(cpu_id)
                if cpu is None:
                    raise TopologyError(
                        f"target CPU {cpu_id} is absent from current topology",
                        code="CPU_NOT_IN_TOPOLOGY",
                        details={"cpuId": cpu_id,
                                 "topologyEpoch": self.topology_epoch})
                if cpu.state != CpuState.ONLINE.value:
                    raise ConflictError(
                        f"target CPU {cpu_id} is {cpu.state}",
                        details={"cpuId": cpu_id, "state": cpu.state})
                if not cpu.exclusive_candidate:
                    raise TopologyError(
                        f"target CPU {cpu_id} is shared-only and cannot host an exclusive lease",
                        code="CPU_NOT_EXCLUSIVE_CANDIDATE",
                        details={"cpuId": cpu_id})
                owner = self.owner_index.get(cpu_id)
                if owner is not None:
                    raise ConflictError(
                        f"target CPU {cpu_id} already owned by {owner}",
                        details={"cpuId": cpu_id, "owner": owner})
            return selected

        occupied = self._occupied_cpu_set_locked()
        candidates = [
            cpu for _, cpu in self.topology_cpus.items()
            if cpu.state == CpuState.ONLINE.value
            and cpu.exclusive_candidate
            and cpu.cpu_id not in occupied
        ]
        candidates.sort(key=lambda cpu: (cpu.numa_node, cpu.cpu_id))
        if len(candidates) < requested:
            raise InsufficientCpuCapacity(
                f"need {requested} exclusive CPUs but only {len(candidates)} available",
                details={"requested": requested, "available": [cpu.cpu_id for cpu in candidates],
                         "topologyEpoch": self.topology_epoch})
        return tuple(cpu.cpu_id for cpu in candidates[:requested])

    def _commit_exclusive_locked(self, pod: PodRecord, *,
                                at_ms: int,
                                allocation_id: Optional[str] = None,
                                cpu_ids: Optional[Sequence[int]] = None,
                                lease_generation: int = 1,
                                source: str = "COMMITTED") -> BindResult:
        key = affinity_key(pod.pod_uid, pod.container_id)
        allocation_id = allocation_id or (
            f"alloc-{pod.pod_uid}-g{pod.generation}-{pod.container_id}")
        existing = self.allocations.get(allocation_id)
        if existing is not None:
            return BindResult(
                ok=True, code="IDEMPOTENT_REPLAY",
                message="allocation record already committed", at_ms=at_ms,
                allocation=existing, affinity=self.affinities.get(key))

        selected = self._select_cpus_locked(pod.requested_cpus, target=cpu_ids)
        allocation = Allocation(
            allocation_id=allocation_id,
            pod_uid=pod.pod_uid,
            pod_name=pod.name,
            pod_generation=pod.generation,
            container_id=pod.container_id,
            cpu_ids=selected,
            kind=AllocationKind.EXCLUSIVE.value,
            status=AllocationStatus.ACTIVE.value,
            manager_epoch=self.manager_epoch,
            topology_epoch=self.topology_epoch,
            allocation_revision=1,
            lease_generation=lease_generation,
            created_at_ms=at_ms,
            updated_at_ms=at_ms,
            source=source,
        )
        affinity = AffinityState(
            key=key,
            pod_uid=pod.pod_uid,
            container_id=pod.container_id,
            cpu_ids=selected,
            kind=AllocationKind.EXCLUSIVE.value,
            allocation_id=allocation_id,
            pod_generation=pod.generation,
            version=1,
            manager_epoch=self.manager_epoch,
            topology_epoch=self.topology_epoch,
            lease_generation=lease_generation,
            state=AffinityStatus.ACTIVE.value,
            updated_at_ms=at_ms,
        )

        inserted_allocation = False
        inserted_affinity = False
        inserted_owner_cpus: List[int] = []
        try:
            self.allocations.put(allocation_id, allocation)
            inserted_allocation = True
            self.affinities.put(key, affinity)
            inserted_affinity = True
            for cpu_id in selected:
                self.owner_index.put(cpu_id, allocation_id)
                inserted_owner_cpus.append(cpu_id)
        except Exception:
            for cpu_id in inserted_owner_cpus:
                if self.owner_index.get(cpu_id) == allocation_id:
                    self.owner_index.remove(cpu_id)
            if inserted_affinity and self.affinities.get(key) is affinity:
                self.affinities.remove(key)
            if inserted_allocation and self.allocations.get(allocation_id) is allocation:
                self.allocations.remove(allocation_id)
            raise

        self._wal("EXCLUSIVE_ALLOCATION_COMMITTED", allocation.to_dict(), at_ms)
        self._audit(
            "EXCLUSIVE_CPU_ALLOCATED",
            f"{pod.name} generation {pod.generation} owns {list(selected)}",
            {"allocationId": allocation_id, "podUid": pod.pod_uid,
             "cpuIds": list(selected), "managerEpoch": self.manager_epoch,
             "topologyEpoch": self.topology_epoch},
            at_ms)
        return BindResult(True, "ALLOCATED", "exclusive CPUs committed",
                          at_ms, allocation, affinity)

    def _bind_shared_locked(self, pod: PodRecord, *, at_ms: int) -> BindResult:
        pool = self._shared_pool_locked()
        if not pool:
            raise InsufficientCpuCapacity(
                "shared CPU pool is empty",
                details={"topologyEpoch": self.topology_epoch})
        key = affinity_key(pod.pod_uid, pod.container_id)
        allocation_id = f"shared-{pod.pod_uid}-g{pod.generation}-{pod.container_id}"
        existing = self.allocations.get(allocation_id)
        if existing is not None:
            return BindResult(True, "IDEMPOTENT_REPLAY", at_ms=at_ms,
                              allocation=existing, affinity=self.affinities.get(key))
        allocation = Allocation(
            allocation_id=allocation_id, pod_uid=pod.pod_uid, pod_name=pod.name,
            pod_generation=pod.generation, container_id=pod.container_id,
            cpu_ids=pool, kind=AllocationKind.SHARED.value,
            status=AllocationStatus.ACTIVE.value,
            manager_epoch=self.manager_epoch, topology_epoch=self.topology_epoch,
            created_at_ms=at_ms, updated_at_ms=at_ms, source="SHARED_POOL")
        affinity = AffinityState(
            key=key, pod_uid=pod.pod_uid, container_id=pod.container_id,
            cpu_ids=pool, kind=AllocationKind.SHARED.value,
            allocation_id=allocation_id, pod_generation=pod.generation,
            manager_epoch=self.manager_epoch, topology_epoch=self.topology_epoch,
            state=AffinityStatus.ACTIVE.value, updated_at_ms=at_ms)
        self.allocations.put(allocation_id, allocation)
        self.affinities.put(key, affinity)
        self._wal("SHARED_AFFINITY_COMMITTED", allocation.to_dict(), at_ms)
        self._audit("SHARED_AFFINITY_BOUND",
                    f"{pod.name} uses shared pool {list(pool)}",
                    {"podUid": pod.pod_uid, "cpuIds": list(pool)}, at_ms)
        return BindResult(True, "SHARED_BOUND", "shared pool affinity committed",
                          at_ms, allocation, affinity)

    def _enqueue_wait_locked(self, pod: PodRecord, at_ms: int) -> WaitRequest:
        for request in self.wait_queue.list():
            if request.key == affinity_key(pod.pod_uid, pod.container_id):
                request.attempts += 1
                self.wait_queue.push(request) if False else None
                return request
        request = WaitRequest(
            request_id=f"wait-{pod.pod_uid}-g{pod.generation}",
            pod_uid=pod.pod_uid, pod_name=pod.name, namespace=pod.namespace,
            container_id=pod.container_id, requested_cpus=max(1, pod.requested_cpus),
            qos=pod.qos, pod_generation=pod.generation,
            enqueued_at_ms=at_ms, deadline_ms=at_ms + self.limits.convergence_ms_max)
        self.wait_queue.push(request)
        self._audit("WAIT_REQUEST_ENQUEUED",
                    f"{pod.name} waiting for exclusive CPUs",
                    request.to_dict(), at_ms)
        return request

    def submit_pod(self, pod: PodRecord, *,
                   at_ms: Optional[int] = None,
                   allocation_id: Optional[str] = None,
                   target_cpus: Optional[Sequence[int]] = None) -> BindResult:
        with self._lock:
            self._check_active()
            ts = self._ts(at_ms)
            if pod.qos.lower() != "guaranteed" or pod.requested_cpus <= 0:
                result = self._bind_shared_locked(pod, at_ms=ts)
                self._refresh_shared_affinities_locked(ts)
                return result
            try:
                result = self._commit_exclusive_locked(
                    pod, at_ms=ts, allocation_id=allocation_id, cpu_ids=target_cpus)
            except InsufficientCpuCapacity:
                request = self._enqueue_wait_locked(pod, ts)
                position = next(
                    index + 1 for index, item in enumerate(self.wait_queue.list())
                    if item.request_id == request.request_id)
                return BindResult(
                    ok=False, code="QUEUED",
                    message="exclusive capacity unavailable; request entered bounded queue",
                    at_ms=ts, queued=True, wait_request=request,
                    wait_position=position)
            self._refresh_shared_affinities_locked(ts)
            self.pump_wait_queue(at_ms=ts)
            return result

    def pump_wait_queue(self, *, at_ms: Optional[int] = None) -> List[str]:
        with self._lock:
            self._check_active()
            ts = self._ts(at_ms)
            scheduled: List[str] = []
            for _ in range(len(self.wait_queue)):
                request = self.wait_queue.pop_left()
                pod = PodRecord(
                    pod_uid=request.pod_uid, name=request.pod_name,
                    namespace=request.namespace, generation=request.pod_generation,
                    qos=request.qos, requested_cpus=request.requested_cpus,
                    container_id=request.container_id, status=PodStatus.PENDING.value)
                try:
                    result = self._commit_exclusive_locked(
                        pod, at_ms=ts,
                        allocation_id=f"alloc-{request.pod_uid}-g{request.pod_generation}-{request.container_id}",
                        source="WAIT_QUEUE")
                except InsufficientCpuCapacity:
                    request.attempts += 1
                    self.wait_queue.push(request)
                    continue
                scheduled.append(request.request_id)
                self._audit("WAIT_REQUEST_SCHEDULED",
                            f"{request.pod_name} scheduled from wait queue",
                            {"requestId": request.request_id,
                             "allocationId": result.allocation.allocation_id}, ts)
            if scheduled:
                self._refresh_shared_affinities_locked(ts)
            return scheduled

    # ------------------------------------------------------------------
    # Shared pool reconciliation
    # ------------------------------------------------------------------

    def _refresh_shared_affinities_locked(self, at_ms: int) -> int:
        has_active_shared = any(
            affinity.kind == AllocationKind.SHARED.value
            and affinity.state == AffinityStatus.ACTIVE.value
            for affinity in self.affinities.list_values())
        if not has_active_shared:
            return 0
        pool = self._shared_pool_locked()
        updated = 0
        for affinity in self.affinities.list_values():
            if affinity.kind != AllocationKind.SHARED.value:
                continue
            if affinity.state != AffinityStatus.ACTIVE.value:
                continue
            affinity.cpu_ids = pool
            affinity.version += 1
            affinity.topology_epoch = self.topology_epoch
            affinity.updated_at_ms = at_ms
            self.affinities.put(affinity.key, affinity)
            if affinity.allocation_id:
                allocation = self.allocations.get(affinity.allocation_id)
                if allocation is not None and allocation.status == AllocationStatus.ACTIVE.value:
                    allocation.cpu_ids = pool
                    allocation.updated_at_ms = at_ms
                    self.allocations.put(allocation.allocation_id, allocation)
            updated += 1
        return updated

    # ------------------------------------------------------------------
    # Dynamic adjustment and reclamation
    # ------------------------------------------------------------------

    def adjust_allocation(self, allocation_id: str, *,
                          target_cpus: Optional[Sequence[int]] = None,
                          requested_cpus: Optional[int] = None,
                          at_ms: Optional[int] = None,
                          fault: Optional[str] = None) -> HandoffResult:
        with self._lock:
            self._check_active()
            ts = self._ts(at_ms)
            old = self.allocations.require(allocation_id)
            if old.kind != AllocationKind.EXCLUSIVE.value:
                raise ConflictError("only exclusive allocations support static adjustment")
            if old.status != AllocationStatus.ACTIVE.value:
                raise ConflictError(f"allocation {allocation_id} is {old.status}")
            key = affinity_key(old.pod_uid, old.container_id)
            old_affinity = self.affinities.require(key)
            count = requested_cpus or len(old.cpu_ids)
            selected = self._select_cpus_locked(count, target=target_cpus)
            if tuple(selected) == tuple(old.cpu_ids):
                return HandoffResult(True, "NOOP_ADJUSTMENT", "binding already matches",
                                     ts, allocation=old, affinity=old_affinity)
            if fault == "commit_failure":
                raise TransactionAborted(
                    "injected adjustment commit failure; no state published",
                    details={"allocationId": allocation_id, "plannedCpus": list(selected)})

            transaction_id = self._next_tx()
            new_revision = old.allocation_revision + 1
            new_id = f"{old.allocation_id}-rev{new_revision}"
            if self.allocations.get(new_id) is not None:
                raise ConflictError(f"duplicate revision {new_id}")
            new_allocation = Allocation(
                allocation_id=new_id, pod_uid=old.pod_uid, pod_name=old.pod_name,
                pod_generation=old.pod_generation, container_id=old.container_id,
                cpu_ids=selected, kind=AllocationKind.EXCLUSIVE.value,
                status=AllocationStatus.ACTIVE.value,
                manager_epoch=self.manager_epoch, topology_epoch=self.topology_epoch,
                allocation_revision=new_revision, lease_generation=1,
                created_at_ms=ts, updated_at_ms=ts, source="DYNAMIC_ADJUSTMENT",
                note=f"adjusted from {list(old.cpu_ids)}")
            new_affinity = AffinityState(
                key=key, pod_uid=old.pod_uid, container_id=old.container_id,
                cpu_ids=selected, kind=AllocationKind.EXCLUSIVE.value,
                allocation_id=new_id, pod_generation=old.pod_generation,
                version=old_affinity.version + 1, manager_epoch=self.manager_epoch,
                topology_epoch=self.topology_epoch, lease_generation=1,
                state=AffinityStatus.ACTIVE.value, updated_at_ms=ts)
            stale_cpus = tuple(cpu_id for cpu_id in old.cpu_ids if cpu_id not in selected)
            reclaim: Optional[ReclaimRecord] = None
            if stale_cpus:
                reclaim = ReclaimRecord(
                    reclaim_id=f"reclaim-{new_id}", cpu_ids=stale_cpus,
                    allocation_id=old.allocation_id, pod_uid=old.pod_uid,
                    container_id=old.container_id,
                    reason="dynamic-adjustment-cpuset-switch", created_at_ms=ts,
                    deadline_ms=ts + self.limits.convergence_ms_max)

            old.status = AllocationStatus.SUPERSEDED.value
            old.updated_at_ms = ts
            old.note = f"superseded by {new_id}"
            self.allocations.put(old.allocation_id, old)
            self._remove_owner_index_locked(old)
            self.allocations.put(new_id, new_allocation)
            self.affinities.put(key, new_affinity)
            for cpu_id in selected:
                self.owner_index.put(cpu_id, new_id)
            if reclaim is not None:
                self.reclaims.put(reclaim.reclaim_id, reclaim)
                for cpu_id in stale_cpus:
                    cpu = self.topology_cpus.get(cpu_id)
                    if cpu is not None and cpu.state == CpuState.ONLINE.value:
                        cpu.state = CpuState.QUARANTINED.value
            self._wal("ADJUSTMENT_COMMITTED", {
                "transactionId": transaction_id, "oldAllocationId": old.allocation_id,
                "newAllocationId": new_id, "oldCpus": list(old.cpu_ids),
                "newCpus": list(selected), "reclaimId": reclaim.reclaim_id if reclaim else None,
            }, ts)
            self._audit("DYNAMIC_ADJUSTMENT_COMMITTED",
                        f"{old.pod_name} moved {list(old.cpu_ids)} -> {list(selected)}",
                        {"transactionId": transaction_id}, ts)
            self._refresh_shared_affinities_locked(ts)
            scheduled = self.pump_wait_queue(at_ms=ts)
            return HandoffResult(
                True, "ADJUSTMENT_COMMITTED", "adjustment published atomically",
                ts, transaction_id, new_allocation, old, new_affinity, reclaim,
                {"scheduledRequests": scheduled})

    def _remove_owner_index_locked(self, allocation: Allocation) -> None:
        for cpu_id in allocation.cpu_ids:
            if self.owner_index.get(cpu_id) == allocation.allocation_id:
                self.owner_index.remove(cpu_id)

    def release_allocation(self, allocation_id: str, *,
                           at_ms: Optional[int] = None,
                           process_confirmed: bool = False,
                           reason: str = "POD_RELEASED") -> HandoffResult:
        with self._lock:
            self._check_active()
            ts = self._ts(at_ms)
            allocation = self.allocations.require(allocation_id)
            if allocation.status in (AllocationStatus.RELEASED.value,
                                    AllocationStatus.FENCED.value):
                return HandoffResult(True, "IDEMPOTENT_RELEASE", "already terminal",
                                     ts, allocation=allocation)
            reclaim = ReclaimRecord(
                reclaim_id=f"reclaim-release-{allocation.allocation_id}",
                cpu_ids=allocation.cpu_ids, allocation_id=allocation.allocation_id,
                pod_uid=allocation.pod_uid, container_id=allocation.container_id,
                reason=reason, created_at_ms=ts,
                deadline_ms=ts + self.limits.convergence_ms_max,
                status=ReclaimStatus.COMPLETED.value if process_confirmed
                else ReclaimStatus.PENDING.value,
                completed_at_ms=ts if process_confirmed else None)
            if process_confirmed:
                self.reclaims.put(reclaim.reclaim_id, reclaim)
                self._finalize_reclaim_locked(reclaim, ts)
                self._refresh_shared_affinities_locked(ts)
                scheduled = self.pump_wait_queue(at_ms=ts)
                return HandoffResult(True, "RELEASED_AND_RECLAIMED",
                                     "CPU ownership released after process confirmation",
                                     ts, allocation=allocation, reclaim=reclaim,
                                     details={"scheduledRequests": scheduled})

            allocation.status = AllocationStatus.RELEASING.value
            allocation.updated_at_ms = ts
            allocation.reclaim_id = reclaim.reclaim_id
            self.allocations.put(allocation.allocation_id, allocation)
            self.reclaims.put(reclaim.reclaim_id, reclaim)
            affinity = self.affinities.get(affinity_key(
                allocation.pod_uid, allocation.container_id))
            if affinity is not None and affinity.allocation_id == allocation.allocation_id:
                affinity.state = AffinityStatus.RELEASING.value
                affinity.updated_at_ms = ts
                self.affinities.put(affinity.key, affinity)
            for cpu_id in allocation.cpu_ids:
                cpu = self.topology_cpus.get(cpu_id)
                if cpu is not None and cpu.state == CpuState.ONLINE.value:
                    cpu.state = CpuState.QUARANTINED.value
            self._audit("RELEASE_PENDING_RECLAIM",
                        f"{allocation.pod_name} release awaits process reclamation",
                        {"allocationId": allocation_id, "cpuIds": list(allocation.cpu_ids)},
                        ts)
            self._refresh_shared_affinities_locked(ts)
            return HandoffResult(True, "RELEASE_PENDING_RECLAIM",
                                 "record released; CPUs quarantined until process confirmation",
                                 ts, allocation=allocation, reclaim=reclaim)

    def _cpu_has_pending_reclaim_locked(self, cpu_id: int,
                                        exclude_reclaim_id: Optional[str] = None) -> bool:
        for record in self.reclaims.list_values():
            if record.reclaim_id == exclude_reclaim_id:
                continue
            if record.status == ReclaimStatus.PENDING.value and cpu_id in record.cpu_ids:
                return True
        return False

    def _finalize_reclaim_locked(self, record: ReclaimRecord, at_ms: int) -> None:
        record.status = ReclaimStatus.COMPLETED.value
        record.completed_at_ms = at_ms
        self.reclaims.put(record.reclaim_id, record)
        allocation = self.allocations.get(record.allocation_id)
        if allocation is not None:
            allocation.status = AllocationStatus.RELEASED.value
            allocation.updated_at_ms = at_ms
            allocation.reclaim_id = record.reclaim_id
            self.allocations.put(allocation.allocation_id, allocation)
            affinity = self.affinities.get(affinity_key(
                allocation.pod_uid, allocation.container_id))
            if affinity is not None and affinity.allocation_id == allocation.allocation_id:
                affinity.state = AffinityStatus.RELEASED.value
                affinity.updated_at_ms = at_ms
                self.affinities.put(affinity.key, affinity)
            self._remove_owner_index_locked(allocation)
        for cpu_id in record.cpu_ids:
            cpu = self.topology_cpus.get(cpu_id)
            if cpu is not None and cpu.state == CpuState.QUARANTINED.value and not (
                self._cpu_has_pending_reclaim_locked(cpu_id, record.reclaim_id)
            ):
                cpu.state = CpuState.ONLINE.value
        self._wal("CPU_RECLAIM_COMPLETED", record.to_dict(), at_ms)
        self._audit("CPU_RECLAIM_COMPLETED",
                    f"CPUs {list(record.cpu_ids)} safely reusable",
                    {"reclaimId": record.reclaim_id, "cpuIds": list(record.cpu_ids)},
                    at_ms)

    def complete_reclaim(self, *, reclaim_id: Optional[str] = None,
                         cpu_id: Optional[int] = None,
                         observations: Optional[Sequence[Any]] = None,
                         at_ms: Optional[int] = None) -> HandoffResult:
        with self._lock:
            self._check_active()
            ts = self._ts(at_ms)
            record: Optional[ReclaimRecord] = None
            if reclaim_id is not None:
                record = self.reclaims.get(reclaim_id)
                if record is None:
                    raise KeyError(f"unknown reclaim {reclaim_id}")
            elif cpu_id is not None:
                for candidate in self.reclaims.list_values():
                    if cpu_id in candidate.cpu_ids and candidate.status == ReclaimStatus.PENDING.value:
                        record = candidate
                        break
                if record is None:
                    raise KeyError(f"no pending reclaim for CPU {cpu_id}")
            else:
                raise HandoffError("reclaim_id or cpu_id is required")

            if record.status == ReclaimStatus.COMPLETED.value:
                return HandoffResult(True, "IDEMPOTENT_RECLAIM", "reclaim already complete",
                                     ts, reclaim=record)
            if observations is not None:
                live_processes = [
                    process for process in observations
                    if getattr(process, "alive", True)
                    and any(cpu_id in getattr(process, "cpu_ids", ())
                            for cpu_id in record.cpu_ids)
                ]
                if live_processes:
                    record.observed_pids = tuple(getattr(process, "pid", -1)
                                                  for process in live_processes)
                    self.reclaims.put(record.reclaim_id, record)
                    return HandoffResult(
                        False, "PROCESS_STILL_USING_CPU",
                        "reclaim blocked because an observed process still has affinity",
                        ts, reclaim=record,
                        details={"pids": list(record.observed_pids)})
            self._finalize_reclaim_locked(record, ts)
            self._refresh_shared_affinities_locked(ts)
            scheduled = self.pump_wait_queue(at_ms=ts)
            return HandoffResult(True, "RECLAIM_COMPLETED",
                                 "process observation clear; CPUs returned to pool",
                                 ts, reclaim=record,
                                 details={"scheduledRequests": scheduled})

    # ------------------------------------------------------------------
    # Atomic topology / Pod adjustment transaction
    # ------------------------------------------------------------------

    def apply_topology_change(self, new_cpu_ids: Sequence[int], *,
                              at_ms: Optional[int] = None,
                              reason: str = "TOPOLOGY_CHANGE",
                              fault: Optional[str] = None) -> TopologyUpdateResult:
        with self._lock:
            self._check_active()
            ts = self._ts(at_ms)
            new_ids = tuple(sorted(set(int(cpu) for cpu in new_cpu_ids)))
            if not new_ids or any(cpu_id < 0 for cpu_id in new_ids):
                raise TopologyError("topology CPU set must be non-negative and non-empty")
            if len(new_ids) > self.limits.max_topology_cpus:
                raise TopologyError("new topology exceeds CPU count memory limit")
            planned_topology_bytes = sum(
                estimate_bytes(CpuTopology(cpu_id=cpu_id)) + estimate_bytes(cpu_id)
                for cpu_id in new_ids)
            if planned_topology_bytes > self.limits.max_topology_bytes:
                raise CapacityExceeded("topology byte budget would be exceeded",
                                        details={"plannedBytes": planned_topology_bytes})

            old_epoch = self.topology_epoch
            new_epoch = old_epoch + 1
            old_cpus = dict(self.topology_cpus.items())
            new_set = set(new_ids)
            removed = tuple(cpu_id for cpu_id in sorted(old_cpus) if cpu_id not in new_set)

            ownership_exclusive = [
                allocation for allocation in self.allocations.list_values()
                if allocation.kind == AllocationKind.EXCLUSIVE.value
                and allocation.status in (
                    AllocationStatus.ACTIVE.value,
                    AllocationStatus.RELEASING.value,
                )
            ]
            affected = [
                allocation for allocation in ownership_exclusive
                if any(cpu_id in removed for cpu_id in allocation.cpu_ids)
            ]

            unavailable: set[int] = set()
            for allocation in ownership_exclusive:
                if allocation in affected:
                    continue
                unavailable.update(cpu_id for cpu_id in allocation.cpu_ids if cpu_id in new_set)
            unavailable.update(
                cpu_id for cpu_id, cpu in old_cpus.items()
                if cpu.state == CpuState.QUARANTINED.value and cpu_id in new_set)

            migration_plans: List[Dict[str, Any]] = []
            fence_plans: List[Allocation] = []
            reclaim_plans: List[ReclaimRecord] = []
            for old in sorted(affected, key=lambda item: item.allocation_id):
                if old.status == AllocationStatus.RELEASING.value:
                    # Its existing reclaim record already tracks process
                    # confirmation.  Topology removal fences the lease and the
                    # absent CPUs can never be allocated again.
                    fence_plans.append(old)
                    continue
                pod = self.pods.get(old.pod_uid)
                terminating = pod is not None and pod.status == PodStatus.TERMINATING.value
                if terminating:
                    fence_plans.append(old)
                    reclaim_plans.append(ReclaimRecord(
                        reclaim_id=f"reclaim-topo-{new_epoch}-{old.allocation_id}",
                        cpu_ids=old.cpu_ids, allocation_id=old.allocation_id,
                        pod_uid=old.pod_uid, container_id=old.container_id,
                        reason=f"topology-epoch-{new_epoch}-removed-cpu",
                        created_at_ms=ts,
                        deadline_ms=ts + self.limits.convergence_ms_max))
                    continue

                needed = len(old.cpu_ids)
                candidates = [
                    cpu_id for cpu_id in new_ids
                    if (old_cpus.get(cpu_id) is None
                        or (old_cpus[cpu_id].state == CpuState.ONLINE.value
                            and old_cpus[cpu_id].exclusive_candidate))
                ]
                candidates = [cpu_id for cpu_id in candidates if cpu_id not in unavailable]
                preferred_numa = old_cpus.get(old.cpu_ids[0])
                preferred_numa_value = preferred_numa.numa_node if preferred_numa else 0
                candidates.sort(key=lambda cpu_id: (
                    0 if self._numa_for_new_cpu(cpu_id, old_cpus) == preferred_numa_value else 1,
                    cpu_id))
                if len(candidates) < needed:
                    raise InsufficientCpuCapacity(
                        "topology change cannot migrate affected exclusive Pod atomically",
                        details={"topologyEpoch": new_epoch,
                                 "allocationId": old.allocation_id,
                                 "needed": needed, "candidates": candidates})
                new_cpus = tuple(candidates[:needed])
                unavailable.update(new_cpus)
                new_revision = old.allocation_revision + 1
                new_id = f"{old.allocation_id}-topo-rev{new_revision}"
                new_allocation = Allocation(
                    allocation_id=new_id, pod_uid=old.pod_uid, pod_name=old.pod_name,
                    pod_generation=old.pod_generation, container_id=old.container_id,
                    cpu_ids=new_cpus, kind=AllocationKind.EXCLUSIVE.value,
                    status=AllocationStatus.ACTIVE.value,
                    manager_epoch=self.manager_epoch, topology_epoch=new_epoch,
                    allocation_revision=new_revision, lease_generation=1,
                    created_at_ms=ts, updated_at_ms=ts, source="TOPOLOGY_TRANSACTION",
                    note=f"migrated from {list(old.cpu_ids)} during topology change")
                old_affinity = self.affinities.get(affinity_key(
                    old.pod_uid, old.container_id))
                new_affinity = AffinityState(
                    key=affinity_key(old.pod_uid, old.container_id),
                    pod_uid=old.pod_uid, container_id=old.container_id,
                    cpu_ids=new_cpus, kind=AllocationKind.EXCLUSIVE.value,
                    allocation_id=new_id, pod_generation=old.pod_generation,
                    version=(old_affinity.version if old_affinity else 1) + 1,
                    manager_epoch=self.manager_epoch, topology_epoch=new_epoch,
                    lease_generation=1, state=AffinityStatus.ACTIVE.value,
                    updated_at_ms=ts)
                stale_cpus = tuple(cpu_id for cpu_id in old.cpu_ids if cpu_id not in new_cpus)
                migration_reclaim = ReclaimRecord(
                    reclaim_id=f"reclaim-topo-{new_epoch}-{new_id}",
                    cpu_ids=stale_cpus, allocation_id=old.allocation_id,
                    pod_uid=old.pod_uid, container_id=old.container_id,
                    reason=f"topology-epoch-{new_epoch}-migration-switch",
                    created_at_ms=ts,
                    deadline_ms=ts + self.limits.convergence_ms_max)
                migration_plans.append({
                    "old": old, "new_allocation": new_allocation,
                    "new_affinity": new_affinity, "reclaim": migration_reclaim,
                })
                reclaim_plans.append(migration_reclaim)

            if fault == "commit_failure":
                raise TransactionAborted(
                    "injected topology commit failure before publication",
                    details={"newTopologyEpoch": new_epoch, "removed": list(removed),
                             "affected": [item.allocation_id for item in affected]})

            transaction_id = self._next_tx()
            self.topology_cpus.clear()
            for cpu_id in new_ids:
                previous = old_cpus.get(cpu_id)
                if previous is not None:
                    cpu = CpuTopology(
                        cpu_id=cpu_id, numa_node=previous.numa_node,
                        state=previous.state, cpu_epoch=previous.cpu_epoch,
                        reserved=previous.reserved,
                        exclusive_candidate=previous.exclusive_candidate)
                else:
                    cpu = CpuTopology(cpu_id=cpu_id, numa_node=0,
                                      state=CpuState.ONLINE.value, cpu_epoch=1)
                self.topology_cpus.put(cpu_id, cpu)
            self.topology_epoch = new_epoch

            for old in fence_plans:
                old.status = AllocationStatus.FENCED.value
                old.topology_epoch = new_epoch
                old.updated_at_ms = ts
                old.note = f"fenced by topology epoch {new_epoch}"
                self.allocations.put(old.allocation_id, old)
                affinity = self.affinities.get(affinity_key(
                    old.pod_uid, old.container_id))
                if affinity is not None and affinity.allocation_id == old.allocation_id:
                    affinity.state = AffinityStatus.FENCED.value
                    affinity.topology_epoch = new_epoch
                    affinity.version += 1
                    affinity.updated_at_ms = ts
                    self.affinities.put(affinity.key, affinity)
                self._remove_owner_index_locked(old)
                for cpu_id in old.cpu_ids:
                    cpu = self.topology_cpus.get(cpu_id)
                    if cpu is not None and cpu.state == CpuState.ONLINE.value:
                        cpu.state = CpuState.QUARANTINED.value

            for plan in migration_plans:
                old = plan["old"]
                new_allocation: Allocation = plan["new_allocation"]
                new_affinity: AffinityState = plan["new_affinity"]
                old.status = AllocationStatus.SUPERSEDED.value
                old.updated_at_ms = ts
                old.note = f"superseded by {new_allocation.allocation_id}"
                self.allocations.put(old.allocation_id, old)
                self._remove_owner_index_locked(old)
                self.allocations.put(new_allocation.allocation_id, new_allocation)
                self.affinities.put(new_affinity.key, new_affinity)
                for cpu_id in new_allocation.cpu_ids:
                    self.owner_index.put(cpu_id, new_allocation.allocation_id)
                for cpu_id in plan["reclaim"].cpu_ids:
                    cpu = self.topology_cpus.get(cpu_id)
                    if cpu is not None and cpu.state == CpuState.ONLINE.value:
                        cpu.state = CpuState.QUARANTINED.value

            for record in reclaim_plans:
                self.reclaims.put(record.reclaim_id, record)

            # A topology revision advances the epoch for every current exclusive
            # binding, including Pods whose CPU set is unaffected.
            for affinity in self.affinities.list_values():
                if (affinity.kind == AllocationKind.EXCLUSIVE.value
                        and affinity.state == AffinityStatus.ACTIVE.value):
                    current_allocation = self.allocations.get(
                        affinity.allocation_id or "")
                    if (current_allocation is not None
                            and current_allocation.status == AllocationStatus.ACTIVE.value):
                        affinity.topology_epoch = new_epoch
                        affinity.updated_at_ms = ts
                        self.affinities.put(affinity.key, affinity)
                        current_allocation.topology_epoch = new_epoch
                        self.allocations.put(current_allocation.allocation_id,
                                             current_allocation)

            self._wal("TOPOLOGY_TRANSACTION_COMMITTED", {
                "transactionId": transaction_id,
                "topologyEpoch": new_epoch, "cpuIds": list(new_ids),
                "removed": list(removed),
                "migrated": [plan["new_allocation"].allocation_id for plan in migration_plans],
                "fenced": [item.allocation_id for item in fence_plans],
            }, ts)
            self._audit("TOPOLOGY_UPDATE_COMMITTED",
                        f"topology epoch {new_epoch} committed atomically",
                        {"transactionId": transaction_id, "removed": list(removed),
                         "migrated": len(migration_plans), "fenced": len(fence_plans)}, ts)
            shared_updated = self._refresh_shared_affinities_locked(ts)
            scheduled = self.pump_wait_queue(at_ms=ts)
            return TopologyUpdateResult(
                ok=True, code="TOPOLOGY_UPDATE_COMMITTED",
                message="topology and affected Pod bindings committed as one result",
                at_ms=ts, transaction_id=transaction_id, topology_epoch=new_epoch,
                cpu_ids=new_ids,
                migrated=[plan["new_allocation"] for plan in migration_plans],
                fenced=fence_plans, reclaims=reclaim_plans,
                shared_affinities_updated=shared_updated,
                scheduled_requests=scheduled)

    @staticmethod
    def _numa_for_new_cpu(cpu_id: int, old_cpus: Dict[int, CpuTopology]) -> int:
        cpu = old_cpus.get(cpu_id)
        return cpu.numa_node if cpu is not None else 0

    # ------------------------------------------------------------------
    # Restart checkpoint and reconciliation
    # ------------------------------------------------------------------

    def export_checkpoint(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "nodeId": self.node_id,
                "currentMs": self.current_ms,
                "managerEpoch": self.manager_epoch,
                "topologyEpoch": self.topology_epoch,
                "seq": self._seq,
                "txSeq": self._tx_seq,
                "topology": [asdict(cpu) for _, cpu in self.topology_cpus.items()],
                "allocations": [asdict(item) for item in self.allocations.list_values()],
                "affinities": [asdict(item) for item in self.affinities.list_values()],
                "waiting": [asdict(item) for item in self.wait_queue.list()],
                "reclaims": [asdict(item) for item in self.reclaims.list_values()],
                "pods": [asdict(item) for _, item in self.pods.items()],
                "ownerIndex": {str(cpu): owner for cpu, owner in self.owner_index.items()},
            }

    def load_checkpoint(self, checkpoint: Dict[str, Any]) -> None:
        with self._lock:
            self.topology_cpus.clear()
            self.allocations.clear() if hasattr(self.allocations, "clear") else None
            self.affinities.clear()
            self.wait_queue.clear()
            self.reclaims.clear()
            self.owner_index.clear()
            self.pods.clear()
            for data in checkpoint.get("topology", []):
                self.topology_cpus.put(data["cpu_id"], CpuTopology(**data))
            for data in checkpoint.get("allocations", []):
                self.allocations.put(data["allocation_id"], Allocation(**data))
            for data in checkpoint.get("affinities", []):
                self.affinities.put(data["key"], AffinityState(**data))
            for data in checkpoint.get("waiting", []):
                self.wait_queue.push(WaitRequest(**data))
            for data in checkpoint.get("reclaims", []):
                self.reclaims.put(data["reclaim_id"], ReclaimRecord(**data))
            for data in checkpoint.get("pods", []):
                self.pods.put(data["pod_uid"], PodRecord(**data))
            for cpu_text, owner in checkpoint.get("ownerIndex", {}).items():
                self.owner_index.put(int(cpu_text), owner)
            self.current_ms = int(checkpoint.get("currentMs", 0))
            self.topology_epoch = int(checkpoint.get("topologyEpoch", 0))
            self._seq = int(checkpoint.get("seq", 0))
            self._tx_seq = int(checkpoint.get("txSeq", 0))

    def restart(self, probe: Any = None, *,
               stale_cache: Optional[StaleCache] = None,
               at_ms: Optional[int] = None,
               start_ms: Optional[int] = None) -> Tuple["CpuManager", RestartReport]:
        with self._lock:
            ts = self._ts(at_ms)
            checkpoint = self.export_checkpoint()
            new_manager = CpuManager(
                node_id=self.node_id, limits=self.limits, current_ms=ts)
            new_manager.manager_epoch = self.manager_epoch + 1
            new_manager.load_checkpoint(checkpoint)
            self._fenced = True
            wall_start = time.perf_counter()
            report = new_manager.reconcile(
                probe, stale_cache=stale_cache, at_ms=ts,
                start_ms=start_ms if start_ms is not None else ts)
            report.old_manager_epoch = self.manager_epoch
            report.new_manager_epoch = new_manager.manager_epoch
            report.wall_ms = (time.perf_counter() - wall_start) * 1000.0
            return new_manager, report

    def reconcile(self, probe: Any = None, *,
                  stale_cache: Optional[StaleCache] = None,
                  at_ms: Optional[int] = None,
                  start_ms: Optional[int] = None) -> RestartReport:
        with self._lock:
            self._check_active()
            ts = self._ts(at_ms)
            start = start_ms if start_ms is not None else ts
            ignored_cache_records = 0
            if stale_cache is not None:
                ignored_cache_records = len(stale_cache.allocations) + len(stale_cache.affinities)
                self.stale_cache_rejected += ignored_cache_records
                self._audit("STALE_CACHE_REJECTED",
                            "pre-restart cache was not used as allocation authority",
                            {"cacheManagerEpoch": stale_cache.manager_epoch,
                             "cacheTopologyEpoch": stale_cache.topology_epoch,
                             "ignoredRecords": ignored_cache_records}, ts)

            loaded_allocations = len(self.allocations)
            quarantined: List[int] = sorted(
                cpu.cpu_id for _, cpu in self.topology_cpus.items()
                if cpu.state == CpuState.QUARANTINED.value)
            fenced_count = 0
            scheduled: List[str] = []

            if probe is not None:
                topology_result = self.apply_topology_change(
                    tuple(probe.cpu_ids), at_ms=ts,
                    reason="KUBELET_RESTART_PROBE_RECONCILIATION")
                fenced_count = len(topology_result.fenced)
                scheduled.extend(topology_result.scheduled_requests)
                quarantined = sorted(set(quarantined) | set(
                    cpu.cpu_id for _, cpu in self.topology_cpus.items()
                    if cpu.state == CpuState.QUARANTINED.value))

            recovered_leases = 0
            for allocation in self.allocations.list_values():
                if allocation.kind != AllocationKind.EXCLUSIVE.value:
                    continue
                if allocation.status != AllocationStatus.ACTIVE.value:
                    continue
                if any(self.topology_cpus.get(cpu_id) is None
                       or self.topology_cpus[cpu_id].state != CpuState.ONLINE.value
                       for cpu_id in allocation.cpu_ids):
                    continue
                allocation.manager_epoch = self.manager_epoch
                allocation.topology_epoch = self.topology_epoch
                allocation.lease_generation += 1
                allocation.lease_token = (
                    f"{allocation.allocation_id}:lease-{allocation.lease_generation}-recovery")
                allocation.updated_at_ms = ts
                self.allocations.put(allocation.allocation_id, allocation)
                affinity = self.affinities.get(affinity_key(
                    allocation.pod_uid, allocation.container_id))
                if affinity is not None and affinity.allocation_id == allocation.allocation_id:
                    affinity.manager_epoch = self.manager_epoch
                    affinity.topology_epoch = self.topology_epoch
                    affinity.lease_generation = allocation.lease_generation
                    affinity.version += 1
                    affinity.updated_at_ms = ts
                    self.affinities.put(affinity.key, affinity)
                recovered_leases += 1
                self._audit("RECOVERED_VALID_LEASE",
                            f"valid lease {allocation.allocation_id} reissued under epoch {self.manager_epoch}",
                            {"allocationId": allocation.allocation_id,
                             "leaseGeneration": allocation.lease_generation}, ts)

            orphan_cpus: List[int] = []
            conflicts: List[Dict[str, Any]] = []
            processes = list(getattr(probe, "processes", []) or [])
            for process in processes:
                if not getattr(process, "alive", True):
                    continue
                shared_affinity = next(
                    (affinity for affinity in self.affinities.list_values()
                     if affinity.kind == AllocationKind.SHARED.value
                     and affinity.pod_uid == process.pod_uid
                     and affinity.container_id == process.container_id
                     and affinity.state == AffinityStatus.ACTIVE.value), None)
                for cpu_id in getattr(process, "cpu_ids", ()):
                    cpu = self.topology_cpus.get(cpu_id)
                    owner = self.owner_index.get(cpu_id)
                    if owner is not None:
                        owner_allocation = self.allocations.get(owner)
                        if owner_allocation is None or (
                            owner_allocation.pod_uid != process.pod_uid
                            or owner_allocation.container_id != process.container_id
                            or cpu_id not in owner_allocation.cpu_ids
                        ):
                            conflicts.append({
                                "cpuId": cpu_id, "pid": process.pid,
                                "observedPodUid": process.pod_uid,
                                "ownerAllocationId": owner,
                            })
                        continue
                    if shared_affinity is not None and cpu_id in shared_affinity.cpu_ids:
                        continue
                    if cpu is None or cpu.state != CpuState.ONLINE.value:
                        continue
                    if self._cpu_has_pending_reclaim_locked(cpu_id):
                        cpu.state = CpuState.QUARANTINED.value
                        continue
                    orphan_cpus.append(cpu_id)
                    cpu.state = CpuState.QUARANTINED.value
                    record = ReclaimRecord(
                        reclaim_id=f"reclaim-orphan-cpu-{cpu_id}-{ts}",
                        cpu_ids=(cpu_id,), allocation_id="UNKNOWN_STALE_OWNER",
                        pod_uid=process.pod_uid, container_id=process.container_id,
                        reason="observed live process without valid exclusive owner",
                        created_at_ms=ts, deadline_ms=ts + self.limits.convergence_ms_max,
                        observed_pids=(process.pid,))
                    self.reclaims.put(record.reclaim_id, record)
                    self._audit("ORPHAN_PROCESS_CPU_QUARANTINED",
                                f"CPU {cpu_id} has live process pid {process.pid}; quarantined",
                                {"cpuId": cpu_id, "pid": process.pid}, ts)

            for record in self.reclaims.list_values():
                if record.status != ReclaimStatus.PENDING.value:
                    continue
                live = [
                    process for process in processes
                    if getattr(process, "alive", True)
                    and any(cpu_id in getattr(process, "cpu_ids", ())
                            for cpu_id in record.cpu_ids)
                ]
                record.observed_pids = tuple(getattr(process, "pid", -1) for process in live)
                self.reclaims.put(record.reclaim_id, record)
                for cpu_id in record.cpu_ids:
                    cpu = self.topology_cpus.get(cpu_id)
                    if cpu is not None and live and cpu.state == CpuState.ONLINE.value:
                        cpu.state = CpuState.QUARANTINED.value

            shared_refreshed = self._refresh_shared_affinities_locked(ts)
            scheduled.extend(self.pump_wait_queue(at_ms=ts))
            quarantined = sorted(set(
                cpu.cpu_id for _, cpu in self.topology_cpus.items()
                if cpu.state == CpuState.QUARANTINED.value))
            return RestartReport(
                old_manager_epoch=0, new_manager_epoch=self.manager_epoch,
                at_ms=ts, wall_ms=0.0, loaded_allocations=loaded_allocations,
                recovered_leases=recovered_leases, fenced_allocations=fenced_count,
                quarantined_cpus=quarantined, reclaim_records=len(self.reclaims),
                stale_cache_records_ignored=ignored_cache_records,
                shared_affinities_refreshed=shared_refreshed,
                scheduled_requests=sorted(set(scheduled)),
                orphan_cpus=sorted(set(orphan_cpus)),
                process_conflicts=conflicts,
            )

    def convergence_ms(self, start_ms: int, end_ms: Optional[int] = None) -> int:
        return int((self.current_ms if end_ms is None else end_ms) - start_ms)
