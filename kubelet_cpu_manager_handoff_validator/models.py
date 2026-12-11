"""Domain records for CPU manager handoff validation."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Sequence, Tuple


class CpuState(str, Enum):
    ONLINE = "ONLINE"
    OFFLINE = "OFFLINE"
    QUARANTINED = "QUARANTINED"


class AllocationKind(str, Enum):
    EXCLUSIVE = "EXCLUSIVE"
    SHARED = "SHARED"


class AllocationStatus(str, Enum):
    ACTIVE = "ACTIVE"
    SUPERSEDED = "SUPERSEDED"
    RELEASING = "RELEASING"
    RELEASED = "RELEASED"
    FENCED = "FENCED"


class AffinityStatus(str, Enum):
    ACTIVE = "ACTIVE"
    SUPERSEDED = "SUPERSEDED"
    RELEASING = "RELEASING"
    FENCED = "FENCED"
    RELEASED = "RELEASED"


class PodStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    TERMINATING = "TERMINATING"
    TERMINATED = "TERMINATED"
    FAILED = "FAILED"


class ReclaimStatus(str, Enum):
    PENDING = "PENDING"
    CONFIRMED = "CONFIRMED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


def affinity_key(pod_uid: str, container_id: str) -> str:
    return f"{pod_uid}:{container_id}"


@dataclass
class CpuTopology:
    cpu_id: int
    numa_node: int = 0
    state: str = CpuState.ONLINE.value
    cpu_epoch: int = 1
    reserved: bool = False
    exclusive_candidate: bool = True

    def to_dict(self) -> Dict[str, Any]:
        return {
            "cpuId": self.cpu_id,
            "numaNode": self.numa_node,
            "state": self.state,
            "cpuEpoch": self.cpu_epoch,
            "reserved": self.reserved,
            "exclusiveCandidate": self.exclusive_candidate,
        }


@dataclass
class PodRecord:
    pod_uid: str
    name: str
    namespace: str = "default"
    generation: int = 1
    qos: str = "Guaranteed"
    requested_cpus: int = 1
    container_id: str = ""
    status: str = PodStatus.RUNNING.value
    node_id: str = "node-cpu-handoff"

    def __post_init__(self) -> None:
        if not self.container_id:
            self.container_id = f"container-{self.name}"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "podUid": self.pod_uid,
            "name": self.name,
            "namespace": self.namespace,
            "generation": self.generation,
            "qos": self.qos,
            "requestedCpus": self.requested_cpus,
            "containerId": self.container_id,
            "status": self.status,
            "nodeId": self.node_id,
        }


@dataclass
class Allocation:
    allocation_id: str
    pod_uid: str
    pod_name: str
    pod_generation: int
    container_id: str
    cpu_ids: Tuple[int, ...]
    kind: str = AllocationKind.EXCLUSIVE.value
    status: str = AllocationStatus.ACTIVE.value
    manager_epoch: int = 1
    topology_epoch: int = 1
    allocation_revision: int = 1
    lease_generation: int = 1
    lease_token: str = ""
    created_at_ms: int = 0
    updated_at_ms: int = 0
    source: str = "COMMITTED"
    reclaim_id: Optional[str] = None
    note: str = ""

    def __post_init__(self) -> None:
        self.cpu_ids = tuple(sorted(int(cpu) for cpu in self.cpu_ids))
        if not self.lease_token:
            self.lease_token = f"{self.allocation_id}:lease-{self.lease_generation}"

    @property
    def fence_tuple(self) -> Tuple[Any, ...]:
        return (
            self.manager_epoch,
            self.topology_epoch,
            self.pod_generation,
            self.allocation_revision,
            self.lease_generation,
            self.lease_token,
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "allocationId": self.allocation_id,
            "podUid": self.pod_uid,
            "podName": self.pod_name,
            "podGeneration": self.pod_generation,
            "containerId": self.container_id,
            "cpuIds": list(self.cpu_ids),
            "kind": self.kind,
            "status": self.status,
            "managerEpoch": self.manager_epoch,
            "topologyEpoch": self.topology_epoch,
            "allocationRevision": self.allocation_revision,
            "leaseGeneration": self.lease_generation,
            "leaseToken": self.lease_token,
            "createdAtMs": self.created_at_ms,
            "updatedAtMs": self.updated_at_ms,
            "source": self.source,
            "reclaimId": self.reclaim_id,
            "note": self.note,
        }


@dataclass
class AffinityState:
    key: str
    pod_uid: str
    container_id: str
    cpu_ids: Tuple[int, ...]
    policy: str = "static"
    kind: str = AllocationKind.EXCLUSIVE.value
    allocation_id: Optional[str] = None
    pod_generation: int = 1
    version: int = 1
    manager_epoch: int = 1
    topology_epoch: int = 1
    lease_generation: int = 1
    state: str = AffinityStatus.ACTIVE.value
    updated_at_ms: int = 0

    def __post_init__(self) -> None:
        self.cpu_ids = tuple(sorted(int(cpu) for cpu in self.cpu_ids))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "key": self.key,
            "podUid": self.pod_uid,
            "containerId": self.container_id,
            "cpuIds": list(self.cpu_ids),
            "policy": self.policy,
            "kind": self.kind,
            "allocationId": self.allocation_id,
            "podGeneration": self.pod_generation,
            "version": self.version,
            "managerEpoch": self.manager_epoch,
            "topologyEpoch": self.topology_epoch,
            "leaseGeneration": self.lease_generation,
            "state": self.state,
            "updatedAtMs": self.updated_at_ms,
        }


@dataclass
class WaitRequest:
    request_id: str
    pod_uid: str
    pod_name: str
    container_id: str
    requested_cpus: int
    qos: str = "Guaranteed"
    namespace: str = "default"
    pod_generation: int = 1
    priority: int = 100
    enqueued_at_ms: int = 0
    attempts: int = 0
    deadline_ms: Optional[int] = None

    @property
    def key(self) -> str:
        return affinity_key(self.pod_uid, self.container_id)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "requestId": self.request_id,
            "podUid": self.pod_uid,
            "podName": self.pod_name,
            "namespace": self.namespace,
            "containerId": self.container_id,
            "requestedCpus": self.requested_cpus,
            "qos": self.qos,
            "podGeneration": self.pod_generation,
            "priority": self.priority,
            "enqueuedAtMs": self.enqueued_at_ms,
            "attempts": self.attempts,
            "deadlineMs": self.deadline_ms,
        }


@dataclass
class ReclaimRecord:
    reclaim_id: str
    cpu_ids: Tuple[int, ...]
    allocation_id: str
    pod_uid: str
    container_id: str
    reason: str
    status: str = ReclaimStatus.PENDING.value
    created_at_ms: int = 0
    deadline_ms: int = 0
    observed_pids: Tuple[int, ...] = field(default_factory=tuple)
    completed_at_ms: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "reclaimId": self.reclaim_id,
            "cpuIds": list(self.cpu_ids),
            "allocationId": self.allocation_id,
            "podUid": self.pod_uid,
            "containerId": self.container_id,
            "reason": self.reason,
            "status": self.status,
            "createdAtMs": self.created_at_ms,
            "deadlineMs": self.deadline_ms,
            "observedPids": list(self.observed_pids),
            "completedAtMs": self.completed_at_ms,
        }


@dataclass
class AuditEvent:
    seq: int
    at_ms: int
    code: str
    message: str
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "seq": self.seq,
            "atMs": self.at_ms,
            "code": self.code,
            "message": self.message,
            "details": self.details,
        }


@dataclass
class WalRecord:
    seq: int
    at_ms: int
    kind: str
    payload: Dict[str, Any]
    checksum: str = ""

    def __post_init__(self) -> None:
        if not self.checksum:
            body = json.dumps(
                {"seq": self.seq, "atMs": self.at_ms, "kind": self.kind,
                 "payload": self.payload},
                sort_keys=True, separators=(",", ":"), default=str,
            ).encode("utf-8")
            self.checksum = hashlib.sha256(body).hexdigest()[:16]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "seq": self.seq,
            "atMs": self.at_ms,
            "kind": self.kind,
            "payload": self.payload,
            "checksum": self.checksum,
        }


@dataclass
class ProcessInfo:
    pid: int
    pod_uid: str
    container_id: str
    cpu_ids: Tuple[int, ...]
    process_generation: int = 1
    alive: bool = True

    def to_dict(self) -> Dict[str, Any]:
        return {
            "pid": self.pid,
            "podUid": self.pod_uid,
            "containerId": self.container_id,
            "cpuIds": list(self.cpu_ids),
            "processGeneration": self.process_generation,
            "alive": self.alive,
        }


class NodeProcessTable:
    """Deterministic stand-in for CRI/process affinity observation."""

    def __init__(self) -> None:
        self.processes: Dict[int, ProcessInfo] = {}

    def upsert(self, process: ProcessInfo) -> ProcessInfo:
        self.processes[process.pid] = process
        return process

    def set_affinity(self, pid: int, cpu_ids: Sequence[int]) -> ProcessInfo:
        process = self.processes[pid]
        process.cpu_ids = tuple(sorted(int(cpu) for cpu in cpu_ids))
        return process

    def kill(self, pid: int) -> None:
        if pid in self.processes:
            self.processes[pid].alive = False

    def alive_processes(self) -> List[ProcessInfo]:
        return [process for process in self.processes.values() if process.alive]

    def observations(self) -> List[ProcessInfo]:
        return self.alive_processes()

    def processes_on_cpu(self, cpu_id: int) -> List[ProcessInfo]:
        return [
            process for process in self.alive_processes() if cpu_id in process.cpu_ids
        ]


@dataclass
class TopologyProbeResult:
    cpu_ids: Tuple[int, ...]
    topology_epoch: int
    observed_at_ms: int
    processes: List[ProcessInfo] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "cpuIds": list(self.cpu_ids),
            "topologyEpoch": self.topology_epoch,
            "observedAtMs": self.observed_at_ms,
            "processes": [process.to_dict() for process in self.processes],
        }


@dataclass
class StaleCache:
    """A pre-restart cache snapshot that recovery must not trust."""

    manager_epoch: int
    topology_epoch: int
    cpu_ids: Tuple[int, ...]
    allocations: List[Dict[str, Any]]
    affinities: List[Dict[str, Any]]
    cached_at_ms: int
    source: str = "pre-restart-in-memory-cache"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "managerEpoch": self.manager_epoch,
            "topologyEpoch": self.topology_epoch,
            "cpuIds": list(self.cpu_ids),
            "allocations": self.allocations,
            "affinities": self.affinities,
            "cachedAtMs": self.cached_at_ms,
            "source": self.source,
        }
