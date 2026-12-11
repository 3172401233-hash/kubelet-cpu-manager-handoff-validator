"""Deliberately unsafe pre-handoff CPU manager negative control."""

from __future__ import annotations

from typing import Any, Dict, List, Sequence

from .oracle import analyze_legacy_records


class UnboundedWaitQueue:
    def __init__(self) -> None:
        self.items: List[Dict[str, Any]] = []

    def push(self, item: Dict[str, Any]) -> None:
        self.items.append(item)


class NaiveCpuManager:
    """Cache-first allocator without generations, transactions or bounds."""

    def __init__(self, cpu_ids: Sequence[int]) -> None:
        self.topology = set(int(cpu) for cpu in cpu_ids)
        self.owners: Dict[int, str] = {}
        self.affinities: Dict[str, List[int]] = {}
        self.allocation_records: List[Dict[str, Any]] = []
        self.affinity_records: List[Dict[str, Any]] = []
        self.wait_queue = UnboundedWaitQueue()
        self.partial_update_seen = False

    def allocate(self, pod_uid: str, cpu_id: int, *,
                 status: str = "ACTIVE") -> Dict[str, Any]:
        allocation_id = f"naive-alloc-{pod_uid}-{len(self.allocation_records) + 1}"
        record = {
            "allocationId": allocation_id,
            "podUid": pod_uid,
            "cpuIds": [int(cpu_id)],
            "status": status,
            "source": "live-cache",
        }
        self.allocation_records.append(record)
        if status == "ACTIVE":
            self.owners[int(cpu_id)] = allocation_id
            self.affinities[pod_uid] = [int(cpu_id)]
            self.affinity_records.append({
                "key": f"{pod_uid}:container",
                "podUid": pod_uid,
                "cpuIds": [int(cpu_id)],
                "state": "ACTIVE",
                "source": "naive-affinity-cache",
            })
        return record

    def allocate_from_stale_cache(self, pod_uid: str, cpu_id: int,
                                  cache: Dict[str, Any]) -> Dict[str, Any]:
        # The unsafe path trusts a snapshot and never fences manager epochs.
        cache["lastUsedCpu"] = cpu_id
        return self.allocate(pod_uid, cpu_id, status="ACTIVE")

    def change_topology_without_reconcile(self, cpu_ids: Sequence[int]) -> None:
        # The topology map is replaced, but ownership and affinity caches are
        # not validated or transactionally updated.
        self.topology = set(int(cpu) for cpu in cpu_ids)

    def mark_cpu_free_without_process_check(self, cpu_id: int) -> None:
        self.owners.pop(int(cpu_id), None)

    def partial_topology_update(self, cpu_ids: Sequence[int]) -> None:
        self.topology = set(int(cpu) for cpu in cpu_ids)
        self.partial_update_seen = True
        # A simulated failure after topology publication but before allocation
        # cleanup leaves the two views divergent.

    def flood_wait_queue(self, count: int) -> int:
        for index in range(count):
            self.wait_queue.push({
                "requestId": f"naive-wait-{index}",
                "podUid": f"flood-pod-{index}",
                "payload": "x" * 256,
            })
        return len(self.wait_queue.items)

    def analyze(self, process_observations: Sequence[Dict[str, Any]] = ()):
        return analyze_legacy_records(
            topology_cpu_ids=sorted(self.topology),
            allocation_records=self.allocation_records,
            affinity_records=self.affinity_records,
            process_observations=process_observations,
            partial_update=self.partial_update_seen,
        )


def run_legacy_incident() -> Dict[str, Any]:
    manager = NaiveCpuManager([0, 1, 2, 3, 4])

    # Original exclusive bindings and an older binding whose release was only
    # recorded in allocation metadata.
    manager.allocate("pod-a-old", 4)
    manager.allocate("pod-a-current", 2)
    manager.allocate("pod-ok", 3)
    manager.mark_cpu_free_without_process_check(4)

    stale_cache = {
        "managerEpoch": 1,
        "topologyEpoch": 1,
        "cpuIds": [0, 1, 2, 3, 4],
        "allocations": manager.allocation_records,
        "affinities": manager.affinity_records,
        "cachedAtMs": 500,
    }

    # Core set changes: CPU 2 disappears and CPU 5 appears.
    manager.change_topology_without_reconcile([0, 1, 3, 4, 5])
    manager.partial_topology_update([0, 1, 3, 4, 5])

    # A restarted-ish allocator grants from the old cache and old affinity.
    manager.allocate_from_stale_cache("pod-b-new", 2, stale_cache)
    manager.affinity_records.append({
        "key": "pod-a-current:container",
        "podUid": "pod-a-current",
        "cpuIds": [2],
        "state": "ACTIVE",
        "source": "stale-affinity-state",
    })

    # CPU 4 was marked free while the old process still has it in affinity;
    # another Pod then receives the same core.
    old_process = [{
        "pid": 1001,
        "podUid": "pod-a-old",
        "kind": "old-exclusive-process",
        "cpuIds": [4],
        "alive": True,
    }]
    manager.allocate("pod-d-reuse", 4)

    flooded = manager.flood_wait_queue(5000)
    report = manager.analyze(old_process)
    return {
        "ok": False,
        "model": "NaiveCpuManager",
        "detectedCodes": sorted(set(report.codes())),
        "violations": [item.to_dict() for item in report.violations],
        "state": {
            "topology": sorted(manager.topology),
            "owners": {str(cpu): owner for cpu, owner in manager.owners.items()},
            "allocationRecordCount": len(manager.allocation_records),
            "affinityRecordCount": len(manager.affinity_records),
            "waitQueueLength": flooded,
            "waitQueueUnbounded": True,
        },
        "report": report.to_dict(),
    }
