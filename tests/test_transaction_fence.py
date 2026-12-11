import unittest

from kubelet_cpu_manager_handoff_validator.engine import CpuManager
from kubelet_cpu_manager_handoff_validator.errors import FenceViolation, TransactionAborted
from kubelet_cpu_manager_handoff_validator.limits import ResourceLimits
from kubelet_cpu_manager_handoff_validator.models import (
    PodRecord,
    ProcessInfo,
)
from kubelet_cpu_manager_handoff_validator.oracle import Oracle
from kubelet_cpu_manager_handoff_validator.scenarios import failure_rollback_scenario


class TransactionAndFenceTest(unittest.TestCase):
    def test_failed_transaction_leaves_committed_state_unchanged(self) -> None:
        result = failure_rollback_scenario()
        self.assertTrue(result["ok"], result["checks"])
        self.assertTrue(result["checks"]["oracleCleanAfterTopologyFailure"])
        self.assertTrue(result["checks"]["oracleCleanAfterAdjustmentFailure"])

    def test_old_manager_is_fenced_after_restart(self) -> None:
        manager = CpuManager(limits=ResourceLimits.standard())
        manager.initialize_topology([0, 1, 2], shared_only_cpus=(0, 1))
        pod = PodRecord("fence-uid", "fence", requested_cpus=1,
                        container_id="c-fence")
        manager.register_pod(pod)
        manager.submit_pod(pod, allocation_id="fence-alloc", target_cpus=(2,))

        restarted, report = manager.restart(None, at_ms=1)
        self.assertEqual(report.new_manager_epoch, 2)
        with self.assertRaises(FenceViolation):
            manager.submit_pod(pod, allocation_id="stale-retry")
        with self.assertRaises(FenceViolation):
            manager.apply_topology_change([0, 1, 2])
        self.assertTrue(Oracle().check(restarted).ok)

    def test_live_process_blocks_reclaim_and_queue_reuses_cpu_after_clear(self) -> None:
        manager = CpuManager(limits=ResourceLimits.standard(), current_ms=0)
        manager.initialize_topology([0, 1, 2], shared_only_cpus=(0, 1))
        old_pod = PodRecord("old-uid", "old", requested_cpus=1,
                            container_id="c-old")
        manager.submit_pod(old_pod, at_ms=0, allocation_id="old-alloc",
                           target_cpus=(2,))
        manager.release_allocation("old-alloc", at_ms=10)
        process = ProcessInfo(42, "old-uid", "c-old", (2,), alive=True)

        blocked = manager.complete_reclaim(cpu_id=2, observations=[process], at_ms=20)
        self.assertFalse(blocked.ok)
        self.assertEqual(blocked.code, "PROCESS_STILL_USING_CPU")
        self.assertEqual(manager.topology_cpus[2].state, "QUARANTINED")

        queued_pod = PodRecord("new-uid", "new", requested_cpus=1,
                               container_id="c-new")
        queued = manager.submit_pod(queued_pod, at_ms=30)
        self.assertTrue(queued.queued)

        process.alive = False
        completed = manager.complete_reclaim(
            cpu_id=2, observations=[process], at_ms=40)
        self.assertTrue(completed.ok, completed.code)
        self.assertEqual(len(manager.wait_queue), 0)
        allocation = manager.allocations["alloc-new-uid-g1-c-new"]
        self.assertEqual(tuple(allocation.cpu_ids), (2,))
        self.assertTrue(Oracle().check(manager).ok)

    def test_commit_fault_does_not_create_revision(self) -> None:
        manager = CpuManager()
        manager.initialize_topology([0, 1, 2])
        pod = PodRecord("adjust-uid", "adjust", requested_cpus=1,
                        container_id="c-adjust")
        manager.submit_pod(pod, allocation_id="adjust-alloc", target_cpus=(2,))
        with self.assertRaises(TransactionAborted):
            manager.adjust_allocation("adjust-alloc", target_cpus=(1,),
                                       fault="commit_failure")
        self.assertEqual(manager.topology_epoch, 1)
        self.assertIsNone(manager.allocations.get("adjust-alloc-rev2"))
        self.assertTrue(Oracle().check(manager).ok)


if __name__ == "__main__":
    unittest.main()
