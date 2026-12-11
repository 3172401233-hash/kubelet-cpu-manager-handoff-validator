import threading
import unittest

from kubelet_cpu_manager_handoff_validator.chaos import run_chaos_campaign
from kubelet_cpu_manager_handoff_validator.engine import CpuManager
from kubelet_cpu_manager_handoff_validator.limits import ResourceLimits
from kubelet_cpu_manager_handoff_validator.models import PodRecord
from kubelet_cpu_manager_handoff_validator.oracle import Oracle


class ChaosAndConcurrencyTest(unittest.TestCase):
    def test_small_chaos_campaign_has_no_violations(self) -> None:
        report = run_chaos_campaign(seeds=2, events=40)
        self.assertTrue(report["ok"], report["seedResults"])
        self.assertEqual(report["violationCount"], 0)
        self.assertGreaterEqual(report["totalRestarts"], 2)

    def test_concurrent_distinct_target_bindings_are_unique(self) -> None:
        manager = CpuManager(limits=ResourceLimits.standard())
        manager.initialize_topology(range(32), at_ms=0)
        errors: list[BaseException] = []
        barrier = threading.Barrier(16)

        def bind(index: int) -> None:
            try:
                barrier.wait()
                pod = PodRecord(f"thread-pod-{index}-uid", f"thread-pod-{index}",
                                 requested_cpus=1, container_id=f"c-thread-{index}")
                result = manager.submit_pod(
                    pod, at_ms=index, allocation_id=f"thread-alloc-{index}",
                    target_cpus=(index,))
                self.assertTrue(result.ok)
            except BaseException as exc:  # pragma: no cover - reported below
                errors.append(exc)

        threads = [threading.Thread(target=bind, args=(index,)) for index in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        self.assertFalse(errors, errors)
        report = Oracle().check(manager, stage="concurrent-bind")
        self.assertTrue(report.ok, [v.to_dict() for v in report.violations])
        self.assertEqual(len(manager.owner_index), 16)

    def test_concurrent_contention_fills_capacity_and_queues_safely(self) -> None:
        manager = CpuManager(limits=ResourceLimits.standard())
        manager.initialize_topology([0, 1, 2, 3, 4, 5], shared_only_cpus=(0, 1))
        results: list[bool] = []
        lock = threading.Lock()
        barrier = threading.Barrier(24)

        def submit(index: int) -> None:
            barrier.wait()
            pod = PodRecord(f"contend-pod-{index}-uid", f"contend-pod-{index}",
                            requested_cpus=1, container_id=f"c-contend-{index}")
            result = manager.submit_pod(pod, at_ms=index)
            with lock:
                results.append(result.ok)

        threads = [threading.Thread(target=submit, args=(index,)) for index in range(24)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        self.assertEqual(sum(results), 4)
        self.assertEqual(len(manager.wait_queue), 20)
        report = Oracle().check(manager, stage="concurrent-queue")
        self.assertTrue(report.ok, [v.to_dict() for v in report.violations])


if __name__ == "__main__":
    unittest.main()
