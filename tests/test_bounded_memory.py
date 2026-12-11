import unittest

from kubelet_cpu_manager_handoff_validator.bounded import BoundedMap, BoundedQueue, BoundedRing
from kubelet_cpu_manager_handoff_validator.errors import CapacityExceeded
from kubelet_cpu_manager_handoff_validator.scenarios import capacity_stress


class BoundedStorageTest(unittest.TestCase):
    def test_bounded_map_enforces_items_and_bytes(self) -> None:
        store = BoundedMap("test-map", max_items=2, max_bytes=10_000)
        store.put("a", {"value": 1})
        store.put("b", {"value": 2})
        with self.assertRaises(CapacityExceeded):
            store.put("c", {"value": 3})
        self.assertEqual(len(store), 2)
        store.put("a", {"value": 10})
        self.assertEqual(store["a"]["value"], 10)

    def test_bounded_queue_rejects_overflow(self) -> None:
        queue = BoundedQueue("test-queue", max_items=2, max_bytes=1_000_000)
        queue.push({"id": 1})
        queue.push({"id": 2})
        with self.assertRaises(CapacityExceeded):
            queue.push({"id": 3})
        self.assertEqual(queue.pop_left()["id"], 1)

    def test_ring_evicts_oldest_and_stays_bounded(self) -> None:
        ring = BoundedRing("test-ring", max_items=3, max_bytes=1_000_000)
        for index in range(10):
            ring.add({"seq": index})
        self.assertEqual(len(ring), 3)
        self.assertEqual([item["seq"] for item in ring.list()], [7, 8, 9])
        self.assertGreaterEqual(ring.evicted, 7)

    def test_tiny_capacity_stress_passes_all_surfaces(self) -> None:
        report = capacity_stress()
        self.assertTrue(report["ok"], report["oracle"]["violations"])
        for surface, within in report["boundDetails"].items():
            self.assertTrue(within, surface)
        rejection_surfaces = {item["surface"] for item in report["rejections"]}
        self.assertIn("waitingQueue", rejection_surfaces)
        self.assertIn("cpuAllocations", rejection_surfaces)
        self.assertIn("reclaimRecords", rejection_surfaces)
        self.assertIn("nodeTopology", rejection_surfaces)


if __name__ == "__main__":
    unittest.main()
