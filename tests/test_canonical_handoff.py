import unittest

from kubelet_cpu_manager_handoff_validator.scenarios import canonical_handoff


class CanonicalHandoffTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.report = canonical_handoff()

    def test_canonical_report_is_fully_successful(self) -> None:
        self.assertTrue(self.report["ok"], self.report["expectationChecks"])
        self.assertTrue(self.report["finalOracle"]["ok"])

    def test_convergence_inside_two_seconds(self) -> None:
        self.assertLessEqual(self.report["convergenceMs"], 2000)
        self.assertLessEqual(self.report["wallMs"], 2000.0)

    def test_final_exclusive_owners_are_exact_and_unique(self) -> None:
        owners = self.report["finalState"]["ownersByCpu"]
        self.assertEqual(owners, {
            "3": "alloc-ok-gen1",
            "5": "alloc-b-gen1",
            "4": "alloc-pod-c-uid-g1-c-c",
        })
        self.assertEqual(len(owners), len(set(owners.values())))

    def test_removed_cpu_is_not_in_topology(self) -> None:
        cpu_ids = {cpu["cpuId"] for cpu in self.report["finalState"]["cpus"]}
        self.assertNotIn(2, cpu_ids)
        self.assertIn(5, cpu_ids)

    def test_stale_cache_was_rejected(self) -> None:
        self.assertGreater(self.report["restart"]["staleCacheRecordsIgnored"], 0)
        self.assertEqual(self.report["restart"]["newManagerEpoch"], 2)

    def test_shared_workloads_remain_active(self) -> None:
        shared = [
            affinity for affinity in self.report["finalState"]["affinities"]
            if affinity["kind"] == "SHARED" and affinity["state"] == "ACTIVE"
        ]
        self.assertGreaterEqual(len(shared), 2)
        for affinity in shared:
            self.assertEqual(set(affinity["cpuIds"]), {0, 1})

    def test_legacy_negative_control_detects_all_failure_classes(self) -> None:
        codes = set(self.report["legacyNegativeControl"]["detectedCodes"])
        for code in {
            "LEGACY_DOUBLE_OWNER",
            "LEGACY_ALLOCATION_TO_MISSING_CPU",
            "LEGACY_STALE_AFFINITY_TO_MISSING_CPU",
            "LEGACY_FALSE_FREE_LIVE_PROCESS",
            "LEGACY_PARTIAL_TOPOLOGY_UPDATE",
        }:
            self.assertIn(code, codes)


if __name__ == "__main__":
    unittest.main()
