import unittest

from kubelet_cpu_manager_handoff_validator.acceptance import run_acceptance
from kubelet_cpu_manager_handoff_validator.performance import run_benchmark


class PerformanceAndAcceptanceTest(unittest.TestCase):
    def test_benchmark_model_meets_slo_gates(self) -> None:
        report = run_benchmark(rounds=1, pods=32, work_iterations=2000,
                               primitive_operations=64)
        self.assertTrue(report["ok"], report["model"])
        self.assertGreaterEqual(report["medianThroughputRatio"], 0.85)
        self.assertLessEqual(report["medianP99Ratio"], 1.10)
        self.assertGreater(report["realHotloopOpsPerSecond"], 1000)

    def test_small_acceptance_report_passes_all_checks(self) -> None:
        report = run_acceptance(chaos_seeds=2, chaos_events=30,
                               benchmark_rounds=1, benchmark_pods=32)
        failed = [check for check in report["checks"] if not check["passed"]]
        self.assertTrue(report["passed"], failed)
        self.assertGreaterEqual(report["summary"]["totalChecks"], 30)


if __name__ == "__main__":
    unittest.main()
