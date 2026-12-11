#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

PYTHON="${PYTHON:-python3}"

echo "== Python =="
"$PYTHON" --version

echo "== compileall =="
"$PYTHON" -m compileall -q kubelet_cpu_manager_handoff_validator tests validate.py

echo "== unit tests =="
"$PYTHON" -m unittest discover -s tests -p 'test_*.py' -v

echo "== strict acceptance =="
mkdir -p artifacts
"$PYTHON" -m kubelet_cpu_manager_handoff_validator acceptance \
  --strict \
  --profile standard \
  --chaos-seeds 6 \
  --chaos-events 100 \
  --benchmark-rounds 2 \
  --benchmark-pods 64 \
  --output artifacts/kubelet-cpu-manager-handoff-report.json

echo "== acceptance summary =="
"$PYTHON" - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("artifacts/kubelet-cpu-manager-handoff-report.json").read_text(encoding="utf-8"))
assert report["passed"] is True, report["summary"]
assert report["summary"]["failedChecks"] == 0
print(
    f"acceptance {report['summary']['passedChecks']}/{report['summary']['totalChecks']} checks passed; "
    f"elapsed={report['elapsedMs']}ms"
)
slo = report["slo"]
print(
    "SLO model: throughput_ratio="
    f"{slo['medianThroughputRatio']:.4f} (gate >= {slo['thresholds']['throughputRatioMin']}); "
    f"p99_ratio={slo['medianP99Ratio']:.4f} (gate <= {slo['thresholds']['p99RatioMax']}); "
    f"real_hotloop={slo['realHotloopOpsPerSecond']:.1f} ops/s"
)
chaos = report["chaos"]["summary"]
print(
    f"chaos: seeds={chaos['seeds']} operations={chaos['totalOperations']} "
    f"restarts={chaos['restarts']} rollbacks={chaos['rolledBackFailures']} "
    f"violations={chaos['violationCount']}"
)
memory = report["capacity"]["memory"]["surfaces"]
for name, usage in memory.items():
    assert usage["items"] <= usage["maxItems"], (name, usage)
    assert usage["bytes"] <= usage["maxBytes"], (name, usage)
print("memory: all bounded surfaces within item and byte limits")
PY

echo "ALL CHECKS PASSED"
