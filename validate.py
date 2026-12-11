#!/usr/bin/env python3
"""Root entry point equivalent to ``python -m kubelet_cpu_manager_handoff_validator``."""

from kubelet_cpu_manager_handoff_validator.cli import main


if __name__ == "__main__":
    raise SystemExit(main())
