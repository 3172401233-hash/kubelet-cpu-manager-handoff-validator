"""Real resource and SLO limits for every retained state surface."""

from __future__ import annotations

from dataclasses import asdict, dataclass


SLO_THRESHOLDS = {
    "convergence_ms_max": 2000,
    "throughput_ratio_min": 0.85,
    "p99_ratio_max": 1.10,
    "switch_wall_ms_max": 2000.0,
}


@dataclass(frozen=True)
class ResourceLimits:
    max_topology_cpus: int = 1024
    max_topology_bytes: int = 1_048_576

    max_allocations: int = 4096
    max_allocation_bytes: int = 8_388_608
    max_owner_index_items: int = 1024
    max_owner_index_bytes: int = 262_144

    max_affinities: int = 8192
    max_affinity_bytes: int = 8_388_608

    max_waiting_entries: int = 1024
    max_waiting_bytes: int = 2_097_152

    max_reclaims: int = 2048
    max_reclaim_bytes: int = 2_097_152

    max_audit_events: int = 8192
    max_audit_bytes: int = 8_388_608
    max_wal_records: int = 16384
    max_wal_bytes: int = 16_777_216

    convergence_ms_max: int = SLO_THRESHOLDS["convergence_ms_max"]
    throughput_ratio_min: float = SLO_THRESHOLDS["throughput_ratio_min"]
    p99_ratio_max: float = SLO_THRESHOLDS["p99_ratio_max"]

    @classmethod
    def standard(cls) -> "ResourceLimits":
        return cls()

    @classmethod
    def tiny(cls) -> "ResourceLimits":
        return cls(
            max_topology_cpus=8,
            max_topology_bytes=8192,
            max_allocations=12,
            max_allocation_bytes=32_768,
            max_owner_index_items=8,
            max_owner_index_bytes=4096,
            max_affinities=12,
            max_affinity_bytes=32_768,
            max_waiting_entries=6,
            max_waiting_bytes=8192,
            max_reclaims=6,
            max_reclaim_bytes=16_384,
            max_audit_events=12,
            max_audit_bytes=16_384,
            max_wal_records=24,
            max_wal_bytes=32_768,
        )

    def to_dict(self) -> dict:
        return asdict(self)
