"""Canonical 27-feature schema shared across dataset generation, PyTorch training, ONNX export, and Rust inference."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List


NUM_FEATURES: int = 27
NUM_TARGETS: int = 3

FEATURE_NAMES: List[str] = [
    # Workload characteristics (9)
    "task_kind_cpu_bound",
    "task_kind_memory_bound",
    "task_kind_network_bound",
    "task_kind_gpu_bound",
    "workload_size_log1p",
    "memory_required_mb",
    "memory_traffic_bytes_log1p",
    "input_size_bytes_log1p",
    "requires_gpu",
    # Worker hardware profile (10)
    "cpu_cores",
    "memory_mb",
    "memory_bandwidth_gbps",
    "has_gpu",
    "gpu_memory_mb",
    "gpu_compute_units",
    "idle_power_watts",
    "max_power_watts",
    "base_latency_ms",
    "base_bandwidth_mbps",
    # Runtime telemetry (8)
    "cpu_utilization",
    "memory_utilization",
    "memory_bandwidth_utilization",
    "gpu_utilization",
    "network_latency_ms",
    "network_bandwidth_mbps",
    "queue_length",
    "estimated_power_watts",
]

TARGET_NAMES: List[str] = [
    "execution_time_ms",
    "energy_joules",
    "network_overhead_ms",
]

FEATURE_UNITS: Dict[str, str] = {
    "task_kind_cpu_bound": "one-hot (0/1)",
    "task_kind_memory_bound": "one-hot (0/1)",
    "task_kind_network_bound": "one-hot (0/1)",
    "task_kind_gpu_bound": "one-hot (0/1)",
    "workload_size_log1p": "ln(1 + work_units)",
    "memory_required_mb": "MB",
    "memory_traffic_bytes_log1p": "ln(1 + bytes)",
    "input_size_bytes_log1p": "ln(1 + bytes)",
    "requires_gpu": "binary (0/1)",
    "cpu_cores": "count",
    "memory_mb": "MB",
    "memory_bandwidth_gbps": "GB/s",
    "has_gpu": "binary (0/1)",
    "gpu_memory_mb": "MB",
    "gpu_compute_units": "count",
    "idle_power_watts": "W",
    "max_power_watts": "W",
    "base_latency_ms": "ms",
    "base_bandwidth_mbps": "Mbps",
    "cpu_utilization": "ratio [0, 1]",
    "memory_utilization": "ratio [0, 1]",
    "memory_bandwidth_utilization": "ratio [0, 1]",
    "gpu_utilization": "ratio [0, 1]",
    "network_latency_ms": "ms",
    "network_bandwidth_mbps": "Mbps",
    "queue_length": "count",
    "estimated_power_watts": "W",
}

assert len(FEATURE_NAMES) == NUM_FEATURES, f"Expected {NUM_FEATURES} features, got {len(FEATURE_NAMES)}"
assert len(TARGET_NAMES) == NUM_TARGETS, f"Expected {NUM_TARGETS} targets, got {len(TARGET_NAMES)}"


@dataclass(frozen=True)
class FeatureSchemaSummary:
    num_features: int = NUM_FEATURES
    num_targets: int = NUM_TARGETS
    feature_names: tuple[str, ...] = tuple(FEATURE_NAMES)
    target_names: tuple[str, ...] = tuple(TARGET_NAMES)
