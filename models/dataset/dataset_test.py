"""Verify the synthetic targets against hand-calculated values and the artifacts
against the generator. Run directly: python models/dataset/dataset_test.py"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

import numpy as np
import torch

MODELS_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(MODELS_ROOT / "dataset"))
sys.path.insert(0, str(MODELS_ROOT / "training"))

from config import CHECKPOINT_PATH, DATASET_PATH, TrainingConfig
from dataset_generation import _compute_synthetic_targets, generate_dataset
from feature_schema import FEATURE_NAMES, TARGET_NAMES
from train import load_and_split_dataset


class NoNoise:
    """Stands in for the random generator: every noise factor is its mean."""

    def normal(self, mean: float, _std: float) -> float:
        return mean


def memory_bound_targets(bandwidth_gbps: float, utilization: float, traffic_bytes: float):
    worker = {
        "memory_bandwidth_gbps": bandwidth_gbps,
        "memory_bandwidth_utilization": utilization,
        "cpu_utilization": 1.0,  # no surcharge on the power
        "queue_length": 0.0,  # no queueing penalty
        "network_latency_ms": 2.0,
        "network_bandwidth_mbps": 1000.0,
        "estimated_power_watts": 50.0,
        "max_power_watts": 100.0,
    }
    workload = {
        "task_kind": "MemoryBound",
        "workload_size": 1_000_000.0,
        "memory_traffic_bytes": traffic_bytes,
        "input_size_bytes": 1_000_000.0,
    }
    return _compute_synthetic_targets(NoNoise(), worker, workload)


class DatasetTest(unittest.TestCase):
    def test_memory_bound_time_matches_hand_calculation(self) -> None:
        # Same case as in scheduler-core: 40 GB/s, 20 % in use, leaves 32e9 B/s.
        # 100e6 B / 32e9 B/s = 0.003125 s = 3.125 ms; 50 W * 0.003125 s = 0.15625 J.
        time_ms, energy_j, network_ms = memory_bound_targets(40.0, 0.2, 100e6)
        self.assertAlmostEqual(time_ms, 3.125, places=9)
        self.assertAlmostEqual(energy_j, 0.15625, places=9)
        # Network is in megabits: 8e6 bit / 1000e6 bit/s = 8 ms, plus 2 ms latency.
        self.assertAlmostEqual(network_ms, 10.0, places=9)

        # By definition, 1 GB at 1 GB/s takes one second.
        self.assertAlmostEqual(memory_bound_targets(1.0, 0.0, 1e9)[0], 1000.0, places=9)

    def test_stored_dataset_is_what_the_generator_produces(self) -> None:
        features, targets = generate_dataset()
        with np.load(DATASET_PATH) as stored:
            np.testing.assert_array_equal(stored["X"], features)
            np.testing.assert_array_equal(stored["y"], targets)
            self.assertEqual(stored["feature_names"].tolist(), list(FEATURE_NAMES))
            self.assertEqual(stored["target_names"].tolist(), list(TARGET_NAMES))

    def test_checkpoint_was_trained_on_the_stored_dataset(self) -> None:
        # The scaler alone would not do: correcting a target leaves features as they are.
        checkpoint = torch.load(CHECKPOINT_PATH, map_location="cpu", weights_only=True)
        (x_train, _), _, (x_test, y_test) = load_and_split_dataset(DATASET_PATH, TrainingConfig())
        np.testing.assert_allclose(
            checkpoint["feature_mean"].numpy(), x_train.mean(axis=0), rtol=1e-6
        )

        from model import SchedulerMLP, SchedulerMLPExportWrapper

        cfg = checkpoint["config"]
        wrapper = SchedulerMLPExportWrapper(
            SchedulerMLP(cfg["num_features"], cfg["num_targets"], cfg["hidden_dims"], cfg["dropout"]),
            checkpoint["feature_mean"],
            checkpoint["feature_std"],
            cfg["log_pred_clamp_max"],
        )
        wrapper.load_state_dict(checkpoint["wrapper_state_dict"])
        wrapper.eval()
        with torch.no_grad():
            predicted = wrapper(torch.from_numpy(x_test)).numpy()
        memory_bound = x_test[:, FEATURE_NAMES.index("task_kind_memory_bound")] == 1.0
        ratio = np.median(predicted[memory_bound, 0] / y_test[memory_bound, 0])
        self.assertTrue(0.8 < ratio < 1.25, f"median predicted/target time: {ratio}")


if __name__ == "__main__":
    unittest.main()
