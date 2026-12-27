"""Training and model hyperparameters for the scheduler MLP."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


MODELS_ROOT = Path(__file__).resolve().parent.parent
DATASET_PATH = MODELS_ROOT / "dataset" / "synthetic_dataset.npz"
ARTIFACTS_DIR = MODELS_ROOT / "artifacts"
CHECKPOINT_PATH = ARTIFACTS_DIR / "scheduler_mlp.pt"
ONNX_PATH = ARTIFACTS_DIR / "scheduler_mlp.onnx"
METRICS_PATH = ARTIFACTS_DIR / "evaluation_metrics.json"


@dataclass(frozen=True)
class TrainingConfig:
    seed: int = 42
    train_ratio: float = 0.70
    val_ratio: float = 0.15
    test_ratio: float = 0.15
    hidden_dims: tuple[int, ...] = (128, 128, 64)
    dropout: float = 0.05
    batch_size: int = 256
    epochs: int = 60
    learning_rate: float = 1e-3
    weight_decay: float = 1e-4
    lr_scheduler_patience: int = 6
    lr_scheduler_factor: float = 0.5
    early_stopping_patience: int = 12
    log_pred_clamp_max: float = 15.0
