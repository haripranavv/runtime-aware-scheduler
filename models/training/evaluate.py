"""Evaluation script reporting MAE, RMSE, and R^2 per output on the held-out test split."""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path
from typing import Dict

import numpy as np
import torch
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

MODELS_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(MODELS_ROOT / "dataset"))
sys.path.insert(0, str(MODELS_ROOT / "training"))

from config import CHECKPOINT_PATH, DATASET_PATH, METRICS_PATH, TrainingConfig
from feature_schema import NUM_FEATURES, NUM_TARGETS, TARGET_NAMES
from model import SchedulerMLP, SchedulerMLPExportWrapper
from train import load_and_split_dataset


def evaluate_model(cfg: TrainingConfig = TrainingConfig()) -> Dict[str, object]:
    if not CHECKPOINT_PATH.exists():
        raise FileNotFoundError(f"Checkpoint not found at {CHECKPOINT_PATH}. Run train.py first.")

    ckpt = torch.load(CHECKPOINT_PATH, map_location="cpu", weights_only=False)
    model_cfg = ckpt["config"]

    backbone = SchedulerMLP(
        input_dim=model_cfg["num_features"],
        output_dim=model_cfg["num_targets"],
        hidden_dims=model_cfg["hidden_dims"],
        dropout=model_cfg["dropout"],
    )
    wrapper = SchedulerMLPExportWrapper(
        backbone=backbone,
        feature_mean=ckpt["feature_mean"],
        feature_std=ckpt["feature_std"],
        log_pred_clamp_max=model_cfg["log_pred_clamp_max"],
    )
    wrapper.load_state_dict(ckpt["wrapper_state_dict"])
    wrapper.eval()

    _, _, (X_test, y_test) = load_and_split_dataset(DATASET_PATH, cfg)
    with torch.no_grad():
        preds = wrapper(torch.from_numpy(X_test).float()).numpy()

    per_target: Dict[str, Dict[str, float]] = {}
    print("\nHeld-Out Test Set Evaluation (SYNTHETIC DATA):")
    print("-" * 68)
    for idx, name in enumerate(TARGET_NAMES):
        y_true = y_test[:, idx]
        y_pred = preds[:, idx]
        mae = float(mean_absolute_error(y_true, y_pred))
        rmse = float(math.sqrt(mean_squared_error(y_true, y_pred)))
        r2 = float(r2_score(y_true, y_pred))
        per_target[name] = {"mae": mae, "rmse": rmse, "r2": r2}
        print(f"  {name:<22} | MAE: {mae:10.4f} | RMSE: {rmse:10.4f} | R2: {r2:.5f}")

    report = {
        "is_synthetic": True,
        "note": "Metrics are evaluated on held-out synthetic test samples, not real hardware measurements.",
        "test_samples": int(len(X_test)),
        "metrics": per_target,
    }
    METRICS_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"\nSaved evaluation report to {METRICS_PATH}")
    return report


if __name__ == "__main__":
    evaluate_model()
