"""Verify numerical consistency between PyTorch and ONNX Runtime predictions."""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import onnxruntime as ort
import torch

MODELS_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(MODELS_ROOT / "dataset"))
sys.path.insert(0, str(MODELS_ROOT / "training"))

from config import CHECKPOINT_PATH, DATASET_PATH, ONNX_PATH, TrainingConfig
from feature_schema import NUM_FEATURES, NUM_TARGETS, TARGET_NAMES
from model import SchedulerMLP, SchedulerMLPExportWrapper
from train import load_and_split_dataset


def verify_onnx_consistency(
    rtol: float = 1e-4,
    atol: float = 1e-2,
) -> None:
    if not CHECKPOINT_PATH.exists():
        raise FileNotFoundError(f"Missing checkpoint: {CHECKPOINT_PATH}")
    if not ONNX_PATH.exists():
        raise FileNotFoundError(f"Missing ONNX model: {ONNX_PATH}")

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

    _, _, (X_test, _) = load_and_split_dataset(DATASET_PATH, TrainingConfig())

    with torch.no_grad():
        pt_preds = wrapper(torch.from_numpy(X_test).float()).numpy()

    session = ort.InferenceSession(str(ONNX_PATH), providers=["CPUExecutionProvider"])
    input_name = session.get_inputs()[0].name
    output_name = session.get_outputs()[0].name

    assert session.get_inputs()[0].shape[1] == NUM_FEATURES
    assert session.get_outputs()[0].shape[1] == NUM_TARGETS

    ort_preds = session.run([output_name], {input_name: X_test.astype(np.float32)})[0]

    abs_diff = np.abs(pt_preds - ort_preds)
    max_abs = float(abs_diff.max())
    mean_abs = float(abs_diff.mean())
    rel_diff = abs_diff / np.maximum(np.abs(pt_preds), 1e-6)
    max_rel = float(rel_diff.max())

    print(f"Tested {len(X_test)} held-out samples:")
    print(f"  Max absolute difference : {max_abs:.6f}")
    print(f"  Mean absolute difference: {mean_abs:.6f}")
    print(f"  Max relative difference : {max_rel:.6e}")

    for idx, name in enumerate(TARGET_NAMES):
        col_abs = float(abs_diff[:, idx].max())
        col_rel = float(rel_diff[:, idx].max())
        print(f"  {name:<22} | max_abs={col_abs:.6f} | max_rel={col_rel:.6e}")

    if not np.allclose(pt_preds, ort_preds, rtol=rtol, atol=atol):
        raise AssertionError(
            f"ONNX predictions diverged from PyTorch (max_abs={max_abs}, max_rel={max_rel})"
        )

    # Also verify single-sample inference (batch=1) as Rust controller calls per candidate
    single_pt = pt_preds[:1]
    single_ort = session.run([output_name], {input_name: X_test[:1].astype(np.float32)})[0]
    assert np.allclose(single_pt, single_ort, rtol=rtol, atol=atol)
    print("ONNX Runtime vs PyTorch consistency check PASSED (batch and single-sample).")


if __name__ == "__main__":
    verify_onnx_consistency()
