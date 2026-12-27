"""Export the trained PyTorch MLP (with embedded standardization) to ONNX format."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import onnx
import torch

MODELS_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(MODELS_ROOT / "dataset"))
sys.path.insert(0, str(MODELS_ROOT / "training"))

from config import ARTIFACTS_DIR, CHECKPOINT_PATH, ONNX_PATH
from feature_schema import FEATURE_NAMES, FEATURE_UNITS, NUM_FEATURES, NUM_TARGETS, TARGET_NAMES
from model import SchedulerMLP, SchedulerMLPExportWrapper


def export_to_onnx(
    checkpoint_path: Path = CHECKPOINT_PATH,
    onnx_path: Path = ONNX_PATH,
    opset_version: int = 17,
) -> Path:
    if not checkpoint_path.exists():
        raise FileNotFoundError(f"Checkpoint not found at {checkpoint_path}. Run train.py first.")

    ckpt = torch.load(checkpoint_path, map_location="cpu", weights_only=False)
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

    dummy_input = torch.zeros((1, NUM_FEATURES), dtype=torch.float32)
    onnx_path.parent.mkdir(parents=True, exist_ok=True)

    export_kwargs = dict(
        args=(dummy_input,),
        f=str(onnx_path),
        export_params=True,
        opset_version=opset_version,
        do_constant_folding=True,
        input_names=["features"],
        output_names=["predictions"],
        dynamic_axes={
            "features": {0: "batch_size"},
            "predictions": {0: "batch_size"},
        },
    )

    # Prefer classic TorchScript exporter for maximum ONNX Runtime compatibility
    try:
        torch.onnx.export(wrapper, **export_kwargs, dynamo=False)
    except TypeError:
        torch.onnx.export(wrapper, **export_kwargs)

    onnx_model = onnx.load(str(onnx_path))
    onnx.checker.check_model(onnx_model)

    schema_artifact = {
        "num_features": NUM_FEATURES,
        "num_targets": NUM_TARGETS,
        "feature_names": FEATURE_NAMES,
        "feature_units": FEATURE_UNITS,
        "target_names": TARGET_NAMES,
        "onnx_opset_version": opset_version,
        "input_name": "features",
        "output_name": "predictions",
        "input_shape": ["batch_size", NUM_FEATURES],
        "output_shape": ["batch_size", NUM_TARGETS],
    }
    (ARTIFACTS_DIR / "feature_schema.json").write_text(
        json.dumps(schema_artifact, indent=2), encoding="utf-8"
    )
    print(f"Exported and verified ONNX model at {onnx_path}")
    return onnx_path


if __name__ == "__main__":
    export_to_onnx()
