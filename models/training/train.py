"""Training pipeline for the runtime-aware scheduler PyTorch MLP."""

from __future__ import annotations

import json
import random
import sys
from pathlib import Path
from typing import Dict, Tuple

import numpy as np
import torch
import torch.nn as nn
from sklearn.model_selection import train_test_split
from torch.utils.data import DataLoader, TensorDataset

# Allow imports from models/dataset and models/training
MODELS_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(MODELS_ROOT / "dataset"))
sys.path.insert(0, str(MODELS_ROOT / "training"))

from config import ARTIFACTS_DIR, CHECKPOINT_PATH, DATASET_PATH, TrainingConfig
from feature_schema import NUM_FEATURES, NUM_TARGETS, TARGET_NAMES
from model import SchedulerMLP, SchedulerMLPExportWrapper


def set_seed(seed: int) -> None:
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)


def load_and_split_dataset(
    dataset_path: Path,
    cfg: TrainingConfig,
) -> Tuple[Tuple[np.ndarray, np.ndarray], Tuple[np.ndarray, np.ndarray], Tuple[np.ndarray, np.ndarray]]:
    data = np.load(dataset_path)
    X = data["X"].astype(np.float32)
    y = data["y"].astype(np.float32)

    assert X.shape[1] == NUM_FEATURES, f"Expected {NUM_FEATURES} features, got {X.shape[1]}"
    assert y.shape[1] == NUM_TARGETS, f"Expected {NUM_TARGETS} targets, got {y.shape[1]}"

    # Split into train and temp (val + test)
    val_test_ratio = cfg.val_ratio + cfg.test_ratio
    X_train, X_temp, y_train, y_temp = train_test_split(
        X, y, test_size=val_test_ratio, random_state=cfg.seed, shuffle=True
    )

    test_fraction_of_temp = cfg.test_ratio / val_test_ratio
    X_val, X_test, y_val, y_test = train_test_split(
        X_temp, y_temp, test_size=test_fraction_of_temp, random_state=cfg.seed, shuffle=True
    )

    return (X_train, y_train), (X_val, y_val), (X_test, y_test)


def train_model(cfg: TrainingConfig = TrainingConfig()) -> Dict[str, object]:
    set_seed(cfg.seed)
    device = torch.device("cpu")

    if not DATASET_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found at {DATASET_PATH}. Run models/dataset/dataset_generation.py first."
        )

    (X_train, y_train), (X_val, y_val), (X_test, y_test) = load_and_split_dataset(DATASET_PATH, cfg)

    # Fit standardization strictly on training split to avoid data leakage
    feature_mean = torch.from_numpy(X_train.mean(axis=0)).float()
    feature_std = torch.from_numpy(np.maximum(X_train.std(axis=0), 1e-6)).float()

    def norm_x(arr: np.ndarray) -> torch.Tensor:
        return (torch.from_numpy(arr).float() - feature_mean) / feature_std

    def log_y(arr: np.ndarray) -> torch.Tensor:
        return torch.log1p(torch.from_numpy(arr).float())

    train_ds = TensorDataset(norm_x(X_train), log_y(y_train))
    val_ds = TensorDataset(norm_x(X_val), log_y(y_val))

    train_loader = DataLoader(train_ds, batch_size=cfg.batch_size, shuffle=True)
    val_loader = DataLoader(val_ds, batch_size=cfg.batch_size, shuffle=False)

    model = SchedulerMLP(
        input_dim=NUM_FEATURES,
        output_dim=NUM_TARGETS,
        hidden_dims=cfg.hidden_dims,
        dropout=cfg.dropout,
    ).to(device)

    criterion = nn.SmoothL1Loss(beta=0.1)
    optimizer = torch.optim.AdamW(
        model.parameters(),
        lr=cfg.learning_rate,
        weight_decay=cfg.weight_decay,
    )
    scheduler = torch.optim.lr_scheduler.ReduceLROnPlateau(
        optimizer,
        mode="min",
        factor=cfg.lr_scheduler_factor,
        patience=cfg.lr_scheduler_patience,
    )

    best_val_loss = float("inf")
    best_state = None
    epochs_without_improvement = 0
    history = []

    for epoch in range(1, cfg.epochs + 1):
        model.train()
        train_loss = 0.0
        for bx, by in train_loader:
            bx, by = bx.to(device), by.to(device)
            optimizer.zero_grad()
            preds = model(bx)
            loss = criterion(preds, by)
            loss.backward()
            optimizer.step()
            train_loss += loss.item() * bx.size(0)
        train_loss /= len(train_ds)

        model.eval()
        val_loss = 0.0
        with torch.no_grad():
            for bx, by in val_loader:
                bx, by = bx.to(device), by.to(device)
                preds = model(bx)
                loss = criterion(preds, by)
                val_loss += loss.item() * bx.size(0)
        val_loss /= len(val_ds)

        scheduler.step(val_loss)
        history.append({"epoch": epoch, "train_loss": train_loss, "val_loss": val_loss})

        if val_loss < best_val_loss - 1e-6:
            best_val_loss = val_loss
            best_state = {k: v.cpu().clone() for k, v in model.state_dict().items()}
            epochs_without_improvement = 0
        else:
            epochs_without_improvement += 1

        if epoch % 10 == 0 or epoch == 1:
            print(
                f"Epoch {epoch:02d}/{cfg.epochs} | "
                f"train_loss={train_loss:.5f} | val_loss={val_loss:.5f} | "
                f"lr={optimizer.param_groups[0]['lr']:.2e}"
            )

        if epochs_without_improvement >= cfg.early_stopping_patience:
            print(f"Early stopping triggered at epoch {epoch} (best val_loss={best_val_loss:.5f}).")
            break

    assert best_state is not None
    model.load_state_dict(best_state)

    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    export_wrapper = SchedulerMLPExportWrapper(
        backbone=model,
        feature_mean=feature_mean,
        feature_std=feature_std,
        log_pred_clamp_max=cfg.log_pred_clamp_max,
    )

    checkpoint = {
        "model_state_dict": model.state_dict(),
        "wrapper_state_dict": export_wrapper.state_dict(),
        "feature_mean": feature_mean,
        "feature_std": feature_std,
        "config": {
            "seed": cfg.seed,
            "hidden_dims": list(cfg.hidden_dims),
            "dropout": cfg.dropout,
            "batch_size": cfg.batch_size,
            "epochs": cfg.epochs,
            "learning_rate": cfg.learning_rate,
            "weight_decay": cfg.weight_decay,
            "log_pred_clamp_max": cfg.log_pred_clamp_max,
            "num_features": NUM_FEATURES,
            "num_targets": NUM_TARGETS,
            "target_names": TARGET_NAMES,
        },
        "best_val_loss": best_val_loss,
        "splits": {
            "train_size": int(len(X_train)),
            "val_size": int(len(X_val)),
            "test_size": int(len(X_test)),
        },
        "is_synthetic": True,
    }
    torch.save(checkpoint, CHECKPOINT_PATH)
    (ARTIFACTS_DIR / "training_history.json").write_text(
        json.dumps(history, indent=2), encoding="utf-8"
    )
    print(f"Saved checkpoint to {CHECKPOINT_PATH}")
    return checkpoint


if __name__ == "__main__":
    train_model()
