"""PyTorch MLP architecture for multi-output runtime performance prediction."""

from __future__ import annotations

from typing import Sequence

import torch
import torch.nn as nn


class SchedulerMLP(nn.Module):
    """Multi-Layer Perceptron predicting log1p-scaled [time_ms, energy_j, network_ms]."""

    def __init__(
        self,
        input_dim: int = 27,
        output_dim: int = 3,
        hidden_dims: Sequence[int] = (128, 128, 64),
        dropout: float = 0.05,
    ) -> None:
        super().__init__()
        layers: list[nn.Module] = []
        in_features = input_dim

        for hidden_dim in hidden_dims:
            layers.append(nn.Linear(in_features, hidden_dim))
            layers.append(nn.LayerNorm(hidden_dim))
            layers.append(nn.ReLU())
            if dropout > 0.0:
                layers.append(nn.Dropout(dropout))
            in_features = hidden_dim

        layers.append(nn.Linear(in_features, output_dim))
        self.network = nn.Sequential(*layers)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.network(x)


class SchedulerMLPExportWrapper(nn.Module):
    """Wraps SchedulerMLP with training-set standardization and expm1 output transform.

    Takes raw 27-dimensional feature vectors and outputs physical units:
    [execution_time_ms, energy_joules, network_overhead_ms].
    """

    def __init__(
        self,
        backbone: SchedulerMLP,
        feature_mean: torch.Tensor,
        feature_std: torch.Tensor,
        log_pred_clamp_max: float = 15.0,
    ) -> None:
        super().__init__()
        self.backbone = backbone
        self.register_buffer("feature_mean", feature_mean.clone().detach())
        self.register_buffer("feature_std", torch.clamp(feature_std.clone().detach(), min=1e-6))
        self.log_pred_clamp_max = log_pred_clamp_max

    def forward(self, raw_features: torch.Tensor) -> torch.Tensor:
        normalized = (raw_features - self.feature_mean) / self.feature_std
        log_preds = self.backbone(normalized)
        clamped = torch.clamp(log_preds, min=0.0, max=self.log_pred_clamp_max)
        return torch.exp(clamped) - 1.0
