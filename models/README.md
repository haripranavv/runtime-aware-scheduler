# Neural Network Prediction Subsystem (`models/`)

This directory contains the PyTorch training pipeline, ONNX export, numerical validation, and synthetic dataset generation for the **Runtime-Aware Multi-Objective Scheduler**.

> **Important Note on Data Source:**  
> All training, validation, and test results reported here are derived from **synthetic data** generated using analytical/heuristic performance models with controlled contention and noise. They do **not** represent real hardware measurements.

---

## Directory Layout

```text
models/
├── artifacts/
│   ├── evaluation_metrics.json   # Held-out synthetic test metrics (MAE, RMSE, R^2)
│   ├── feature_schema.json       # Canonical 27-feature & 3-target schema metadata
│   ├── scheduler_mlp.onnx        # Exported ONNX model (opset 17)
│   ├── scheduler_mlp.pt          # PyTorch checkpoint (backbone + training scaler)
│   └── training_history.json     # Per-epoch train/val loss history
├── dataset/
│   ├── dataset_generation.py     # Reproducible synthetic dataset generator
│   ├── dataset_metadata.json     # Dataset summary statistics (is_synthetic: true)
│   ├── feature_schema.py         # Canonical 27-feature ordering & units
│   └── synthetic_dataset.npz     # Generated 24,000-sample synthetic dataset
├── export/
│   └── export_onnx.py            # Exports PyTorch wrapper to ONNX + validates graph
├── inference/
│   └── inference_test.py         # Validates ONNX Runtime vs PyTorch numerical parity
├── training/
│   ├── config.py                 # Hyperparameters and artifact paths
│   ├── evaluate.py               # Evaluates MAE, RMSE, R^2 per output
│   ├── model.py                  # SchedulerMLP & SchedulerMLPExportWrapper
│   └── train.py                  # Reproducible training & checkpointing
├── requirements.txt              # Python dependencies
└── README.md
```

---

## Canonical 27-Feature Input Schema

The input tensor has shape `[batch_size, 27]` (`float32`, input name `"features"`). Feature ordering is locked across Python (`models/dataset/feature_schema.py`) and Rust (`scheduler_core::scheduler::extract_features`).

| Index | Feature Name | Source | Unit / Transform |
|---:|---|---|---|
| 0 | `task_kind_cpu_bound` | `Workload` | One-hot (`0.0` or `1.0`) |
| 1 | `task_kind_memory_bound` | `Workload` | One-hot (`0.0` or `1.0`) |
| 2 | `task_kind_network_bound` | `Workload` | One-hot (`0.0` or `1.0`) |
| 3 | `task_kind_gpu_bound` | `Workload` | One-hot (`0.0` or `1.0`) |
| 4 | `workload_size_log1p` | `Workload` | `ln(1 + workload_size)` |
| 5 | `memory_required_mb` | `Workload` | MB |
| 6 | `memory_traffic_bytes_log1p` | `Workload` | `ln(1 + memory_traffic_bytes)` |
| 7 | `input_size_bytes_log1p` | `Workload` | `ln(1 + input_size_bytes)` |
| 8 | `requires_gpu` | `Workload` | Binary (`0.0` or `1.0`) |
| 9 | `cpu_cores` | `NodeProfile` | Count |
| 10 | `memory_mb` | `NodeProfile` | MB |
| 11 | `memory_bandwidth_gbps` | `NodeProfile` | GB/s |
| 12 | `has_gpu` | `NodeProfile` | Binary (`0.0` or `1.0`) |
| 13 | `gpu_memory_mb` | `NodeProfile` | MB (`0.0` if `!has_gpu`) |
| 14 | `gpu_compute_units` | `NodeProfile` | Count (`0.0` if `!has_gpu`) |
| 15 | `idle_power_watts` | `NodeProfile` | Watts |
| 16 | `max_power_watts` | `NodeProfile` | Watts |
| 17 | `base_latency_ms` | `NodeProfile` | ms |
| 18 | `base_bandwidth_mbps` | `NodeProfile` | Mbps |
| 19 | `cpu_utilization` | `NodeTelemetry` | Ratio `[0.0, 1.0]` |
| 20 | `memory_utilization` | `NodeTelemetry` | Ratio `[0.0, 1.0]` |
| 21 | `memory_bandwidth_utilization` | `NodeTelemetry` | Ratio `[0.0, 1.0]` |
| 22 | `gpu_utilization` | `NodeTelemetry` | Ratio `[0.0, 1.0]` (`0.0` if `!has_gpu`) |
| 23 | `network_latency_ms` | `NodeTelemetry` | ms |
| 24 | `network_bandwidth_mbps` | `NodeTelemetry` | Mbps |
| 25 | `queue_length` | `NodeTelemetry` | Count |
| 26 | `estimated_power_watts` | `NodeTelemetry` | Watts |

### Output Tensor

Shape `[batch_size, 3]` (`float32`, output name `"predictions"`):
0. `execution_time_ms` (ms)
1. `energy_joules` (Joules)
2. `network_overhead_ms` (ms)

---

## Model Architecture & Training Configuration

- **Input Layer**: 27 raw features standardized using training-split-only `(mean, std)` buffers embedded inside `SchedulerMLPExportWrapper` (preventing data leakage and eliminating scaler duplication in Rust).
- **Hidden Layers**: `Linear(27, 128) -> LayerNorm -> ReLU -> Dropout(0.05) -> Linear(128, 128) -> LayerNorm -> ReLU -> Dropout(0.05) -> Linear(128, 64) -> LayerNorm -> ReLU -> Dropout(0.05)`
- **Output Layer**: `Linear(64, 3)` predicting `log1p(targets)`, followed by `clamp(0.0, 15.0)` and `exp(x) - 1.0` in the exported ONNX graph to return physical units directly.
- **Loss Function**: `SmoothL1Loss(beta=0.1)` on `log1p(targets)`
- **Optimizer**: `AdamW(lr=1e-3, weight_decay=1e-4)` with `ReduceLROnPlateau(factor=0.5, patience=6)`
- **Splits**: 70% train (`16,800`), 15% validation (`3,600`), 15% test (`3,600`), seed `42`, batch size `256`, `60` epochs.

---

## Evaluation Results (Synthetic Held-Out Test Set)

| Target | MAE | RMSE | $R^2$ |
|---|---:|---:|---:|
| `execution_time_ms` | `2318.8208` | `14674.3662` | `0.90544` |
| `energy_joules` | `275.2539` | `1752.6422` | `0.87711` |
| `network_overhead_ms` | `37.4024` | `164.0113` | `0.95854` |

ONNX Runtime vs. PyTorch numerical consistency across 3,600 held-out samples:
- Max relative difference: `3.86e-06` (`execution_time_ms`), `3.85e-06` (`energy_joules`), `2.44e-06` (`network_overhead_ms`).

---

## Rust Integration & Heuristic Fallback

- `scheduler-core` exposes `ObjectivePredictor`, `PredictionOutput`, `extract_features`, and `rank_workers_with_predictor` while preserving `estimate_execution_time`, `rank_workers`, and `select_worker`.
- `controller` loads `models/artifacts/scheduler_mlp.onnx` (or `SCHEDULER_MODEL_PATH`) via `ort` (`OnnxPredictor`).
- If the ONNX model is missing, fails to load, or produces any invalid/non-finite prediction for any candidate, `rank_workers_with_predictor` falls back consistently to heuristic estimates for the entire ranking operation (never mixing ML and heuristic estimates within one ranking).

---

## Limitations of Synthetic Training Data

1. **Heuristic-derived targets**: Synthetic targets are generated from analytical capacity/contention equations plus Gaussian noise rather than real hardware execution traces.
2. **Unmodeled real-world phenomena**: Cache thrashing, NUMA effects, thermal throttling, OS scheduling jitter, and PCIe/DMA transfer overheads are not captured in the synthetic generator.
3. **Domain shift**: When real worker telemetry and execution logs are collected, the model must be retrained or fine-tuned on measured `(workload, profile, telemetry) -> (time, energy, network)` tuples before making production claims.
