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
│   ├── dataset_test.py           # Hand-calculated targets; data and checkpoint match the generator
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
├── requirements.lock             # Exact versions with hashes
├── requirements.txt              # Python dependencies and their lowest versions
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
| `execution_time_ms` | `128.4780` | `854.7305` | `0.80777` |
| `energy_joules` | `12.3163` | `57.3570` | `0.87004` |
| `network_overhead_ms` | `29.6637` | `118.2171` | `0.97846` |

ONNX Runtime vs. PyTorch numerical consistency across 3,600 held-out samples:
- Max relative difference: `2.91e-06` (`execution_time_ms`), `2.37e-06` (`energy_joules`), `2.38e-06` (`network_overhead_ms`).

These values follow the correction of a unit error that made memory-bound times and energies 1,000 times too high (see [the Phase 3 documentation](../docs/phase3-adaptive-scheduling.md#memory-bandwidth-correction)). Execution time by task kind, before and after, each against its own test targets:

| Task kind | Median relative error | $R^2$ |
|---|---:|---:|
| CPU-bound | 6.8 % → 8.0 % | 0.896 → 0.756 |
| Memory-bound | 8.0 % → 6.6 % | 0.877 → 0.945 |
| Network-bound | 5.3 % → 5.2 % | 0.969 → 0.964 |
| GPU-bound | 5.2 % → 5.6 % | 0.963 → 0.969 |

- The overall $R^2$ of execution time fell from 0.905 because the inflated memory-bound rows used to dominate it. Now 1 % of the test rows cause 95 % of the squared error. The largest are CPU-bound tasks on small, almost saturated workers, whose times of 20 to 40 s the model underestimates by up to a factor of 4.
- The CPU-bound rows are identical before and after, so their decline comes from training again, not from the data. Repeating the unchanged training with six initial seeds gave an $R^2$ of 0.84 to 0.90 on the old data and 0.79 to 0.86 on the new: mostly chance, possibly with a small real decline.
- The plain heuristic still reaches a higher overall $R^2$ (0.999), because the targets come from nearly the same formulas. For memory-bound tasks the model is closer (6.6 % against 38.8 % median error), only because the heuristic lacks the queueing penalty assumed by the generator. Neither says anything about real hardware.

To reproduce all artifacts, run from `models/`: `dataset/dataset_generation.py`, `training/train.py`, `training/evaluate.py`, `export/export_onnx.py`, then the checks `inference/inference_test.py` and `dataset/dataset_test.py`.

---

## Choice of Predictor

The controller uses its heuristic by default. `SCHEDULER_PREDICTOR=onnx` selects this model.

- Synthetic evaluation does not establish how accurate either is on real hardware. The targets come from nearly the same formulas as the heuristic.
- The model ranks memory-bound and GPU-bound tasks better only if the queueing penalty assumed by the generator is real, which has not been measured. For CPU-bound tasks, the only kind that is offloaded, it is not better.
- The model should become the default only after it was trained and evaluated on measured executions.

---

## Python Environment

Verified with Python 3.12 on Windows x64 and the versions in `requirements.lock`:

```bash
pip install --require-hashes -r requirements.lock
```

`requirements.txt` states the lowest acceptable versions. Those of `torch`, `onnx` and `scikit-learn` exclude releases with known vulnerabilities; the lowest versions themselves were not tested. Checkpoints are loaded with `weights_only=True`, which refuses pickled objects other than plain data and tensors.

---

## Rust Integration & Heuristic Fallback

- `scheduler-core` exposes `ObjectivePredictor`, `PredictionOutput`, `extract_features`, and `rank_workers_with_predictor` while preserving `estimate_execution_time`, `rank_workers`, and `select_worker`.
- With `SCHEDULER_PREDICTOR=onnx`, `controller` loads `models/artifacts/scheduler_mlp.onnx` (or `SCHEDULER_MODEL_PATH`) via `ort` (`OnnxPredictor`).
- If the ONNX model is missing, fails to load, or produces any invalid/non-finite prediction for any candidate, `rank_workers_with_predictor` falls back consistently to heuristic estimates for the entire ranking operation (never mixing ML and heuristic estimates within one ranking).

---

## Limitations of Synthetic Training Data

1. **Heuristic-derived targets**: Synthetic targets are generated from analytical capacity/contention equations plus Gaussian noise rather than real hardware execution traces.
2. **Unmodeled real-world phenomena**: Cache thrashing, NUMA effects, thermal throttling, OS scheduling jitter, and PCIe/DMA transfer overheads are not captured in the synthetic generator.
3. **Domain shift**: When real worker telemetry and execution logs are collected, the model must be retrained or fine-tuned on measured `(workload, profile, telemetry) -> (time, energy, network)` tuples before making production claims.
