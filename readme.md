# Runtime-Aware Multi-Objective Scheduling for Heterogeneous Systems

A Rust-based runtime-aware scheduling framework designed to allocate workloads across heterogeneous computing resources by optimizing execution time, energy consumption, and network overhead.

## Overview

Modern computing environments consist of heterogeneous resources with different computational capabilities, memory capacities, power characteristics, and network conditions.

Traditional scheduling approaches may not adequately account for changing runtime conditions when assigning workloads.

This project explores a **runtime-aware, multi-objective scheduling approach** that evaluates worker capabilities and live telemetry to make resource allocation decisions.

The scheduler aims to select the most suitable worker for each incoming task while considering three optimization objectives:

- **Execution Time** – Estimate how long a workload will take to execute.
- **Energy Consumption** – Estimate the energy required for execution.
- **Network Overhead** – Account for communication latency and data transfer costs.

## Project Objectives

1. Develop a centralized scheduling engine using Rust.
2. Support heterogeneous worker configurations.
3. Collect and evaluate runtime worker telemetry.
4. Implement workload-aware worker selection.
5. Optimize multiple scheduling objectives using configurable weights.
6. Support communication between the controller and workers through gRPC.
7. Evaluate scheduling performance against baseline algorithms.

## Architecture

The prototype follows a centralized controller-worker architecture.

```text
                 Workload Requests
                        |
                        v
              +-------------------+
              |    Controller     |
              |                   |
              | Telemetry         |
              | Collection        |
              |                   |
              | Scheduling Engine |
              |                   |
              | Worker Selection  |
              +---------+---------+
                        |
                   gRPC / Tonic
                        |
          +-------------+-------------+
          |             |             |
          v             v             v
     +---------+   +---------+   +---------+
     | Worker 1|   | Worker 2|   | Worker 3|
     | CPU     |   | CPU     |   | GPU     |
     +---------+   +---------+   +---------+
          |             |             |
          +-------------+-------------+
                        |
                 Runtime Telemetry
                        |
                        v
                   Controller
```

The architecture is intended to support both simulated heterogeneous workers and real execution workers through a common worker communication interface.

Since Phase 2, a worker can also own a job and have parts of it computed by other workers. The controller (the master) coordinates this without owning the job:

```text
  Original worker  --- job, inputs --->   Master   --- subtasks --->  Remote workers
  owns, splits and                        decides, assigns,           execute and
  aggregates       <----- results ------  verifies  <--- results ---  return results
```

See [the offloading documentation](docs/phase2-offloading.md).

## Technology Stack

| Component | Technology |
|---|---|
| Core Scheduling Engine | Rust |
| Asynchronous Runtime | Tokio |
| Communication | gRPC, Tonic, Protocol Buffers |
| ML Model Training | PyTorch |
| ML Model Inference | ONNX Runtime |
| Monitoring | Prometheus |
| Persistence | PostgreSQL |
| Containerization | Docker, Compose |
| Development Environment | Windows 11 |

## Current Implementation

### 1. Scheduling Core

Implemented as an independent Rust crate (`scheduler-core`).

Current capabilities:

- Worker capability profiling.
- Runtime telemetry representation and validation.
- Workload classification.
- Configurable multi-objective scheduling weights.
- Worker eligibility filtering.
- Task-aware execution-time estimation.
- Energy estimation.
- Network overhead estimation.
- Worker ranking based on normalized objective scores.

### 2. Workload Classification

The scheduler currently supports four workload categories:

| Workload | Primary consideration |
|---|---|
| CPU-bound | Available CPU capacity and utilization |
| Memory-bound | Memory bandwidth and contention |
| Network-bound | Network latency and bandwidth |
| GPU-bound | GPU availability and utilization |

### 3. Multi-Objective Scheduling

The scheduler uses configurable weights to combine normalized objective estimates.

The current conceptual objective function is:

\[
J_i = w_t\hat{T}_i + w_e\hat{E}_i + w_n\hat{N}_i
\]

Where:

- \(J_i\): Total scheduling score for worker \(i\).
- \(\hat{T}_i\): Normalized execution-time estimate.
- \(\hat{E}_i\): Normalized energy estimate.
- \(\hat{N}_i\): Normalized network-overhead estimate.
- \(w_t,w_e,w_n\): Configurable objective weights.

The weights are non-negative and sum to 1.

The worker with the lowest feasible scheduling score is selected.

### 4. Worker Communication

The controller and worker agents communicate through gRPC using Protocol Buffers.

The current worker service defines operations for:

- Worker registration (legacy identity check).
- Telemetry reporting (legacy, disabled by default).
- Telemetry retrieval.
- Task execution.
- Worker status retrieval.

The controller also serves a control-plane service that workers call to:

- Register themselves, with their hardware profile and network address.
- Send heartbeats that keep their scheduling lease valid.
- Push runtime telemetry.

A separate job service on the same port handles offloaded jobs.

A worker whose lease lapses is withdrawn from scheduling. A worker whose network address changes must register again and receives a new session token.

Traffic is plaintext and registration is unauthenticated, so run the system only on a trusted private network. See [the wireless LAN setup guide](docs/phase1-wlan-setup.md).

### 5. Worker Simulation

A Rust-based worker simulator generates changing runtime telemetry, including:

- CPU utilization.
- Memory utilization.
- Memory bandwidth utilization.
- GPU utilization.
- Network latency.
- Network bandwidth.
- Queue length.
- Estimated power consumption.

Multiple worker configurations can be launched using environment variables.

### 6. Real Windows Workers

With `WORKER_KIND=real`, a worker runs actual CPU computation, measures its duration, and reports CPU and memory utilization read from the operating system: through the Windows API, or from `/proc/stat` and `/proc/meminfo` on Linux. Power, memory bandwidth, and network figures are still estimates.

### 7. Model-Based Prediction

A PyTorch model trained on synthetic data is exported to ONNX and can predict execution time, energy, and network overhead for the controller. It is optional: by default the controller uses its heuristic, and `SCHEDULER_PREDICTOR=onnx` selects the model. If the model is missing or returns invalid values, the controller falls back to the heuristic. Its accuracy was evaluated on synthetic data only, which says nothing about real hardware. See [the model documentation](models/README.md).

### 8. Task Deferral

A task that no current worker can run is deferred and retried when a suitable worker becomes available, without holding up other tasks. Deferred tasks are kept in memory only and are lost when the controller restarts.

### 9. Distributed Task Offloading

A real worker can own a job, keep part of it and have the rest computed by other real workers:

- The master compares the best split with local execution, including transfer, latency and coordination costs, and keeps the job local if offloading does not pay off.
- Remote workers are chosen by the existing scheduler with its existing objectives and weights.
- Failed, timed-out or disconnected workers are replaced. What nobody else delivers, the original worker computes itself.
- The job completes only when every part is accounted for, and each result is counted once.

One deterministic, independently partitionable workload is supported. Arbitrary applications cannot be partitioned. Simulated workers compute nothing and take no part. This has been tested between processes on one machine, not yet across laptops. See [the offloading documentation](docs/phase2-offloading.md) for the protocol, failure handling and a demo.

### 10. Adaptive Scheduling

The controller learns from what it observes at run time:

- Estimates are corrected by measured execution times, round trips and transfer rates. The model and its inputs are unchanged.
- Small fluctuations do not move work between workers; clear improvements do.
- A planned part is moved, or returned to its original worker, if conditions deteriorated since the plan.
- A part that takes conspicuously long is also given to another worker, and the first valid result counts.
- Workers are ranked only on telemetry that the master can show to be at most 5 s old. Values that cannot be read are never made up.

It can be switched off with `ADAPTIVE_SCHEDULING=false`. See [the adaptive scheduling documentation](docs/phase3-adaptive-scheduling.md).

### 11. Benchmarking

An original worker can run the same jobs under several policies in random order: local-only, Round Robin, Least Loaded, the cost-based split without adaptation, and the adaptive scheduler. All share the same execution, verification and recovery. Every run is recorded, including failed ones. See [the benchmark documentation](docs/phase4-benchmarks.md), which also explains why HEFT is not included.

### 12. Docker

Compose starts the master, PostgreSQL, two simulated workers and optionally Prometheus. Real workers run natively on Windows. See [the Docker documentation](docs/phase4-docker.md).

### 13. Persistence and Monitoring

- With `DATABASE_URL` set, the controller records scheduling decisions, worker estimates, telemetry snapshots, and executions in PostgreSQL. Without it, scheduling continues and nothing is recorded.
- The controller and workers expose Prometheus metrics, by default on port 9090 and on the worker's port plus 1000.

## Repository Structure

```text
runtime-aware-scheduler/
│
├── controller/
│   ├── src/
│   │   ├── main.rs
│   │   ├── adaptive.rs
│   │   ├── channel_pool.rs
│   │   ├── control_plane.rs
│   │   ├── db.rs
│   │   ├── job_service.rs
│   │   ├── jobs.rs
│   │   ├── metrics.rs
│   │   ├── offload.rs
│   │   ├── offload_tests.rs
│   │   ├── predictor.rs
│   │   ├── registry.rs
│   │   └── task_loop.rs
│   ├── build.rs
│   └── Cargo.toml
│
├── scheduler-core/
│   ├── src/
│   │   ├── lib.rs
│   │   ├── adaptive.rs
│   │   ├── adaptive_tests.rs
│   │   ├── baseline.rs
│   │   ├── offload.rs
│   │   └── scheduler.rs
│   └── Cargo.toml
│
├── worker-agent/
│   ├── src/
│   │   ├── main.rs
│   │   ├── active_tasks.rs
│   │   ├── benchmark.rs
│   │   ├── job_client.rs
│   │   ├── job_owner.rs
│   │   ├── job_owner_tests.rs
│   │   ├── master_client.rs
│   │   ├── metrics.rs
│   │   ├── partition.rs
│   │   ├── real_executor.rs
│   │   ├── simulator.rs
│   │   ├── stub_master.rs
│   │   ├── subtask_executor.rs
│   │   ├── subtask_executor_tests.rs
│   │   └── windows_telemetry.rs
│   ├── tests/
│   │   └── offload_e2e.rs
│   ├── build.rs
│   └── Cargo.toml
│
├── proto/
│   └── worker.proto
│
├── migrations/
│   ├── 0001_initial_schema.sql
│   ├── 0002_adaptive_scheduling.sql
│   └── 0003_prediction_source_heuristic.sql
│
├── models/
│   ├── artifacts/
│   ├── dataset/
│   ├── export/
│   ├── inference/
│   ├── training/
│   ├── README.md
│   ├── requirements.lock
│   └── requirements.txt
│
├── docs/
│   ├── validation/
│   ├── phase1-wlan-setup.md
│   ├── phase2-offloading.md
│   ├── phase3-adaptive-scheduling.md
│   ├── phase4-benchmarks.md
│   ├── phase4-docker.md
│   └── phase4-wlan-validation.md
│
├── benchmarks/
│   ├── results/
│   ├── analyze.py
│   └── test_analyze.py
│
├── scripts/
│   └── wlan/
│
├── docker/
│   └── prometheus.yml
│
├── Dockerfile
├── compose.yaml
├── Cargo.toml
├── Cargo.lock
├── .gitattributes
├── .dockerignore
├── .gitignore
└── readme.md
```

## Getting Started

### Prerequisites

- Windows 11
- Rust toolchain (stable)
- Cargo
- Git

### Clone the Repository

```bash
git clone https://github.com/haripranavv/runtime-aware-scheduler.git
cd runtime-aware-scheduler
```

### Build the Workspace

```bash
cargo check --workspace
```

### Run Tests

```bash
cargo test --workspace
```

This includes end-to-end tests that start the controller and several workers as separate processes on this machine.

Two further tests need PostgreSQL and are skipped by default. They leave rows behind, so point them at a disposable database:

```powershell
$env:DATABASE_URL = "postgres://postgres@127.0.0.1:5432/scheduler_test"
cargo test -p controller live_postgres -- --ignored
```

### Run the System

See [the wireless LAN setup guide](docs/phase1-wlan-setup.md) for environment variables, firewall rules, and startup commands, and [the offloading documentation](docs/phase2-offloading.md#running-a-demo-on-one-machine) for a multi-worker demo on one machine.

### Format the Code

```bash
cargo fmt --all
```

## Development Roadmap

Checked items are implemented; unchecked items are planned.

- [x] Rust scheduling core.
- [x] Worker capability and telemetry models.
- [x] Multi-objective worker ranking.
- [x] Task-aware estimation for CPU, memory, network, and GPU workloads.
- [x] gRPC worker service foundation.
- [x] Rust-based worker telemetry simulator.
- [x] Complete end-to-end task input metadata propagation.
- [x] Hybrid execution with simulated and real Windows workers.
- [x] PyTorch-based scheduling model training (synthetic data).
- [x] ONNX-based inference integration.
- [x] Prometheus monitoring and metrics.
- [x] PostgreSQL persistence.
- [x] Dynamic worker registration, heartbeats, and address-change handling.
- [x] Task deferral when no suitable worker is available.
- [x] Distributed offloading of a partitionable workload (tested on one machine).
- [x] Adaptive scheduling from execution feedback, with straggler handling (tested on one machine).
- [ ] Validation across separate machines on a wireless LAN (smoke test on two laptops [passed](docs/validation/wlan-smoke-20270102/README.md); [failure tests and benchmarks](docs/phase4-wlan-validation.md) not carried out yet).
- [x] Memory-bandwidth unit correction and model retraining (synthetic data).
- [x] Docker packaging (tested on one machine, see [what has been tested](docs/phase4-docker.md#what-has-been-tested)).
- [x] Benchmarking against baseline scheduling algorithms (on one machine).
- [ ] Performance evaluation on separate machines.

## Research Direction

The central research direction is to investigate how runtime worker conditions and multiple optimization objectives can influence scheduling decisions in heterogeneous computing environments.

The framework is intended to support experimental evaluation of scheduling decisions under varying workload characteristics and resource conditions.

## Current Limitations

- The prediction model is trained on synthetic data generated from heuristic resource-capacity formulas, not on measurements.
- Memory bandwidth is an assumed value (40 GB/s for every worker), not a measurement, so memory-bound estimates are not calibrated to the actual machine.
- Estimates and simulated durations of memory-bound tasks recorded before the memory-bandwidth unit correction are about 1,000 times too high and must not be compared with later ones.
- Energy consumption is estimated from power telemetry rather than directly measured.
- GPU compute capacity is represented using a simplified capacity parameter.
- No worker runs GPU code. Real workers execute every task as CPU computation, and simulated workers wait for the estimated duration.
- The controller's own tasks are dispatched one at a time, and deferred tasks are lost when the controller restarts.
- Only one built-in workload can be split across workers, and jobs in progress are not resumed after a controller restart. See [all offloading limitations](docs/phase2-offloading.md#known-limitations).
- What adaptive scheduling has learned is lost when the controller restarts, and its thresholds are not yet tuned on real machines.
- Communication is unencrypted and worker registration is unauthenticated.

These limitations will be addressed through calibration, real-worker execution, benchmarking, and integration of the remaining components.

## License

To be decided.