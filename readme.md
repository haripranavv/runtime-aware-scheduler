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

## Technology Stack

| Component | Technology |
|---|---|
| Core Scheduling Engine | Rust |
| Asynchronous Runtime | Tokio |
| Communication | gRPC, Tonic, Protocol Buffers |
| ML Model Training | PyTorch |
| ML Model Inference | ONNX |
| Monitoring | Prometheus |
| Persistence | PostgreSQL |
| Containerization | Docker |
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

- Worker registration.
- Telemetry reporting.
- Telemetry retrieval.
- Task execution.
- Worker status retrieval.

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

## Repository Structure

```text
runtime-aware-scheduler/
│
├── controller/
│   ├── src/
│   │   └── main.rs
│   ├── build.rs
│   └── Cargo.toml
│
├── scheduler-core/
│   ├── src/
│   │   ├── lib.rs
│   │   └── scheduler.rs
│   └── Cargo.toml
│
├── worker-agent/
│   ├── src/
│   │   ├── main.rs
│   │   └── simulator.rs
│   ├── build.rs
│   └── Cargo.toml
│
├── proto/
│   └── worker.proto
│
├── models/
├── config/
├── benchmarks/
├── tests/
│
├── Cargo.toml
├── Cargo.lock
└── .gitignore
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

### Format the Code

```bash
cargo fmt --all
```

## Development Roadmap

The following components are part of the planned development scope and are not yet represented as completed integrations.

- [x] Rust scheduling core.
- [x] Worker capability and telemetry models.
- [x] Multi-objective worker ranking.
- [x] Task-aware estimation for CPU, memory, network, and GPU workloads.
- [x] gRPC worker service foundation.
- [x] Rust-based worker telemetry simulator.
- [ ] Complete end-to-end task input metadata propagation.
- [ ] Hybrid execution with simulated and real Windows workers.
- [ ] PyTorch-based scheduling model training.
- [ ] ONNX-based inference integration.
- [ ] Prometheus monitoring and metrics.
- [ ] PostgreSQL persistence.
- [ ] Docker packaging.
- [ ] Benchmarking against baseline scheduling algorithms.
- [ ] Performance evaluation and experimental analysis.

## Research Direction

The central research direction is to investigate how runtime worker conditions and multiple optimization objectives can influence scheduling decisions in heterogeneous computing environments.

The framework is intended to support experimental evaluation of scheduling decisions under varying workload characteristics and resource conditions.

## Current Limitations

- Execution-time estimates currently use heuristic resource-capacity models.
- Energy consumption is estimated from power telemetry rather than directly measured.
- GPU compute capacity is represented using a simplified capacity parameter.
- The current worker execution path simulates task duration rather than performing representative real CPU/GPU workloads.
- Model-based scheduling, persistent telemetry storage, and production monitoring remain future integrations.

These limitations will be addressed through calibration, real-worker execution, benchmarking, and integration of the remaining components.

## License

To be decided.