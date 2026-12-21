use crate::{NodeProfile, NodeTelemetry, SchedulingObjectives, TaskKind, Workload};

#[derive(Debug, Clone)]
pub struct WorkerCandidate {
    pub profile: NodeProfile,
    pub telemetry: NodeTelemetry,
}

#[derive(Debug, Clone)]
pub struct WorkerEstimate {
    pub worker_id: String,

    pub execution_time_ms: f64,
    pub energy_joules: f64,
    pub network_overhead_ms: f64,

    pub normalized_time: f64,
    pub normalized_energy: f64,
    pub normalized_network: f64,

    pub total_score: f64,
}

fn normalize(value: f64, min: f64, max: f64) -> f64 {
    if (max - min).abs() < 1e-9 {
        0.0
    } else {
        (value - min) / (max - min)
    }
}

/// Estimates execution time according to workload characteristics.
pub fn estimate_execution_time(
    profile: &NodeProfile,
    telemetry: &NodeTelemetry,
    workload: &Workload,
) -> f64 {
    let workload_units = workload.workload_size as f64 / 1_000_000.0;

    match workload.task_kind {
        TaskKind::CpuBound => {
            let effective_cores =
                profile.cpu_cores as f64 * (1.0 - telemetry.cpu_utilization).max(0.05);

            workload_units * 1000.0 / effective_cores
        }

        TaskKind::MemoryBound => {
            let effective_bandwidth = profile.memory_bandwidth_gbps
                * (1.0 - telemetry.memory_bandwidth_utilization).max(0.05);

            workload.memory_traffic_bytes as f64 / (effective_bandwidth * 1_000_000.0) * 1000.0
        }

        TaskKind::NetworkBound => {
            let transfer_time_ms = workload.input_size_bytes as f64 * 8.0
                / (telemetry.network_bandwidth_mbps * 1_000_000.0)
                * 1000.0;

            telemetry.network_latency_ms + transfer_time_ms
        }

        TaskKind::GpuBound => {
            let effective_gpu_units =
                profile.gpu_compute_units as f64 * (1.0 - telemetry.gpu_utilization).max(0.05);

            workload_units * 1000.0 / effective_gpu_units
        }
    }
}

pub fn rank_workers(
    candidates: &[WorkerCandidate],
    workload: &Workload,
    objectives: SchedulingObjectives,
) -> Result<Vec<WorkerEstimate>, &'static str> {
    workload.validate()?;
    objectives.validate()?;

    if workload.task_kind == TaskKind::MemoryBound && workload.memory_traffic_bytes == 0 {
        return Err("Memory-bound workload requires positive memory traffic");
    }

    if workload.task_kind == TaskKind::NetworkBound && workload.input_size_bytes == 0 {
        return Err("Network-bound workload requires positive input size");
    }

    let mut estimates = Vec::new();

    for candidate in candidates {
        let profile = &candidate.profile;
        let telemetry = &candidate.telemetry;

        profile.validate()?;
        telemetry.validate()?;

        if profile.worker_id != telemetry.worker_id {
            return Err("Worker profile and telemetry IDs do not match");
        }

        // Feasibility filtering.
        if !telemetry.available {
            continue;
        }

        if (workload.requires_gpu || workload.task_kind == TaskKind::GpuBound) && !profile.has_gpu {
            continue;
        }

        let available_memory = profile.memory_mb as f64 * (1.0 - telemetry.memory_utilization);

        if workload.memory_required_mb as f64 > available_memory {
            continue;
        }

        if workload.input_size_bytes > 0 && telemetry.network_bandwidth_mbps <= 0.0 {
            continue;
        }

        if workload.task_kind == TaskKind::MemoryBound && profile.memory_bandwidth_gbps <= 0.0 {
            continue;
        }

        if workload.task_kind == TaskKind::GpuBound && profile.gpu_compute_units == 0 {
            continue;
        }

        // Task-specific execution-time estimation.
        let execution_time_ms = estimate_execution_time(profile, telemetry, workload);

        // Estimate network transfer overhead.
        let transfer_time_ms = if workload.input_size_bytes == 0 {
            0.0
        } else {
            workload.input_size_bytes as f64 * 8.0
                / (telemetry.network_bandwidth_mbps * 1_000_000.0)
                * 1000.0
        };

        let network_overhead_ms = telemetry.network_latency_ms + transfer_time_ms;

        // Estimate energy consumption.
        let energy_joules = telemetry.estimated_power_watts * execution_time_ms / 1000.0;

        estimates.push(WorkerEstimate {
            worker_id: profile.worker_id.clone(),
            execution_time_ms,
            energy_joules,
            network_overhead_ms,
            normalized_time: 0.0,
            normalized_energy: 0.0,
            normalized_network: 0.0,
            total_score: 0.0,
        });
    }

    if estimates.is_empty() {
        return Err("No feasible workers available");
    }

    // Find metric ranges for normalization.
    let min_time = estimates
        .iter()
        .map(|e| e.execution_time_ms)
        .fold(f64::INFINITY, f64::min);

    let max_time = estimates
        .iter()
        .map(|e| e.execution_time_ms)
        .fold(f64::NEG_INFINITY, f64::max);

    let min_energy = estimates
        .iter()
        .map(|e| e.energy_joules)
        .fold(f64::INFINITY, f64::min);

    let max_energy = estimates
        .iter()
        .map(|e| e.energy_joules)
        .fold(f64::NEG_INFINITY, f64::max);

    let min_network = estimates
        .iter()
        .map(|e| e.network_overhead_ms)
        .fold(f64::INFINITY, f64::min);

    let max_network = estimates
        .iter()
        .map(|e| e.network_overhead_ms)
        .fold(f64::NEG_INFINITY, f64::max);

    // Normalize and calculate weighted scores.
    for estimate in &mut estimates {
        estimate.normalized_time = normalize(estimate.execution_time_ms, min_time, max_time);

        estimate.normalized_energy = normalize(estimate.energy_joules, min_energy, max_energy);

        estimate.normalized_network =
            normalize(estimate.network_overhead_ms, min_network, max_network);

        estimate.total_score = objectives.execution_time_weight * estimate.normalized_time
            + objectives.energy_weight * estimate.normalized_energy
            + objectives.network_weight * estimate.normalized_network;
    }

    estimates.sort_by(|a, b| a.total_score.total_cmp(&b.total_score));

    Ok(estimates)
}

pub fn select_worker(
    candidates: &[WorkerCandidate],
    workload: &Workload,
    objectives: SchedulingObjectives,
) -> Result<WorkerEstimate, &'static str> {
    rank_workers(candidates, workload, objectives)?
        .into_iter()
        .next()
        .ok_or("Unable to select a worker")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WorkerKind;

    fn candidate(id: &str, cores: u32, has_gpu: bool, available: bool) -> WorkerCandidate {
        let profile = NodeProfile {
            worker_id: id.into(),
            worker_kind: WorkerKind::Simulated,
            cpu_cores: cores,
            memory_mb: 8192,
            memory_bandwidth_gbps: 40.0,
            has_gpu,
            gpu_memory_mb: if has_gpu { 4096 } else { 0 },
            gpu_compute_units: if has_gpu { 40 } else { 0 },
            idle_power_watts: 30.0,
            max_power_watts: 100.0,
            base_latency_ms: 2.0,
            base_bandwidth_mbps: 1000.0,
        };

        let telemetry = NodeTelemetry {
            worker_id: id.into(),
            available,
            cpu_utilization: 0.0,
            memory_utilization: 0.2,
            memory_bandwidth_utilization: 0.2,
            gpu_utilization: 0.0,
            network_latency_ms: 2.0,
            network_bandwidth_mbps: 1000.0,
            queue_length: 0,
            estimated_power_watts: 50.0,
        };

        WorkerCandidate { profile, telemetry }
    }

    fn time_only_objectives() -> SchedulingObjectives {
        SchedulingObjectives {
            execution_time_weight: 1.0,
            energy_weight: 0.0,
            network_weight: 0.0,
        }
    }

    fn workload(task_kind: TaskKind) -> Workload {
        Workload {
            task_id: "test-task".into(),
            task_kind,
            workload_size: 1_000_000,
            memory_required_mb: 512,
            memory_traffic_bytes: 100_000_000,
            input_size_bytes: 1024,
            requires_gpu: task_kind == TaskKind::GpuBound,
        }
    }

    #[test]
    fn selects_faster_worker_when_time_is_primary_objective() {
        let candidates = vec![
            candidate("slow-worker", 2, false, true),
            candidate("fast-worker", 8, false, true),
        ];

        let selected = select_worker(
            &candidates,
            &workload(TaskKind::CpuBound),
            time_only_objectives(),
        )
        .expect("A feasible worker should be selected");

        assert_eq!(selected.worker_id, "fast-worker");
    }

    #[test]
    fn rejects_unavailable_workers() {
        let candidates = vec![candidate("unavailable-worker", 16, false, false)];

        let result = select_worker(
            &candidates,
            &workload(TaskKind::CpuBound),
            time_only_objectives(),
        );

        assert!(result.is_err());
    }

    #[test]
    fn selects_gpu_capable_worker_for_gpu_task() {
        let candidates = vec![
            candidate("cpu-worker", 16, false, true),
            candidate("gpu-worker", 8, true, true),
        ];

        let selected = select_worker(
            &candidates,
            &workload(TaskKind::GpuBound),
            time_only_objectives(),
        )
        .expect("GPU-capable worker should be selected");

        assert_eq!(selected.worker_id, "gpu-worker");
    }

    #[test]
    fn objective_weights_change_worker_selection() {
        let mut fast = candidate("fast-worker", 8, false, true);
        fast.profile.max_power_watts = 250.0;
        fast.telemetry.estimated_power_watts = 200.0;

        let mut efficient = candidate("efficient-worker", 2, false, true);
        efficient.telemetry.estimated_power_watts = 30.0;

        let candidates = vec![fast, efficient];

        let workload = workload(TaskKind::CpuBound);

        let time_focused = SchedulingObjectives {
            execution_time_weight: 1.0,
            energy_weight: 0.0,
            network_weight: 0.0,
        };

        let energy_focused = SchedulingObjectives {
            execution_time_weight: 0.0,
            energy_weight: 1.0,
            network_weight: 0.0,
        };

        let time_choice = select_worker(&candidates, &workload, time_focused).unwrap();

        let energy_choice = select_worker(&candidates, &workload, energy_focused).unwrap();

        assert_eq!(time_choice.worker_id, "fast-worker");
        assert_eq!(energy_choice.worker_id, "efficient-worker");
    }

    #[test]
    fn network_weight_changes_worker_selection() {
        let mut slow_network = candidate("slow-network", 8, false, true);
        slow_network.telemetry.network_latency_ms = 100.0;
        slow_network.telemetry.network_bandwidth_mbps = 100.0;

        let mut fast_network = candidate("fast-network", 8, false, true);
        fast_network.telemetry.network_latency_ms = 2.0;
        fast_network.telemetry.network_bandwidth_mbps = 1000.0;

        let candidates = vec![slow_network, fast_network];

        let mut workload = workload(TaskKind::NetworkBound);
        workload.input_size_bytes = 100_000_000;

        let objectives = SchedulingObjectives {
            execution_time_weight: 0.0,
            energy_weight: 0.0,
            network_weight: 1.0,
        };

        let selected = select_worker(&candidates, &workload, objectives).unwrap();

        assert_eq!(selected.worker_id, "fast-network");
    }

    #[test]
    fn memory_bandwidth_affects_memory_bound_selection() {
        let mut slow = candidate("slow-memory", 8, false, true);
        slow.profile.memory_bandwidth_gbps = 10.0;

        let mut fast = candidate("fast-memory", 8, false, true);
        fast.profile.memory_bandwidth_gbps = 80.0;

        let candidates = vec![slow, fast];

        let selected = select_worker(
            &candidates,
            &workload(TaskKind::MemoryBound),
            time_only_objectives(),
        )
        .unwrap();

        assert_eq!(selected.worker_id, "fast-memory");
    }

    #[test]
    fn memory_contention_affects_execution_time() {
        let mut low_contention = candidate("low-contention", 8, false, true);
        low_contention.telemetry.memory_bandwidth_utilization = 0.1;

        let mut high_contention = candidate("high-contention", 8, false, true);
        high_contention.telemetry.memory_bandwidth_utilization = 0.8;

        let workload = workload(TaskKind::MemoryBound);

        let estimates = rank_workers(
            &[low_contention, high_contention],
            &workload,
            time_only_objectives(),
        )
        .unwrap();

        assert_eq!(estimates[0].worker_id, "low-contention");
    }

    #[test]
    fn gpu_utilization_affects_gpu_execution_time() {
        let mut idle_gpu = candidate("idle-gpu", 8, true, true);
        idle_gpu.telemetry.gpu_utilization = 0.1;

        let mut busy_gpu = candidate("busy-gpu", 8, true, true);
        busy_gpu.telemetry.gpu_utilization = 0.8;

        let estimates = rank_workers(
            &[idle_gpu, busy_gpu],
            &workload(TaskKind::GpuBound),
            time_only_objectives(),
        )
        .unwrap();

        assert_eq!(estimates[0].worker_id, "idle-gpu");
    }
}
