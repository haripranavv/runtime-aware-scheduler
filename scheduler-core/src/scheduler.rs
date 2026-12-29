use crate::{NodeProfile, NodeTelemetry, SchedulingObjectives, TaskKind, Workload};

pub const FEATURE_DIM: usize = 27;

/// Memory bandwidth is given in decimal gigabytes per second. Network bandwidth, in
/// contrast, is in megabits per second. `models/dataset/dataset_generation.py` must
/// use the same factor.
const BYTES_PER_GIGABYTE: f64 = 1e9;

/// Returned when every candidate was excluded by the feasibility rules. Unlike the
/// other ranking errors this one can clear once different workers are available.
pub const NO_FEASIBLE_WORKERS: &str = "No feasible workers available";

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PredictionOutput {
    pub execution_time_ms: f64,
    pub energy_joules: f64,
    pub network_overhead_ms: f64,
}

impl PredictionOutput {
    pub fn is_valid(&self) -> bool {
        self.execution_time_ms.is_finite()
            && self.energy_joules.is_finite()
            && self.network_overhead_ms.is_finite()
            && self.execution_time_ms >= 0.0
            && self.energy_joules >= 0.0
            && self.network_overhead_ms >= 0.0
    }
}

pub trait ObjectivePredictor: Send + Sync {
    fn predict(
        &self,
        profile: &NodeProfile,
        telemetry: &NodeTelemetry,
        workload: &Workload,
    ) -> Result<PredictionOutput, String>;

    /// False if a predictor was requested but cannot be used at all.
    fn is_available(&self) -> bool {
        true
    }
}

/// Stands in for a requested model that could not be loaded, so that its absence
/// is reported as a fallback and not mistaken for a choice of the heuristic.
pub struct UnavailableModel;

impl ObjectivePredictor for UnavailableModel {
    fn predict(
        &self,
        _: &NodeProfile,
        _: &NodeTelemetry,
        _: &Workload,
    ) -> Result<PredictionOutput, String> {
        Err("the requested model could not be loaded".into())
    }

    fn is_available(&self) -> bool {
        false
    }
}

/// Extracts the canonical 27-element feature vector expected by the ONNX MLP.
pub fn extract_features(
    profile: &NodeProfile,
    telemetry: &NodeTelemetry,
    workload: &Workload,
) -> [f32; FEATURE_DIM] {
    let gpu_memory_mb = if profile.has_gpu {
        profile.gpu_memory_mb as f32
    } else {
        0.0
    };
    let gpu_compute_units = if profile.has_gpu {
        profile.gpu_compute_units as f32
    } else {
        0.0
    };
    let gpu_utilization = if profile.has_gpu {
        telemetry.gpu_utilization as f32
    } else {
        0.0
    };

    [
        // Workload characteristics (9)
        if workload.task_kind == TaskKind::CpuBound {
            1.0
        } else {
            0.0
        },
        if workload.task_kind == TaskKind::MemoryBound {
            1.0
        } else {
            0.0
        },
        if workload.task_kind == TaskKind::NetworkBound {
            1.0
        } else {
            0.0
        },
        if workload.task_kind == TaskKind::GpuBound {
            1.0
        } else {
            0.0
        },
        (workload.workload_size as f64).ln_1p() as f32,
        workload.memory_required_mb as f32,
        (workload.memory_traffic_bytes as f64).ln_1p() as f32,
        (workload.input_size_bytes as f64).ln_1p() as f32,
        if workload.requires_gpu { 1.0 } else { 0.0 },
        // Worker hardware profile (10)
        profile.cpu_cores as f32,
        profile.memory_mb as f32,
        profile.memory_bandwidth_gbps as f32,
        if profile.has_gpu { 1.0 } else { 0.0 },
        gpu_memory_mb,
        gpu_compute_units,
        profile.idle_power_watts as f32,
        profile.max_power_watts as f32,
        profile.base_latency_ms as f32,
        profile.base_bandwidth_mbps as f32,
        // Runtime telemetry (8)
        telemetry.cpu_utilization as f32,
        telemetry.memory_utilization as f32,
        telemetry.memory_bandwidth_utilization as f32,
        gpu_utilization,
        telemetry.network_latency_ms as f32,
        telemetry.network_bandwidth_mbps as f32,
        telemetry.queue_length as f32,
        telemetry.estimated_power_watts as f32,
    ]
}

fn heuristic_estimate(
    profile: &NodeProfile,
    telemetry: &NodeTelemetry,
    workload: &Workload,
) -> PredictionOutput {
    let execution_time_ms = estimate_execution_time(profile, telemetry, workload);

    let transfer_time_ms = if workload.input_size_bytes == 0 {
        0.0
    } else {
        workload.input_size_bytes as f64 * 8.0 / (telemetry.network_bandwidth_mbps * 1_000_000.0)
            * 1000.0
    };

    let network_overhead_ms = telemetry.network_latency_ms + transfer_time_ms;
    let energy_joules = telemetry.estimated_power_watts * execution_time_ms / 1000.0;

    PredictionOutput {
        execution_time_ms,
        energy_joules,
        network_overhead_ms,
    }
}

fn filter_feasible_candidates<'a>(
    candidates: &'a [WorkerCandidate],
    workload: &Workload,
    objectives: SchedulingObjectives,
) -> Result<Vec<&'a WorkerCandidate>, &'static str> {
    workload.validate()?;
    objectives.validate()?;

    if workload.task_kind == TaskKind::MemoryBound && workload.memory_traffic_bytes == 0 {
        return Err("Memory-bound workload requires positive memory traffic");
    }

    if workload.task_kind == TaskKind::NetworkBound && workload.input_size_bytes == 0 {
        return Err("Network-bound workload requires positive input size");
    }

    let mut feasible = Vec::new();

    for candidate in candidates {
        let profile = &candidate.profile;
        let telemetry = &candidate.telemetry;

        profile.validate()?;
        telemetry.validate()?;

        if profile.worker_id != telemetry.worker_id {
            return Err("Worker profile and telemetry IDs do not match");
        }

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

        feasible.push(candidate);
    }

    if feasible.is_empty() {
        return Err(NO_FEASIBLE_WORKERS);
    }

    Ok(feasible)
}

/// Score estimates against each other and sort them, best first.
pub fn rescore(
    mut estimates: Vec<WorkerEstimate>,
    objectives: SchedulingObjectives,
) -> Vec<WorkerEstimate> {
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
    estimates
}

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

            workload.memory_traffic_bytes as f64 / (effective_bandwidth * BYTES_PER_GIGABYTE)
                * 1000.0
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
        return Err(NO_FEASIBLE_WORKERS);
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PredictionSource {
    Model,
    /// The heuristic, as configured.
    Heuristic,
    /// The heuristic, because the requested model could not be used.
    HeuristicFallback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FallbackReason {
    ModelUnavailable,
    InferenceError,
    InvalidOutput,
}

impl FallbackReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ModelUnavailable => "model_unavailable",
            Self::InferenceError => "inference_error",
            Self::InvalidOutput => "invalid_output",
        }
    }
}

#[derive(Debug, Clone)]
pub struct RankingOutcome {
    pub estimates: Vec<WorkerEstimate>,
    pub source: PredictionSource,
    pub fallback_reason: Option<FallbackReason>,
}

/// Rank workers by the estimates of `predictor`, or of the heuristic if there is
/// none. The heuristic also takes over whenever the predictor fails.
pub fn rank_workers_with_predictor_detailed(
    candidates: &[WorkerCandidate],
    workload: &Workload,
    objectives: SchedulingObjectives,
    predictor: Option<&dyn ObjectivePredictor>,
) -> Result<RankingOutcome, &'static str> {
    let feasible = filter_feasible_candidates(candidates, workload, objectives)?;

    // Attempt model-based prediction for every feasible worker; if any candidate
    // fails or yields invalid values, fall back to heuristic estimates for all
    // candidates so prediction sources are never mixed within one ranking.
    let (predictions, fallback_reason) = match predictor {
        None => (None, None),
        Some(model) if !model.is_available() => (None, Some(FallbackReason::ModelUnavailable)),
        Some(model) => {
            let mut outputs = Vec::with_capacity(feasible.len());
            let mut reason = None;
            for candidate in &feasible {
                match model.predict(&candidate.profile, &candidate.telemetry, workload) {
                    Ok(pred) if pred.is_valid() => outputs.push(pred),
                    Ok(_) => {
                        reason = Some(FallbackReason::InvalidOutput);
                        break;
                    }
                    Err(_) => {
                        reason = Some(FallbackReason::InferenceError);
                        break;
                    }
                }
            }
            if reason.is_some() {
                (None, reason)
            } else {
                (Some(outputs), None)
            }
        }
    };

    let source = if predictions.is_some() {
        PredictionSource::Model
    } else if fallback_reason.is_some() {
        PredictionSource::HeuristicFallback
    } else {
        PredictionSource::Heuristic
    };

    let estimates = feasible
        .iter()
        .enumerate()
        .map(|(idx, candidate)| {
            let pred = match &predictions {
                Some(ml_outputs) => ml_outputs[idx],
                None => heuristic_estimate(&candidate.profile, &candidate.telemetry, workload),
            };
            WorkerEstimate {
                worker_id: candidate.profile.worker_id.clone(),
                execution_time_ms: pred.execution_time_ms,
                energy_joules: pred.energy_joules,
                network_overhead_ms: pred.network_overhead_ms,
                normalized_time: 0.0,
                normalized_energy: 0.0,
                normalized_network: 0.0,
                total_score: 0.0,
            }
        })
        .collect();

    Ok(RankingOutcome {
        estimates: rescore(estimates, objectives),
        source,
        fallback_reason,
    })
}

pub fn rank_workers_with_predictor(
    candidates: &[WorkerCandidate],
    workload: &Workload,
    objectives: SchedulingObjectives,
    predictor: Option<&dyn ObjectivePredictor>,
) -> Result<Vec<WorkerEstimate>, &'static str> {
    rank_workers_with_predictor_detailed(candidates, workload, objectives, predictor)
        .map(|outcome| outcome.estimates)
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

    /// Reference values worked out by hand, not with the code under test.
    #[test]
    fn memory_bound_estimate_matches_hand_calculation() {
        // 40 GB/s, 20 % in use, leaves 32e9 B/s. 100e6 B / 32e9 B/s = 0.003125 s.
        let mut worker = candidate("w", 8, false, true);
        let mut task = workload(TaskKind::MemoryBound);
        let estimate = |worker: &WorkerCandidate, task: &Workload| {
            heuristic_estimate(&worker.profile, &worker.telemetry, task)
        };
        let usual = estimate(&worker, &task);
        assert!((usual.execution_time_ms - 3.125).abs() < 1e-9, "{usual:?}");
        // 50 W * 0.003125 s
        assert!((usual.energy_joules - 0.156_25).abs() < 1e-9, "{usual:?}");

        // By definition, 1 GB at 1 GB/s takes one second.
        worker.profile.memory_bandwidth_gbps = 1.0;
        worker.telemetry.memory_bandwidth_utilization = 0.0;
        task.memory_traffic_bytes = 1_000_000_000;
        let second = estimate(&worker, &task);
        assert!(
            (second.execution_time_ms - 1000.0).abs() < 1e-9,
            "{second:?}"
        );

        // At least 5 % of the bandwidth is assumed to be left: 1 GB at 0.05 GB/s.
        worker.telemetry.memory_bandwidth_utilization = 1.0;
        let saturated = estimate(&worker, &task);
        assert!(
            (saturated.execution_time_ms - 20_000.0).abs() < 1e-6,
            "{saturated:?}"
        );
    }

    /// Network bandwidth is in megabits and must not follow the memory formula.
    #[test]
    fn network_estimate_matches_hand_calculation() {
        // 1e6 B * 8 = 8e6 bit; 8e6 / 1000e6 bit/s = 8 ms, plus 2 ms latency.
        let worker = candidate("w", 8, false, true);
        let mut task = workload(TaskKind::NetworkBound);
        task.input_size_bytes = 1_000_000;
        let estimate = heuristic_estimate(&worker.profile, &worker.telemetry, &task);
        assert!((estimate.execution_time_ms - 10.0).abs() < 1e-9);
        assert!((estimate.network_overhead_ms - 10.0).abs() < 1e-9);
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

    struct MockPredictor {
        result: Result<PredictionOutput, String>,
    }

    impl ObjectivePredictor for MockPredictor {
        fn predict(
            &self,
            _profile: &NodeProfile,
            _telemetry: &NodeTelemetry,
            _workload: &Workload,
        ) -> Result<PredictionOutput, String> {
            self.result.clone()
        }
    }

    struct WorkerSpecificPredictor;

    impl ObjectivePredictor for WorkerSpecificPredictor {
        fn predict(
            &self,
            profile: &NodeProfile,
            _telemetry: &NodeTelemetry,
            _workload: &Workload,
        ) -> Result<PredictionOutput, String> {
            // Invert heuristic preference to prove predictor outputs drive ranking
            if profile.worker_id == "slow-worker" {
                Ok(PredictionOutput {
                    execution_time_ms: 10.0,
                    energy_joules: 5.0,
                    network_overhead_ms: 1.0,
                })
            } else {
                Ok(PredictionOutput {
                    execution_time_ms: 200.0,
                    energy_joules: 50.0,
                    network_overhead_ms: 5.0,
                })
            }
        }
    }

    struct PartialInvalidPredictor;

    impl ObjectivePredictor for PartialInvalidPredictor {
        fn predict(
            &self,
            profile: &NodeProfile,
            _telemetry: &NodeTelemetry,
            _workload: &Workload,
        ) -> Result<PredictionOutput, String> {
            if profile.worker_id == "slow-worker" {
                Ok(PredictionOutput {
                    execution_time_ms: 10.0,
                    energy_joules: 5.0,
                    network_overhead_ms: 1.0,
                })
            } else {
                Ok(PredictionOutput {
                    execution_time_ms: f64::NAN,
                    energy_joules: 50.0,
                    network_overhead_ms: 5.0,
                })
            }
        }
    }

    #[test]
    fn extract_features_matches_canonical_27_schema() {
        let mut c = candidate("gpu-node", 12, true, true);
        c.telemetry.cpu_utilization = 0.25;
        c.telemetry.queue_length = 3;
        let mut w = workload(TaskKind::GpuBound);
        w.workload_size = 2_000_000;
        w.input_size_bytes = 4_000_000;

        let f = extract_features(&c.profile, &c.telemetry, &w);
        assert_eq!(f.len(), FEATURE_DIM);
        assert_eq!(f[0], 0.0); // CpuBound
        assert_eq!(f[1], 0.0); // MemoryBound
        assert_eq!(f[2], 0.0); // NetworkBound
        assert_eq!(f[3], 1.0); // GpuBound
        assert!((f[4] - (2_000_000.0_f64).ln_1p() as f32).abs() < 1e-5);
        assert_eq!(f[5], 512.0); // memory_required_mb
        assert_eq!(f[8], 1.0); // requires_gpu
        assert_eq!(f[9], 12.0); // cpu_cores
        assert_eq!(f[12], 1.0); // has_gpu
        assert_eq!(f[19], 0.25); // cpu_utilization
        assert_eq!(f[25], 3.0); // queue_length
    }

    #[test]
    fn rank_workers_with_predictor_uses_valid_predictions() {
        let candidates = vec![
            candidate("slow-worker", 2, false, true),
            candidate("fast-worker", 8, false, true),
        ];
        let predictor = WorkerSpecificPredictor;
        let ranked = rank_workers_with_predictor(
            &candidates,
            &workload(TaskKind::CpuBound),
            time_only_objectives(),
            Some(&predictor),
        )
        .unwrap();

        assert_eq!(ranked[0].worker_id, "slow-worker");
        assert!((ranked[0].execution_time_ms - 10.0).abs() < 1e-9);
    }

    #[test]
    fn rank_workers_with_predictor_falls_back_on_error_or_invalid_output() {
        let candidates = vec![
            candidate("slow-worker", 2, false, true),
            candidate("fast-worker", 8, false, true),
        ];
        let w = workload(TaskKind::CpuBound);
        let obj = time_only_objectives();
        let baseline = rank_workers(&candidates, &w, obj).unwrap();

        let err_predictor = MockPredictor {
            result: Err("ONNX inference failed".into()),
        };
        let ranked_err =
            rank_workers_with_predictor(&candidates, &w, obj, Some(&err_predictor)).unwrap();
        assert_eq!(ranked_err[0].worker_id, baseline[0].worker_id);
        assert!((ranked_err[0].execution_time_ms - baseline[0].execution_time_ms).abs() < 1e-9);

        let partial_invalid = PartialInvalidPredictor;
        let ranked_invalid =
            rank_workers_with_predictor(&candidates, &w, obj, Some(&partial_invalid)).unwrap();
        assert_eq!(ranked_invalid[0].worker_id, baseline[0].worker_id);
        assert!((ranked_invalid[0].execution_time_ms - baseline[0].execution_time_ms).abs() < 1e-9);
    }

    #[test]
    fn detailed_ranking_reports_model_and_fallback_reasons() {
        let candidates = vec![
            candidate("slow-worker", 2, false, true),
            candidate("fast-worker", 8, false, true),
        ];
        let w = workload(TaskKind::CpuBound);
        let obj = time_only_objectives();

        let chosen = rank_workers_with_predictor_detailed(&candidates, &w, obj, None).unwrap();
        assert_eq!(chosen.source, PredictionSource::Heuristic);
        assert_eq!(chosen.fallback_reason, None);

        let no_model =
            rank_workers_with_predictor_detailed(&candidates, &w, obj, Some(&UnavailableModel))
                .unwrap();
        assert_eq!(no_model.source, PredictionSource::HeuristicFallback);
        assert_eq!(
            no_model.fallback_reason,
            Some(FallbackReason::ModelUnavailable)
        );

        let err_model = MockPredictor {
            result: Err("boom".into()),
        };
        let err_outcome =
            rank_workers_with_predictor_detailed(&candidates, &w, obj, Some(&err_model)).unwrap();
        assert_eq!(err_outcome.source, PredictionSource::HeuristicFallback);
        assert_eq!(
            err_outcome.fallback_reason,
            Some(FallbackReason::InferenceError)
        );

        let invalid_model = PartialInvalidPredictor;
        let invalid_outcome =
            rank_workers_with_predictor_detailed(&candidates, &w, obj, Some(&invalid_model))
                .unwrap();
        assert_eq!(invalid_outcome.source, PredictionSource::HeuristicFallback);
        assert_eq!(
            invalid_outcome.fallback_reason,
            Some(FallbackReason::InvalidOutput)
        );

        let valid_model = WorkerSpecificPredictor;
        let valid_outcome =
            rank_workers_with_predictor_detailed(&candidates, &w, obj, Some(&valid_model)).unwrap();
        assert_eq!(valid_outcome.source, PredictionSource::Model);
        assert_eq!(valid_outcome.fallback_reason, None);
    }
}
