pub mod adaptive;
pub mod baseline;
pub mod offload;
pub mod scheduler;

use serde::{Deserialize, Serialize};

/// Identifies the implementation type of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerKind {
    Simulated,
    Real,
}

/// Static hardware characteristics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeProfile {
    pub worker_id: String,
    pub worker_kind: WorkerKind,

    pub cpu_cores: u32,
    pub memory_mb: u64,
    pub memory_bandwidth_gbps: f64,

    pub has_gpu: bool,
    pub gpu_memory_mb: u64,
    pub gpu_compute_units: u32,

    pub idle_power_watts: f64,
    pub max_power_watts: f64,

    pub base_latency_ms: f64,
    pub base_bandwidth_mbps: f64,
}

impl NodeProfile {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.worker_id.is_empty() {
            return Err("Worker ID cannot be empty");
        }

        if self.cpu_cores == 0 || self.memory_mb == 0 {
            return Err("CPU cores and memory must be positive");
        }

        if !self.memory_bandwidth_gbps.is_finite() || self.memory_bandwidth_gbps <= 0.0 {
            return Err("Memory bandwidth must be positive and finite");
        }

        if self.has_gpu && self.gpu_compute_units == 0 {
            return Err("GPU compute units must be positive for GPU workers");
        }

        if !self.has_gpu && self.gpu_compute_units > 0 {
            return Err("GPU compute units specified for a worker without GPU");
        }

        if !self.has_gpu && self.gpu_memory_mb > 0 {
            return Err("GPU memory specified for a worker without GPU");
        }

        if !self.idle_power_watts.is_finite()
            || !self.max_power_watts.is_finite()
            || self.idle_power_watts < 0.0
            || self.max_power_watts < self.idle_power_watts
        {
            return Err("Invalid power specifications");
        }

        if !self.base_latency_ms.is_finite()
            || !self.base_bandwidth_mbps.is_finite()
            || self.base_latency_ms < 0.0
            || self.base_bandwidth_mbps < 0.0
        {
            return Err("Invalid network specifications");
        }

        Ok(())
    }
}

/// Telemetry older than this must not influence a decision. Workers sample every
/// second and withhold older samples; the master checks again for itself.
pub const MAX_TELEMETRY_AGE: std::time::Duration = std::time::Duration::from_secs(5);

/// Dynamic runtime measurements.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeTelemetry {
    pub worker_id: String,
    pub available: bool,

    pub cpu_utilization: f64,
    pub memory_utilization: f64,
    pub memory_bandwidth_utilization: f64,
    pub gpu_utilization: f64,

    pub network_latency_ms: f64,
    pub network_bandwidth_mbps: f64,

    pub queue_length: u32,

    pub estimated_power_watts: f64,
}

impl NodeTelemetry {
    pub fn validate(&self) -> Result<(), &'static str> {
        let utilization = [
            self.cpu_utilization,
            self.memory_utilization,
            self.memory_bandwidth_utilization,
            self.gpu_utilization,
        ];

        for value in utilization {
            if !value.is_finite() || !(0.0..=1.0).contains(&value) {
                return Err("Utilization must be between 0 and 1");
            }
        }

        if !self.network_latency_ms.is_finite()
            || !self.network_bandwidth_mbps.is_finite()
            || self.network_latency_ms < 0.0
            || self.network_bandwidth_mbps < 0.0
        {
            return Err("Invalid network telemetry");
        }

        if !self.estimated_power_watts.is_finite() || self.estimated_power_watts < 0.0 {
            return Err("Invalid power telemetry");
        }

        Ok(())
    }
}

/// Classification of computational workloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    CpuBound,
    MemoryBound,
    NetworkBound,
    GpuBound,
}

/// Computational task requirements.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Workload {
    pub task_id: String,
    pub task_kind: TaskKind,
    pub workload_size: u64,
    pub memory_required_mb: u64,
    pub memory_traffic_bytes: u64,
    pub input_size_bytes: u64,
    pub requires_gpu: bool,
}

impl Workload {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.task_id.is_empty() {
            return Err("Task ID cannot be empty");
        }

        if self.workload_size == 0 {
            return Err("Workload size must be positive");
        }

        if self.requires_gpu && self.task_kind != TaskKind::GpuBound {
            return Err("GPU requirement conflicts with task kind");
        }

        Ok(())
    }
}

/// Relative weights of scheduling objectives.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SchedulingObjectives {
    pub execution_time_weight: f64,
    pub energy_weight: f64,
    pub network_weight: f64,
}

impl SchedulingObjectives {
    pub fn validate(&self) -> Result<(), &'static str> {
        let weights = [
            self.execution_time_weight,
            self.energy_weight,
            self.network_weight,
        ];

        for weight in weights {
            if !weight.is_finite() || weight < 0.0 {
                return Err("Objective weights must be finite and non-negative");
            }
        }

        let sum: f64 = weights.iter().sum();

        if (sum - 1.0).abs() > 1e-9 {
            return Err("Objective weights must sum to 1.0");
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_objectives_sum_to_one() {
        let objectives = SchedulingObjectives {
            execution_time_weight: 0.5,
            energy_weight: 0.3,
            network_weight: 0.2,
        };

        assert!(objectives.validate().is_ok());
    }

    #[test]
    fn invalid_utilization_is_rejected() {
        let telemetry = NodeTelemetry {
            worker_id: "node-a".into(),
            available: true,
            cpu_utilization: 1.5,
            memory_utilization: 0.4,
            memory_bandwidth_utilization: 0.3,
            gpu_utilization: 0.0,
            network_latency_ms: 5.0,
            network_bandwidth_mbps: 500.0,
            queue_length: 2,
            estimated_power_watts: 80.0,
        };

        assert!(telemetry.validate().is_err());
    }

    #[test]
    fn valid_workload_is_accepted() {
        let workload = Workload {
            task_id: "task-001".into(),
            task_kind: TaskKind::CpuBound,
            workload_size: 1_000_000,
            memory_required_mb: 512,
            memory_traffic_bytes: 0,
            input_size_bytes: 1024,
            requires_gpu: false,
        };

        assert!(workload.validate().is_ok());
    }
}
