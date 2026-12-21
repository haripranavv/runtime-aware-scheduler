use scheduler_core::{NodeProfile, NodeTelemetry};

/// Generates changing runtime telemetry for a simulated worker.
pub struct SimulatedWorker {
    profile: NodeProfile,
    tick: u64,
}

impl SimulatedWorker {
    pub fn new(profile: NodeProfile) -> Result<Self, &'static str> {
        profile.validate()?;

        if profile.worker_kind != scheduler_core::WorkerKind::Simulated {
            return Err("SimulatedWorker requires a simulated worker profile");
        }

        Ok(Self { profile, tick: 0 })
    }

    /// Generate the next runtime telemetry sample.
    pub fn sample(&mut self) -> NodeTelemetry {
        self.tick += 1;

        let phase = self.tick as f64 * 0.35;

        let cpu_utilization = (0.50 + 0.30 * phase.sin()).clamp(0.0, 1.0);

        let memory_utilization = (0.45 + 0.15 * (phase * 0.7).cos()).clamp(0.0, 1.0);

        let gpu_utilization = if self.profile.has_gpu {
            (0.40 + 0.35 * (phase * 0.8).sin()).clamp(0.0, 1.0)
        } else {
            0.0
        };

        let queue_length = (cpu_utilization * 8.0).round() as u32;

        let network_latency_ms = self.profile.base_latency_ms * (1.0 + queue_length as f64 * 0.08);

        let network_bandwidth_mbps =
            self.profile.base_bandwidth_mbps * (1.0 - cpu_utilization * 0.25);

        let load = (cpu_utilization + memory_utilization + gpu_utilization) / 3.0;

        let estimated_power_watts = self.profile.idle_power_watts
            + (self.profile.max_power_watts - self.profile.idle_power_watts) * load;

        NodeTelemetry {
            worker_id: self.profile.worker_id.clone(),
            available: true,
            cpu_utilization,
            memory_utilization,
            memory_bandwidth_utilization: (0.35 + 0.20 * (phase * 0.6).sin()).clamp(0.0, 1.0),
            gpu_utilization,
            network_latency_ms,
            network_bandwidth_mbps,
            queue_length,
            estimated_power_watts,
        }
    }
}
