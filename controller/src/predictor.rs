use std::path::{Path, PathBuf};
use std::sync::Mutex;

use sha2::{Digest, Sha256};

use ort::environment::Environment;
use ort::session::Session;
use ort::value::TensorRef;
use scheduler_core::{
    NodeProfile, NodeTelemetry, Workload,
    scheduler::{FEATURE_DIM, ObjectivePredictor, PredictionOutput, extract_features},
};

pub const DEFAULT_MODEL_PATH: &str = "models/artifacts/scheduler_mlp.onnx";

pub struct OnnxPredictor {
    _env: Environment,
    session: Mutex<Session>,
    model_path: PathBuf,
    model_sha256: String,
}

impl OnnxPredictor {
    pub fn load<P: AsRef<Path>>(path: P) -> Result<Self, String> {
        let model_path = path.as_ref().to_path_buf();
        if !model_path.exists() {
            return Err(format!(
                "ONNX model file not found at {}",
                model_path.display()
            ));
        }

        let model_bytes = std::fs::read(&model_path).map_err(|e| {
            format!(
                "Failed to read ONNX model bytes from {}: {e}",
                model_path.display()
            )
        })?;
        let digest = Sha256::digest(&model_bytes);
        let model_sha256 = digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();

        let env = ort::init()
            .build()
            .map_err(|e| format!("Failed to initialize ONNX Runtime environment: {e}"))?;

        let session = Session::builder(&env)
            .map_err(|e| format!("Failed to create ONNX session builder: {e}"))?
            .with_intra_threads(1)
            .map_err(|e| format!("Failed to configure ONNX threads: {e}"))?
            .commit_from_file(&model_path)
            .map_err(|e| {
                format!(
                    "Failed to load ONNX model from {}: {e}",
                    model_path.display()
                )
            })?;

        Ok(Self {
            _env: env,
            session: Mutex::new(session),
            model_path,
            model_sha256,
        })
    }

    pub fn from_env_or_default() -> Option<Self> {
        let path = std::env::var("SCHEDULER_MODEL_PATH")
            .unwrap_or_else(|_| DEFAULT_MODEL_PATH.to_string());
        match Self::load(&path) {
            Ok(predictor) => {
                println!(
                    "ONNX Runtime predictor loaded: {}",
                    predictor.model_path().display()
                );
                Some(predictor)
            }
            Err(err) => {
                eprintln!("ONNX Runtime predictor unavailable ({err}); using heuristic fallback.");
                None
            }
        }
    }

    pub fn model_path(&self) -> &Path {
        &self.model_path
    }

    pub fn model_sha256(&self) -> &str {
        &self.model_sha256
    }
}

impl ObjectivePredictor for OnnxPredictor {
    fn predict(
        &self,
        profile: &NodeProfile,
        telemetry: &NodeTelemetry,
        workload: &Workload,
    ) -> Result<PredictionOutput, String> {
        let features = extract_features(profile, telemetry, workload);
        let input_tensor = TensorRef::from_array_view(([1usize, FEATURE_DIM], features.as_slice()))
            .map_err(|e| format!("Failed to build input tensor: {e}"))?;

        let mut session = self
            .session
            .lock()
            .map_err(|_| "ONNX session mutex poisoned".to_string())?;

        let outputs = session
            .run(ort::inputs!["features" => input_tensor])
            .map_err(|e| format!("ONNX inference failed: {e}"))?;

        let (_shape, data) = outputs["predictions"]
            .try_extract_tensor::<f32>()
            .map_err(|e| format!("Failed to extract ONNX output tensor: {e}"))?;

        if data.len() < 3 {
            return Err(format!(
                "Expected 3 output values from ONNX model, got {}",
                data.len()
            ));
        }

        let pred = PredictionOutput {
            execution_time_ms: data[0] as f64,
            energy_joules: data[1] as f64,
            network_overhead_ms: data[2] as f64,
        };

        if !pred.is_valid() {
            return Err(format!("ONNX model produced invalid prediction: {pred:?}"));
        }

        Ok(pred)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scheduler_core::{
        SchedulingObjectives, TaskKind, WorkerKind,
        scheduler::{WorkerCandidate, rank_workers_with_predictor},
    };

    #[test]
    fn onnx_predictor_loads_and_ranks_candidates() {
        let model_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("models/artifacts/scheduler_mlp.onnx");

        let predictor =
            OnnxPredictor::load(&model_path).expect("Exported ONNX model should load cleanly");

        let candidates = vec![
            WorkerCandidate {
                profile: NodeProfile {
                    worker_id: "sim-cpu-01".into(),
                    worker_kind: WorkerKind::Simulated,
                    cpu_cores: 4,
                    memory_mb: 8192,
                    memory_bandwidth_gbps: 30.0,
                    has_gpu: false,
                    gpu_memory_mb: 0,
                    gpu_compute_units: 0,
                    idle_power_watts: 30.0,
                    max_power_watts: 100.0,
                    base_latency_ms: 5.0,
                    base_bandwidth_mbps: 500.0,
                },
                telemetry: NodeTelemetry {
                    worker_id: "sim-cpu-01".into(),
                    available: true,
                    cpu_utilization: 0.75,
                    memory_utilization: 0.4,
                    memory_bandwidth_utilization: 0.3,
                    gpu_utilization: 0.0,
                    network_latency_ms: 8.0,
                    network_bandwidth_mbps: 400.0,
                    queue_length: 6,
                    estimated_power_watts: 80.0,
                },
            },
            WorkerCandidate {
                profile: NodeProfile {
                    worker_id: "sim-cpu-02".into(),
                    worker_kind: WorkerKind::Simulated,
                    cpu_cores: 16,
                    memory_mb: 32768,
                    memory_bandwidth_gbps: 60.0,
                    has_gpu: false,
                    gpu_memory_mb: 0,
                    gpu_compute_units: 0,
                    idle_power_watts: 40.0,
                    max_power_watts: 150.0,
                    base_latency_ms: 1.5,
                    base_bandwidth_mbps: 2000.0,
                },
                telemetry: NodeTelemetry {
                    worker_id: "sim-cpu-02".into(),
                    available: true,
                    cpu_utilization: 0.15,
                    memory_utilization: 0.2,
                    memory_bandwidth_utilization: 0.15,
                    gpu_utilization: 0.0,
                    network_latency_ms: 2.0,
                    network_bandwidth_mbps: 1800.0,
                    queue_length: 1,
                    estimated_power_watts: 65.0,
                },
            },
        ];

        let workload = Workload {
            task_id: "onnx-test-task".into(),
            task_kind: TaskKind::CpuBound,
            workload_size: 2_000_000,
            memory_required_mb: 512,
            memory_traffic_bytes: 10_000_000,
            input_size_bytes: 1_000_000,
            requires_gpu: false,
        };

        let objectives = SchedulingObjectives {
            execution_time_weight: 0.8,
            energy_weight: 0.1,
            network_weight: 0.1,
        };

        let ranked =
            rank_workers_with_predictor(&candidates, &workload, objectives, Some(&predictor))
                .expect("Ranking with ONNX predictor should succeed");

        assert_eq!(ranked.len(), 2);
        assert_eq!(ranked[0].worker_id, "sim-cpu-02");
        for est in &ranked {
            assert!(est.execution_time_ms.is_finite() && est.execution_time_ms > 0.0);
            assert!(est.energy_joules.is_finite() && est.energy_joules > 0.0);
            assert!(est.network_overhead_ms.is_finite() && est.network_overhead_ms > 0.0);
        }
    }
}
