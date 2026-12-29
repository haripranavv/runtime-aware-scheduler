use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use sha2::{Digest, Sha256};

use crate::task_loop::ModelIdentity;
use ort::environment::Environment;
use ort::session::Session;
use ort::value::TensorRef;
use scheduler_core::{
    NodeProfile, NodeTelemetry, Workload,
    scheduler::{
        FEATURE_DIM, ObjectivePredictor, PredictionOutput, UnavailableModel, extract_features,
    },
};

pub const DEFAULT_MODEL_PATH: &str = "models/artifacts/scheduler_mlp.onnx";

const PREDICTOR_ENV: &str = "SCHEDULER_PREDICTOR";
const MODEL_PATH_ENV: &str = "SCHEDULER_MODEL_PATH";

/// The predictor chosen by the operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PredictorMode {
    #[default]
    Heuristic,
    Onnx,
}

impl PredictorMode {
    fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "heuristic" => Some(Self::Heuristic),
            "onnx" => Some(Self::Onnx),
            _ => None,
        }
    }
}

/// A predictor ready for use. `predictor` is `None` for the heuristic.
#[derive(Default)]
pub struct PredictorSetup {
    pub predictor: Option<Arc<dyn ObjectivePredictor>>,
    pub model_identity: Option<ModelIdentity>,
}

impl PredictorSetup {
    /// As configured by `SCHEDULER_PREDICTOR` and `SCHEDULER_MODEL_PATH`.
    pub fn from_env() -> Self {
        let raw = std::env::var(PREDICTOR_ENV).unwrap_or_default();
        let mode = PredictorMode::parse(&raw).unwrap_or_else(|| {
            eprintln!(
                "WARNING: ignoring invalid {PREDICTOR_ENV}='{raw}'; expected 'heuristic' or 'onnx'"
            );
            PredictorMode::default()
        });
        let model_path = std::env::var(MODEL_PATH_ENV).ok();
        if mode == PredictorMode::Heuristic && model_path.is_some() {
            println!("{MODEL_PATH_ENV} has no effect without {PREDICTOR_ENV}=onnx");
        }
        Self::new(mode, model_path.as_deref().unwrap_or(DEFAULT_MODEL_PATH))
    }

    /// A model that cannot be used does not stop the controller: the heuristic
    /// takes over, and every decision is recorded as a fallback.
    pub fn new(mode: PredictorMode, model_path: &str) -> Self {
        if mode == PredictorMode::Heuristic {
            println!("Predictor: heuristic");
            return Self::default();
        }
        match OnnxPredictor::load(model_path) {
            Ok(model) => {
                println!("Predictor: onnx ({model_path})");
                Self {
                    model_identity: Some(ModelIdentity {
                        artifact_path: model.model_path().display().to_string(),
                        sha256: model.model_sha256().to_string(),
                    }),
                    predictor: Some(Arc::new(model)),
                }
            }
            Err(error) => {
                eprintln!("WARNING: Predictor: heuristic_fallback, onnx is unavailable: {error}");
                Self {
                    predictor: Some(Arc::new(UnavailableModel)),
                    model_identity: None,
                }
            }
        }
    }
}

/// The process-wide ONNX Runtime environment. The library creates only one in the
/// lifetime of a process, so it is kept for any model loaded later.
fn environment() -> Result<Environment, String> {
    static SHARED: Mutex<Option<Environment>> = Mutex::new(None);
    let mut shared = SHARED.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(environment) = &*shared {
        return Ok(environment.clone());
    }
    let environment = ort::init()
        .build()
        .map_err(|e| format!("Failed to initialize ONNX Runtime environment: {e}"))?;
    Ok(shared.insert(environment).clone())
}

pub struct OnnxPredictor {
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

        let session = Session::builder(&environment()?)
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

        let predictor = Self {
            session: Mutex::new(session),
            model_path,
            model_sha256,
        };
        // A model with other inputs or outputs is refused now, not at every decision.
        predictor
            .infer(&[0.0; FEATURE_DIM])
            .map_err(|e| format!("incompatible ONNX model: {e}"))?;
        Ok(predictor)
    }

    fn infer(&self, features: &[f32; FEATURE_DIM]) -> Result<PredictionOutput, String> {
        let input_tensor = TensorRef::from_array_view(([1usize, FEATURE_DIM], features.as_slice()))
            .map_err(|e| format!("Failed to build input tensor: {e}"))?;

        let mut session = self
            .session
            .lock()
            .map_err(|_| "ONNX session mutex poisoned".to_string())?;

        let outputs = session
            .run(ort::inputs!["features" => input_tensor])
            .map_err(|e| format!("ONNX inference failed: {e}"))?;

        let (_shape, data) = outputs
            .get("predictions")
            .ok_or("the model has no output named 'predictions'")?
            .try_extract_tensor::<f32>()
            .map_err(|e| format!("Failed to extract ONNX output tensor: {e}"))?;

        if data.len() != 3 {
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
        self.infer(&extract_features(profile, telemetry, workload))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scheduler_core::{
        SchedulingObjectives, TaskKind, WorkerKind,
        scheduler::{WorkerCandidate, rank_workers_with_predictor},
    };

    /// The deployed model must agree with the corrected formula. A model trained
    /// before the correction answers with about 1,000 times these values.
    #[test]
    fn onnx_model_predicts_memory_bound_time_in_the_right_unit() {
        let model_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("models/artifacts/scheduler_mlp.onnx");
        let predictor = OnnxPredictor::load(&model_path).unwrap();
        {
            let session = predictor.session.lock().unwrap();
            assert_eq!(session.inputs().len(), 1);
            assert_eq!(session.inputs()[0].name(), "features");
            assert_eq!(session.outputs().len(), 1);
            assert_eq!(session.outputs()[0].name(), "predictions");
        }

        let profile = NodeProfile {
            worker_id: "w".into(),
            worker_kind: WorkerKind::Simulated,
            cpu_cores: 8,
            memory_mb: 16384,
            memory_bandwidth_gbps: 40.0,
            has_gpu: false,
            gpu_memory_mb: 0,
            gpu_compute_units: 0,
            idle_power_watts: 35.0,
            max_power_watts: 120.0,
            base_latency_ms: 2.0,
            base_bandwidth_mbps: 1000.0,
        };
        let telemetry = NodeTelemetry {
            worker_id: "w".into(),
            available: true,
            cpu_utilization: 0.1,
            memory_utilization: 0.3,
            memory_bandwidth_utilization: 0.2,
            gpu_utilization: 0.0,
            network_latency_ms: 2.0,
            network_bandwidth_mbps: 950.0,
            queue_length: 0,
            estimated_power_watts: 50.0,
        };
        // 40 GB/s, 20 % in use, leaves 32e9 B/s.
        for (traffic_bytes, by_hand_ms) in [(500_000_000, 15.625), (1_600_000_000, 50.0)] {
            let workload = Workload {
                task_id: "t".into(),
                task_kind: TaskKind::MemoryBound,
                workload_size: 3_000_000,
                memory_required_mb: 4096,
                memory_traffic_bytes: traffic_bytes,
                input_size_bytes: 2_000_000,
                requires_gpu: false,
            };
            let predicted = predictor
                .predict(&profile, &telemetry, &workload)
                .unwrap()
                .execution_time_ms;
            assert!(
                (by_hand_ms / 2.0..by_hand_ms * 2.0).contains(&predicted),
                "predicted {predicted} ms, by hand {by_hand_ms} ms"
            );
        }
    }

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

    fn artifact(name: &str) -> String {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        root.join(name).display().to_string()
    }

    #[test]
    fn heuristic_is_the_default_and_onnx_must_be_requested() {
        assert_eq!(PredictorMode::default(), PredictorMode::Heuristic);
        assert_eq!(PredictorMode::parse(""), Some(PredictorMode::Heuristic));
        assert_eq!(
            PredictorMode::parse(" Heuristic "),
            Some(PredictorMode::Heuristic)
        );
        assert_eq!(PredictorMode::parse("ONNX"), Some(PredictorMode::Onnx));
        assert_eq!(PredictorMode::parse("neural"), None);

        // A valid model does not matter unless it is asked for.
        let model = artifact("models/artifacts/scheduler_mlp.onnx");
        let setup = PredictorSetup::new(PredictorMode::Heuristic, &model);
        assert!(setup.predictor.is_none() && setup.model_identity.is_none());

        let setup = PredictorSetup::new(PredictorMode::Onnx, &model);
        assert!(setup.predictor.unwrap().is_available());
        assert_eq!(setup.model_identity.unwrap().sha256.len(), 64);
    }

    #[test]
    fn unusable_models_are_reported_as_unavailable() {
        let directory = std::env::temp_dir().join(format!("ras-model-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let garbage = directory.join("garbage.onnx");
        std::fs::write(&garbage, b"not a model").unwrap();
        let empty = directory.join("empty.onnx");
        std::fs::write(&empty, b"").unwrap();
        // The real model with its output renamed: loadable, but incompatible.
        let renamed = directory.join("renamed.onnx");
        let mut bytes = std::fs::read(artifact("models/artifacts/scheduler_mlp.onnx")).unwrap();
        let (from, to) = (b"predictions", b"predictionz");
        let mut at = 0;
        while let Some(found) = bytes[at..].windows(from.len()).position(|w| w == from) {
            at += found;
            bytes[at..at + to.len()].copy_from_slice(to);
        }
        std::fs::write(&renamed, bytes).unwrap();

        let error = OnnxPredictor::load(&renamed).err().unwrap();
        assert!(error.contains("incompatible"), "{error}");
        for path in [&garbage, &empty, &renamed, &directory.join("missing.onnx")] {
            let setup = PredictorSetup::new(PredictorMode::Onnx, &path.display().to_string());
            assert!(!setup.predictor.unwrap().is_available(), "{path:?}");
            assert!(setup.model_identity.is_none());
        }
        std::fs::remove_dir_all(&directory).unwrap();
    }
}
