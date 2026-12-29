pub mod worker {
    tonic::include_proto!("runtime.worker.v1");
}

mod active_tasks;
mod benchmark;
mod job_client;
mod job_owner;
mod master_client;
mod metrics;
mod partition;
mod real_executor;
mod simulator;
#[cfg(test)]
mod stub_master;
mod subtask_executor;
mod windows_telemetry;

use std::{
    env,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use active_tasks::ActiveTaskGuard;
use benchmark::Benchmark;
use job_client::{MasterLink, SessionHandle};
use job_owner::{JobOutcome, JobOwner, JobSpec, PartSource};
use master_client::{
    AGENT_VERSION, MasterSessionConfig, WorkerRuntimeSnapshot, connect_channel,
    detect_advertised_host, run_master_session,
};
use metrics::WorkerMetrics;
use real_executor::execute_real_workload;
use scheduler_core::offload::MAX_JOB_RECORDS;
use scheduler_core::{
    MAX_TELEMETRY_AGE, NodeProfile, NodeTelemetry, TaskKind, WorkerKind, Workload,
    scheduler::estimate_execution_time,
};
use simulator::SimulatedWorker;
use subtask_executor::SubtaskExecutor;
use windows_telemetry::{
    WindowsTelemetryCollector, total_physical_memory_mb, total_physical_memory_mb_measured,
};

use tonic::transport::Server;
use tonic::{Request, Response, Status};

use worker::worker_service_server::{WorkerService, WorkerServiceServer};

use worker::{
    AssignmentAck, JobKind, ProfileProvenance, RegisterWorkerRequest, RegisterWorkerResponse,
    SubtaskAssignment, TaskRequest, TaskResponse, TelemetryRequest, TelemetryResponse,
    TelemetrySnapshot, ValueSource, WorkerStatusRequest, WorkerStatusResponse,
};

/// Opt-in for the legacy `WorkerService.ReportTelemetry` RPC.
///
/// That RPC lets its caller overwrite this worker's telemetry, which then feeds
/// scheduling decisions and Prometheus. Since workers now bind to all interfaces
/// so the master can reach them over the wireless LAN, it is refused by default
/// and must be enabled explicitly for local development. Runtime telemetry
/// normally flows the other way, pushed to the master over `ControlPlaneService`
/// authenticated by the session token.
const ALLOW_LEGACY_TELEMETRY_RPC_ENV: &str = "WORKER_ALLOW_LEGACY_TELEMETRY_RPC";

/// Human-readable provenance, so startup logs never imply a value was measured
/// when it was not.
fn provenance_label(raw: i32) -> &'static str {
    match ValueSource::try_from(raw) {
        Ok(ValueSource::Measured) => "measured",
        Ok(ValueSource::Estimated) => "estimated, not measured",
        Ok(ValueSource::Configured) => "operator-configured",
        _ => "unspecified",
    }
}

enum TelemetrySource {
    Simulated(SimulatedWorker),
    Real(WindowsTelemetryCollector),
}

impl TelemetrySource {
    /// Read the current values, or say which of them could not be read.
    fn sample(
        &mut self,
        available: bool,
        active_tasks: u32,
    ) -> Result<NodeTelemetry, &'static str> {
        match self {
            Self::Simulated(sim) => {
                let mut t = sim.sample();
                t.available = available;
                Ok(t)
            }
            Self::Real(win) => win.sample(available, active_tasks),
        }
    }
}

const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

struct TelemetrySample {
    telemetry: NodeTelemetry,
    /// Taken before the first value was read, so the age is never understated.
    started_at: Instant,
}

struct WorkerState {
    profile: NodeProfile,
    telemetry_source: TelemetrySource,
    /// The last sample that succeeded, however old. `None` until there is one.
    latest_sample: Option<TelemetrySample>,
    metrics: Arc<WorkerMetrics>,
    available: bool,
    active_tasks: u32,
}

impl WorkerState {
    /// Take a new sample. If that fails, the previous one stays and keeps aging.
    fn refresh_telemetry(&mut self) -> Result<(), &'static str> {
        let started_at = Instant::now();
        let sampled = self
            .telemetry_source
            .sample(self.available, self.active_tasks);
        let result = sampled.map(|telemetry| {
            self.latest_sample = Some(TelemetrySample {
                telemetry,
                started_at,
            });
        });
        self.publish_metrics();
        result
    }

    /// The latest sample and its age, unless it is too old to be used.
    fn fresh_telemetry(&self) -> Option<(&NodeTelemetry, Duration)> {
        let sample = self.latest_sample.as_ref()?;
        let age = sample.started_at.elapsed();
        (age <= MAX_TELEMETRY_AGE).then_some((&sample.telemetry, age))
    }

    /// Power to assume for the energy estimate of finished work. Without any
    /// sample that is the idle power, a lower bound.
    fn assumed_power_watts(&self) -> f64 {
        self.latest_sample
            .as_ref()
            .map_or(self.profile.idle_power_watts, |s| {
                s.telemetry.estimated_power_watts
            })
    }

    /// What the master is told. Without fresh telemetry the worker keeps its
    /// lease, but is not available for work.
    fn runtime_snapshot(&self) -> WorkerRuntimeSnapshot {
        let telemetry = self.fresh_telemetry().map(|(t, _)| t.clone());
        WorkerRuntimeSnapshot {
            available: self.available && telemetry.is_some(),
            telemetry,
            active_tasks: self.active_tasks,
        }
    }

    fn publish_metrics(&self) {
        let kind = self.profile.worker_kind;
        match self.fresh_telemetry() {
            Some((telemetry, _)) => {
                self.metrics
                    .update_telemetry(kind, telemetry, self.active_tasks);
            }
            None => {
                self.metrics
                    .mark_unavailable(kind, &self.profile.worker_id, self.active_tasks);
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct WorkerGrpcService {
    pub(crate) state: Arc<Mutex<WorkerState>>,
    /// Whether the legacy inbound telemetry RPC is permitted. Off by default.
    allow_legacy_telemetry_rpc: bool,
    /// Absent when no master is configured; there is then nobody to work for.
    subtasks: Option<SubtaskExecutor>,
}

#[tonic::async_trait]
impl WorkerService for WorkerGrpcService {
    /// Legacy self-check retained for contract compatibility.
    ///
    /// Real registration is performed by this worker against the master's
    /// `ControlPlaneService`; this RPC does not register anything with anyone and
    /// so returns no session or lease.
    async fn register_worker(
        &self,
        request: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        let request = request.into_inner();

        let state = self.state.lock().unwrap();

        let accepted = request.worker_id == state.profile.worker_id;

        Ok(Response::new(RegisterWorkerResponse {
            accepted,
            message: if accepted {
                "Worker identity confirmed; registration is handled by the master control plane"
                    .into()
            } else {
                "Worker ID mismatch".into()
            },
            session_token: String::new(),
            lease_seconds: 0,
            heartbeat_interval_seconds: 0,
            observed_host: String::new(),
        }))
    }

    async fn report_telemetry(
        &self,
        request: Request<TelemetryRequest>,
    ) -> Result<Response<TelemetryResponse>, Status> {
        // This RPC overwrites the telemetry that feeds scheduling decisions and
        // Prometheus. The worker listens on all interfaces, so it is refused
        // unless explicitly enabled for local development.
        if !self.allow_legacy_telemetry_rpc {
            return Err(Status::permission_denied(format!(
                "WorkerService.ReportTelemetry is disabled; workers push telemetry to the master \
                 over ControlPlaneService. Set {ALLOW_LEGACY_TELEMETRY_RPC_ENV}=true to enable it \
                 for local development only."
            )));
        }

        let t = request.into_inner();

        let mut state = self.state.lock().unwrap();

        if t.worker_id != state.profile.worker_id {
            return Err(Status::not_found("Unknown worker"));
        }

        let telemetry = NodeTelemetry {
            worker_id: t.worker_id,
            available: t.available,
            cpu_utilization: t.cpu_utilization,
            memory_utilization: t.memory_utilization,
            memory_bandwidth_utilization: t.memory_bandwidth_utilization,
            gpu_utilization: t.gpu_utilization,
            network_latency_ms: t.network_latency_ms,
            network_bandwidth_mbps: t.network_bandwidth_mbps,
            queue_length: t.queue_length,
            estimated_power_watts: t.estimated_power_watts,
        };
        // How old the caller's values are is unknown, one more reason why this is
        // for development only.
        state.latest_sample = Some(TelemetrySample {
            telemetry,
            started_at: Instant::now(),
        });
        state.publish_metrics();

        Ok(Response::new(TelemetryResponse {
            accepted: true,
            message: "Telemetry updated".into(),
        }))
    }

    async fn execute_task(
        &self,
        request: Request<TaskRequest>,
    ) -> Result<Response<TaskResponse>, Status> {
        let task = request.into_inner();

        let (
            worker_id,
            worker_kind,
            workload,
            estimated_power_watts,
            simulated_duration_ms,
            metrics,
            active_task,
        ) = {
            let mut state = self.state.lock().unwrap();

            if !state.available {
                return Err(Status::unavailable("Worker unavailable"));
            }

            if task.requires_gpu && !state.profile.has_gpu {
                return Err(Status::failed_precondition("GPU required but unavailable"));
            }

            if task.memory_required_mb > state.profile.memory_mb {
                return Err(Status::resource_exhausted("Insufficient worker memory"));
            }

            let task_kind = match task.task_type.as_str() {
                "CpuBound" => TaskKind::CpuBound,
                "MemoryBound" => TaskKind::MemoryBound,
                "NetworkBound" => TaskKind::NetworkBound,
                "GpuBound" => TaskKind::GpuBound,
                _ => return Err(Status::invalid_argument("Unknown task type")),
            };

            let workload = Workload {
                task_id: task.task_id.clone(),
                task_kind,
                workload_size: task.workload_size,
                memory_required_mb: task.memory_required_mb,
                memory_traffic_bytes: task.memory_traffic_bytes,
                input_size_bytes: task.input_size_bytes,
                requires_gpu: task.requires_gpu,
            };

            workload.validate().map_err(Status::invalid_argument)?;

            let simulated_duration_ms = if state.profile.worker_kind == WorkerKind::Simulated {
                let sample = state
                    .latest_sample
                    .as_ref()
                    .ok_or_else(|| Status::unavailable("no telemetry yet"))?;
                estimate_execution_time(&state.profile, &sample.telemetry, &workload)
            } else {
                0.0
            };

            let estimated_power_watts = state.assumed_power_watts();
            let worker_kind = state.profile.worker_kind;
            let worker_id = state.profile.worker_id.clone();
            let metrics = Arc::clone(&state.metrics);

            let active_task = ActiveTaskGuard::acquire(&self.state, &mut state);

            (
                worker_id,
                worker_kind,
                workload,
                estimated_power_watts,
                simulated_duration_ms,
                metrics,
                active_task,
            )
        };

        let task_kind = workload.task_kind;
        let (execution_time_ms, message) = match worker_kind {
            WorkerKind::Simulated => {
                tokio::time::sleep(Duration::from_secs_f64(
                    (simulated_duration_ms / 1000.0).max(0.001),
                ))
                .await;
                drop(active_task);
                (
                    simulated_duration_ms,
                    "Task executed successfully [SIMULATED]".to_string(),
                )
            }
            WorkerKind::Real => {
                let result = match tokio::task::spawn_blocking(move || {
                    let _active_task = active_task;
                    execute_real_workload(&workload)
                })
                .await
                {
                    Ok(res) => res,
                    Err(e) => {
                        metrics.record_execution(
                            &worker_id,
                            worker_kind,
                            task_kind,
                            0.0,
                            0.0,
                            false,
                        );
                        return Err(Status::internal(format!(
                            "Real worker task join error: {e}"
                        )));
                    }
                };

                (
                    result.execution_time_ms,
                    format!(
                        "Task executed on real Windows CPU [REAL] (checksum=0x{:016x}, actual_duration_ms={:.3}, energy_note=power_telemetry_estimate)",
                        result.checksum, result.execution_time_ms
                    ),
                )
            }
        };

        let estimated_energy_joules = estimated_power_watts * execution_time_ms / 1000.0;
        metrics.record_execution(
            &worker_id,
            worker_kind,
            task_kind,
            execution_time_ms,
            estimated_energy_joules,
            true,
        );

        // Best effort: right after the periodic sample there may be nothing new.
        let _ = self.state.lock().unwrap().refresh_telemetry();

        Ok(Response::new(TaskResponse {
            task_id: task.task_id,
            success: true,
            execution_time_ms,
            estimated_energy_joules,
            message,
        }))
    }

    async fn assign_subtask(
        &self,
        request: Request<SubtaskAssignment>,
    ) -> Result<Response<AssignmentAck>, Status> {
        let executor = self
            .subtasks
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("this worker has no master"))?;
        Ok(Response::new(executor.assign(request.into_inner())?))
    }

    async fn get_worker_status(
        &self,
        request: Request<WorkerStatusRequest>,
    ) -> Result<Response<WorkerStatusResponse>, Status> {
        let request = request.into_inner();

        let state = self.state.lock().unwrap();

        if request.worker_id != state.profile.worker_id {
            return Err(Status::not_found("Unknown worker"));
        }

        Ok(Response::new(WorkerStatusResponse {
            worker_id: state.profile.worker_id.clone(),
            available: state.available,
            active_tasks: state.active_tasks,
            status: if state.available {
                "ONLINE".into()
            } else {
                "OFFLINE".into()
            },
        }))
    }

    async fn get_telemetry(
        &self,
        request: Request<WorkerStatusRequest>,
    ) -> Result<Response<TelemetrySnapshot>, Status> {
        let request = request.into_inner();

        let state = self.state.lock().unwrap();

        if request.worker_id != state.profile.worker_id {
            return Err(Status::not_found("Unknown worker"));
        }

        let (t, age) = state
            .fresh_telemetry()
            .ok_or_else(|| Status::unavailable("no fresh telemetry"))?;

        Ok(Response::new(TelemetrySnapshot {
            worker_id: t.worker_id.clone(),
            available: t.available,
            cpu_utilization: t.cpu_utilization,
            memory_utilization: t.memory_utilization,
            memory_bandwidth_utilization: t.memory_bandwidth_utilization,
            gpu_utilization: t.gpu_utilization,
            network_latency_ms: t.network_latency_ms,
            network_bandwidth_mbps: t.network_bandwidth_mbps,
            queue_length: t.queue_length,
            estimated_power_watts: t.estimated_power_watts,
            sample_age_ms: Some(age.as_micros().div_ceil(1000) as u64),
        }))
    }
}

/// A demonstration job for this worker to own, from the environment.
///
/// `JOB_KIND` selects it; without it the worker owns no job.
struct JobRequest {
    spec: JobSpec,
    start_delay: Duration,
    compare_with_local: bool,
}

fn job_request_from_env() -> Result<Option<JobRequest>, String> {
    fn number<T: std::str::FromStr>(key: &str, default: T) -> Result<T, String> {
        match env::var(key) {
            Ok(raw) => raw
                .trim()
                .parse()
                .map_err(|_| format!("{key}='{raw}' is not a valid number")),
            Err(_) => Ok(default),
        }
    }

    let Ok(kind) = env::var("JOB_KIND") else {
        return Ok(None);
    };
    let kind = match kind.trim().to_ascii_lowercase().as_str() {
        "" => return Ok(None),
        "iterated_hash" => JobKind::IteratedHash,
        "hash_chain" => JobKind::HashChain,
        other => {
            return Err(format!(
                "Invalid JOB_KIND '{other}'. Expected 'iterated_hash' or 'hash_chain'."
            ));
        }
    };
    let records: u64 = number("JOB_RECORDS", 20_000)?;
    let rounds: u32 = number("JOB_ROUNDS", 200_000)?;
    if !(1..=MAX_JOB_RECORDS).contains(&records) || rounds == 0 {
        return Err(format!(
            "JOB_RECORDS must be 1 to {MAX_JOB_RECORDS} and JOB_ROUNDS at least 1"
        ));
    }
    Ok(Some(JobRequest {
        spec: JobSpec::sample(kind, records, rounds),
        start_delay: Duration::from_secs(number("JOB_START_DELAY_SECONDS", 5)?),
        compare_with_local: env::var("JOB_COMPARE_LOCAL")
            .is_ok_and(|v| v.trim().eq_ignore_ascii_case("true")),
    }))
}

/// Run the requested job and print where each part was computed.
async fn run_requested_job(owner: JobOwner, request: JobRequest) {
    tokio::time::sleep(request.start_delay).await;
    let reference = request.spec.clone();

    let outcome = match owner.run(request.spec).await {
        Ok(outcome) => outcome,
        Err(error) => return eprintln!("[JOB] FAILED: {error}"),
    };
    print_job_outcome(&outcome);

    if request.compare_with_local {
        // On this otherwise idle worker, one thread, like every part above.
        let started = std::time::Instant::now();
        let local = tokio::task::spawn_blocking(move || {
            partition::execute(reference.kind, reference.rounds, &reference.input)
        })
        .await;
        let local_ms = started.elapsed().as_secs_f64() * 1000.0;
        println!(
            "[JOB] {} comparison: {} local-only run took {local_ms:.0} ms (measured), speedup {:.2}x",
            outcome.job_id,
            if matches!(&local, Ok(Ok(result)) if *result == outcome.result) {
                "RESULT IDENTICAL,"
            } else {
                "RESULT DIFFERS,"
            },
            local_ms / (outcome.elapsed.as_secs_f64() * 1000.0)
        );
    }
}

fn print_job_outcome(outcome: &JobOutcome) {
    let id = &outcome.job_id;
    for (index, source) in &outcome.parts {
        match source {
            PartSource::Remote {
                worker_id,
                execution_time_ms,
                estimated_energy_joules,
            } => println!(
                "[JOB] {id} part {index}: executed by {worker_id} in {execution_time_ms:.0} ms \
                 (measured), {estimated_energy_joules:.1} J (estimated, not measured)"
            ),
            PartSource::Recovered(reason) => {
                println!("[JOB] {id} part {index}: recovered by origin: {reason}");
            }
        }
    }
    let checksum: String = scheduler_core::offload::payload_sha256(&outcome.result)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let estimate = outcome.plan.as_ref().map_or(0.0, |p| p.estimated_local_ms);
    println!(
        "[JOB] {id} COMPLETED in {:.0} ms (estimated local-only: {estimate:.0} ms), {}, sha256={checksum}",
        outcome.elapsed.as_secs_f64() * 1000.0,
        if outcome.confirmed_by_master {
            "confirmed by master"
        } else {
            "NOT confirmed by master"
        }
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let worker_kind = match env::var("WORKER_KIND")
        .unwrap_or_else(|_| "simulated".into())
        .to_ascii_lowercase()
        .as_str()
    {
        "real" => WorkerKind::Real,
        "simulated" => WorkerKind::Simulated,
        other => {
            return Err(
                format!("Invalid WORKER_KIND '{other}'. Expected 'simulated' or 'real'.").into(),
            );
        }
    };

    let default_id = if worker_kind == WorkerKind::Real {
        "real-win-01"
    } else {
        "sim-cpu-01"
    };
    let default_port = if worker_kind == WorkerKind::Real {
        "50054"
    } else {
        "50051"
    };

    let worker_id = env::var("WORKER_ID").unwrap_or_else(|_| default_id.into());

    let port: u16 = env::var("WORKER_PORT")
        .unwrap_or_else(|_| default_port.into())
        .parse()?;

    // Hardware profile, with the provenance of each value group recorded
    // alongside it. Only values genuinely read from the operating system are
    // reported as measured; model defaults are reported as estimates and
    // operator overrides as configuration. Estimates are never labelled as
    // measurements.
    let measured_cores = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .ok();
    let (cpu_cores, cpu_cores_source) = match env::var("WORKER_CPU_CORES")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
    {
        Some(value) => (value, ValueSource::Configured),
        None => match (worker_kind, measured_cores) {
            (WorkerKind::Real, Some(cores)) => (cores, ValueSource::Measured),
            (WorkerKind::Real, None) => (8, ValueSource::Estimated),
            // A simulated worker's core count describes no physical machine.
            (WorkerKind::Simulated, _) => (8, ValueSource::Estimated),
        },
    };

    let measured_memory_mb = total_physical_memory_mb_measured();
    let (memory_mb, memory_mb_source) = match env::var("WORKER_MEMORY_MB")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        Some(value) => (value, ValueSource::Configured),
        None => match (worker_kind, measured_memory_mb) {
            (WorkerKind::Real, Some(mb)) => (mb, ValueSource::Measured),
            (WorkerKind::Real, None) => (total_physical_memory_mb(), ValueSource::Estimated),
            (WorkerKind::Simulated, _) => (16_384, ValueSource::Estimated),
        },
    };

    let gpu_configured =
        env::var("WORKER_HAS_GPU").is_ok() || env::var("WORKER_GPU_MEMORY_MB").is_ok();

    let has_gpu = env::var("WORKER_HAS_GPU")
        .unwrap_or_else(|_| "false".into())
        .parse::<bool>()?;

    let gpu_memory_mb: u64 = env::var("WORKER_GPU_MEMORY_MB")
        .unwrap_or_else(|_| "0".into())
        .parse()?;

    let provenance = ProfileProvenance {
        cpu_cores: cpu_cores_source as i32,
        memory_mb: memory_mb_source as i32,
        // No memory-bandwidth benchmark is run; this is a model default.
        memory_bandwidth_gbps: ValueSource::Estimated as i32,
        // Power figures are model defaults, not physical power measurements.
        power_watts: ValueSource::Estimated as i32,
        gpu: if gpu_configured {
            ValueSource::Configured
        } else {
            ValueSource::Estimated
        } as i32,
        // Baseline link latency and bandwidth are model defaults, not measured.
        network_baseline: ValueSource::Estimated as i32,
    };

    let profile = NodeProfile {
        worker_id: worker_id.clone(),
        worker_kind,
        cpu_cores,
        memory_mb,
        memory_bandwidth_gbps: 40.0,
        has_gpu,
        gpu_memory_mb,
        gpu_compute_units: if has_gpu { 40 } else { 0 },
        idle_power_watts: 35.0,
        max_power_watts: 120.0,
        base_latency_ms: 2.0,
        base_bandwidth_mbps: 1000.0,
    };

    profile.validate()?;

    let telemetry_source = match worker_kind {
        WorkerKind::Simulated => TelemetrySource::Simulated(SimulatedWorker::new(profile.clone())?),
        WorkerKind::Real => TelemetrySource::Real(WindowsTelemetryCollector::new(profile.clone())),
    };

    let worker_metrics = Arc::new(WorkerMetrics::new()?);

    // Bind to all interfaces by default so the master can reach this worker over
    // the wireless LAN. Firewall scoping is documented in
    // docs/phase1-wlan-setup.md and is what actually restricts who may connect.
    let bind_host = env::var("WORKER_BIND_ADDR")
        .ok()
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "0.0.0.0".into());

    let metrics_port: u16 = env::var("WORKER_METRICS_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(port.saturating_add(1000));
    let metrics_addr: SocketAddr = match env::var("WORKER_METRICS_BIND_ADDR") {
        Ok(addr) if !addr.trim().is_empty() => addr.trim().parse()?,
        _ => format!("{bind_host}:{metrics_port}").parse()?,
    };
    tokio::spawn(metrics::serve_metrics(
        Arc::clone(&worker_metrics),
        metrics_addr,
    ));

    let profile_for_master = profile.clone();
    let job_request = job_request_from_env()?;
    if job_request.is_some() && worker_kind != WorkerKind::Real {
        return Err(
            "JOB_KIND requires WORKER_KIND=real; a simulated worker executes nothing".into(),
        );
    }

    let benchmark = Benchmark::from_env()?;
    if benchmark.is_some() && worker_kind != WorkerKind::Real {
        return Err("BENCH_OUTPUT requires WORKER_KIND=real".into());
    }

    let state = Arc::new(Mutex::new(WorkerState {
        profile,
        telemetry_source,
        latest_sample: None,
        metrics: Arc::clone(&worker_metrics),
        available: true,
        active_tasks: 0,
    }));

    // CPU utilization is a difference between two readings, so the first sample
    // takes a moment. Without it the worker would register as unavailable.
    let mut first_sample = Err("not sampled yet");
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        first_sample = state.lock().unwrap().refresh_telemetry();
        if first_sample.is_ok() {
            break;
        }
    }
    if let Err(error) = first_sample {
        eprintln!("WARNING: {error}; this worker is unavailable until it can be sampled");
    }

    // Periodically refresh worker telemetry.
    let telemetry_state = Arc::clone(&state);

    tokio::spawn(async move {
        let first = tokio::time::Instant::now() + SAMPLE_INTERVAL;
        let mut interval = tokio::time::interval_at(first, SAMPLE_INTERVAL);
        // Samples missed during a stall cannot be made up for.
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last = first_sample;

        loop {
            interval.tick().await;

            if let Ok(mut state) = telemetry_state.lock() {
                let result = state.refresh_telemetry();
                match (last, result) {
                    (Ok(()), Err(error)) => eprintln!("WARNING: telemetry sample failed: {error}"),
                    (Err(_), Ok(())) => println!("Telemetry sampling works again"),
                    _ => {}
                }
                last = result;
            }
        }
    });

    // Register with the master control plane when one is configured. Without
    // MASTER_ADDR the worker serves WorkerService exactly as before and
    // registers with nobody, which keeps standalone operation working.
    let master_addr = env::var("MASTER_ADDR")
        .ok()
        .map(|a| a.trim().to_string())
        .filter(|a| !a.is_empty());

    let advertise_host = env::var("WORKER_ADVERTISE_HOST")
        .ok()
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty());

    let session = SessionHandle::default();
    let mut subtasks = None;

    match &master_addr {
        Some(addr) => {
            let detected = advertise_host
                .clone()
                .or_else(|| detect_advertised_host(addr));

            match &detected {
                Some(host) => println!("Advertising to master at {addr} as {host}:{port}"),
                None => eprintln!(
                    "WARNING: could not determine a local address that routes to {addr}. \
                     Set WORKER_ADVERTISE_HOST to this machine's Wi-Fi IPv4 address."
                ),
            }

            let session_config = MasterSessionConfig {
                master_addr: addr.clone(),
                profile: profile_for_master,
                advertise_host,
                grpc_port: port,
                metrics_port,
                provenance,
                session: session.clone(),
            };

            let link = MasterLink {
                worker_id: worker_id.clone(),
                session,
                channel: connect_channel(addr)?,
            };
            subtasks = Some(SubtaskExecutor::new(Arc::clone(&state), link.clone()));
            if let Some(benchmark) = benchmark {
                let owner = JobOwner::new(Arc::clone(&state), link);
                tokio::spawn(benchmark.run(owner, Arc::clone(&state)));
            } else if let Some(request) = job_request {
                let owner = JobOwner::new(Arc::clone(&state), link);
                tokio::spawn(run_requested_job(owner, request));
            }

            let snapshot_state = Arc::clone(&state);
            tokio::spawn(run_master_session(session_config, move || {
                snapshot_state
                    .lock()
                    .expect("worker state mutex poisoned while sampling for the master")
                    .runtime_snapshot()
            }));
        }
        None => {
            println!(
                "MASTER_ADDR is not set; serving WorkerService without registering with a master."
            );
            if job_request.is_some() || benchmark.is_some() {
                eprintln!(
                    "WARNING: JOB_KIND or BENCH_OUTPUT is ignored because MASTER_ADDR is not set."
                );
            }
        }
    }

    let allow_legacy_telemetry_rpc = env::var(ALLOW_LEGACY_TELEMETRY_RPC_ENV)
        .map(|v| v.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    if allow_legacy_telemetry_rpc {
        eprintln!(
            "WARNING: {ALLOW_LEGACY_TELEMETRY_RPC_ENV} is enabled. WorkerService.ReportTelemetry \
             will accept unauthenticated telemetry writes from any reachable caller. Use this for \
             local development only."
        );
    }

    let service = WorkerGrpcService {
        state,
        allow_legacy_telemetry_rpc,
        subtasks,
    };

    let address: SocketAddr = format!("{bind_host}:{port}").parse()?;

    println!("WORKER AGENT");
    println!("============");
    println!("Worker ID: {worker_id}");
    println!("Worker kind: {worker_kind:?}");
    println!("Agent version: {AGENT_VERSION}");
    println!(
        "CPU cores: {cpu_cores} ({})",
        provenance_label(provenance.cpu_cores)
    );
    println!(
        "Memory: {memory_mb} MB ({})",
        provenance_label(provenance.memory_mb)
    );
    println!("GPU: {has_gpu}");
    println!("Listening on: {address}");
    println!("Metrics on: http://{metrics_addr}/metrics");
    println!(
        "Legacy ReportTelemetry RPC: {}",
        if allow_legacy_telemetry_rpc {
            "ENABLED (development opt-in)"
        } else {
            "disabled"
        }
    );

    Server::builder()
        .add_service(WorkerServiceServer::new(service))
        .serve(address)
        .await?;

    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn test_profile(id: &str, kind: WorkerKind) -> NodeProfile {
        NodeProfile {
            worker_id: id.into(),
            worker_kind: kind,
            cpu_cores: 8,
            memory_mb: 16_384,
            memory_bandwidth_gbps: 40.0,
            has_gpu: false,
            gpu_memory_mb: 0,
            gpu_compute_units: 0,
            idle_power_watts: 35.0,
            max_power_watts: 120.0,
            base_latency_ms: 2.0,
            base_bandwidth_mbps: 1000.0,
        }
    }

    /// CPU counters that advance with every reading, at 10 % load.
    fn ticking_cpu() -> windows_telemetry::CpuReader {
        let mut readings = 0;
        Box::new(move || {
            readings += 1;
            Some((90 * readings, 95 * readings, 5 * readings))
        })
    }

    fn cpu_utilization(svc: &WorkerGrpcService) -> f64 {
        let state = svc.state.lock().unwrap();
        state
            .latest_sample
            .as_ref()
            .unwrap()
            .telemetry
            .cpu_utilization
    }

    async fn ask(svc: &WorkerGrpcService) -> Result<TelemetrySnapshot, Status> {
        let worker_id = "test-worker".into();
        svc.get_telemetry(Request::new(WorkerStatusRequest { worker_id }))
            .await
            .map(Response::into_inner)
    }

    /// Make the latest sample look as if it had been started `age` ago.
    fn age_sample(svc: &WorkerGrpcService, age: Duration) {
        let started_at = Instant::now().checked_sub(age).unwrap();
        let mut state = svc.state.lock().unwrap();
        state.latest_sample.as_mut().unwrap().started_at = started_at;
    }

    pub(crate) fn build_service(kind: WorkerKind) -> WorkerGrpcService {
        build_service_with_legacy_rpc(kind, false)
    }

    fn build_service_with_legacy_rpc(
        kind: WorkerKind,
        allow_legacy_telemetry_rpc: bool,
    ) -> WorkerGrpcService {
        let profile = test_profile("test-worker", kind);
        let telemetry_source = match kind {
            WorkerKind::Simulated => {
                TelemetrySource::Simulated(SimulatedWorker::new(profile.clone()).unwrap())
            }
            WorkerKind::Real => TelemetrySource::Real(WindowsTelemetryCollector::with_readers(
                profile.clone(),
                ticking_cpu(),
                Box::new(|| Some((16_000, 12_000))),
            )),
        };
        let mut state = WorkerState {
            profile,
            telemetry_source,
            latest_sample: None,
            metrics: Arc::new(WorkerMetrics::new().unwrap()),
            available: true,
            active_tasks: 0,
        };
        state.refresh_telemetry().unwrap();
        WorkerGrpcService {
            state: Arc::new(Mutex::new(state)),
            allow_legacy_telemetry_rpc,
            subtasks: None,
        }
    }

    fn sample_telemetry_request(worker_id: &str) -> TelemetryRequest {
        TelemetryRequest {
            worker_id: worker_id.into(),
            cpu_utilization: 0.99,
            memory_utilization: 0.5,
            gpu_utilization: 0.0,
            network_latency_ms: 1.0,
            network_bandwidth_mbps: 100.0,
            queue_length: 9,
            estimated_power_watts: 115.0,
            available: true,
            memory_bandwidth_utilization: 0.5,
            session_token: String::new(),
        }
    }

    #[tokio::test]
    async fn legacy_report_telemetry_rpc_is_refused_by_default() {
        let svc = build_service(WorkerKind::Real);

        let before = cpu_utilization(&svc);

        let status = svc
            .report_telemetry(Request::new(sample_telemetry_request("test-worker")))
            .await
            .expect_err("the legacy telemetry RPC must be refused unless opted in");

        assert_eq!(status.code(), tonic::Code::PermissionDenied);

        let after = cpu_utilization(&svc);
        assert_eq!(
            before, after,
            "a refused call must not overwrite worker telemetry"
        );
    }

    #[tokio::test]
    async fn legacy_report_telemetry_rpc_still_works_when_explicitly_enabled() {
        let svc = build_service_with_legacy_rpc(WorkerKind::Real, true);

        let response = svc
            .report_telemetry(Request::new(sample_telemetry_request("test-worker")))
            .await
            .expect("with the development opt-in the legacy RPC keeps working")
            .into_inner();

        assert!(response.accepted);
        assert_eq!(cpu_utilization(&svc), 0.99);
    }

    #[tokio::test]
    async fn legacy_register_worker_rpc_issues_no_session_or_lease() {
        let svc = build_service(WorkerKind::Real);

        let response = svc
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: "test-worker".into(),
                worker_type: "real".into(),
                cpu_cores: 8,
                memory_mb: 16_384,
                has_gpu: false,
                max_power_watts: 120.0,
                memory_bandwidth_gbps: 40.0,
                gpu_compute_units: 0,
                advertised_host: "192.168.1.21".into(),
                grpc_port: 50054,
                metrics_port: 51054,
                gpu_memory_mb: 0,
                idle_power_watts: 35.0,
                base_latency_ms: 2.0,
                base_bandwidth_mbps: 1000.0,
                provenance: None,
                agent_version: "0.1.0".into(),
            }))
            .await
            .expect("the legacy identity check should still answer")
            .into_inner();

        assert!(response.accepted);
        assert!(
            response.session_token.is_empty(),
            "only the master control plane issues sessions"
        );
        assert_eq!(response.lease_seconds, 0);
    }

    #[tokio::test]
    async fn real_worker_executes_actual_cpu_work_and_measures_duration() {
        let svc = build_service(WorkerKind::Real);
        let resp = svc
            .execute_task(Request::new(TaskRequest {
                task_id: "real-task-1".into(),
                task_type: "CpuBound".into(),
                workload_size: 400_000,
                memory_required_mb: 256,
                requires_gpu: false,
                memory_traffic_bytes: 1_000_000,
                input_size_bytes: 4096,
            }))
            .await
            .expect("Real worker execution should succeed")
            .into_inner();

        assert!(resp.success);
        assert!(resp.execution_time_ms > 0.0);
        assert!(resp.estimated_energy_joules > 0.0);
        assert!(resp.message.contains("[REAL]"));
    }

    async fn wait_for_active_tasks(svc: &WorkerGrpcService, expected: u32) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while svc.state.lock().unwrap().active_tasks != expected {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("active_tasks never became {expected}"));
    }

    #[tokio::test]
    async fn stale_telemetry_is_withheld_and_makes_the_worker_unavailable() {
        let svc = build_service(WorkerKind::Real);
        assert!(ask(&svc).await.unwrap().sample_age_ms.unwrap() < 1_000);
        assert!(svc.state.lock().unwrap().runtime_snapshot().available);

        // Still usable, and the master is told how old it is.
        age_sample(&svc, Duration::from_secs(3));
        let age = ask(&svc).await.unwrap().sample_age_ms.unwrap();
        assert!((3_000..4_500).contains(&age), "{age}");

        age_sample(&svc, MAX_TELEMETRY_AGE * 2);
        assert_eq!(
            ask(&svc).await.unwrap_err().code(),
            tonic::Code::Unavailable
        );
        let snapshot = svc.state.lock().unwrap().runtime_snapshot();
        assert!(!snapshot.available && snapshot.telemetry.is_none());

        // A new sample brings the worker back.
        svc.state.lock().unwrap().refresh_telemetry().unwrap();
        assert!(ask(&svc).await.is_ok());
        assert!(svc.state.lock().unwrap().runtime_snapshot().available);
    }

    #[tokio::test]
    async fn failed_readings_neither_replace_nor_renew_a_sample() {
        for cpu_fails in [true, false] {
            let svc = build_service(WorkerKind::Real);
            let collector = |cpu, memory| {
                TelemetrySource::Real(WindowsTelemetryCollector::with_readers(
                    test_profile("test-worker", WorkerKind::Real),
                    cpu,
                    memory,
                ))
            };
            let failing = if cpu_fails {
                collector(Box::new(|| None), Box::new(|| Some((16_000, 12_000))))
            } else {
                collector(ticking_cpu(), Box::new(|| None))
            };
            svc.state.lock().unwrap().telemetry_source = failing;

            // The last good sample stays valid, but only as long as it is fresh.
            age_sample(&svc, Duration::from_secs(3));
            assert!(svc.state.lock().unwrap().refresh_telemetry().is_err());
            assert!(ask(&svc).await.unwrap().sample_age_ms.unwrap() >= 3_000);
            age_sample(&svc, MAX_TELEMETRY_AGE * 2);
            assert!(svc.state.lock().unwrap().refresh_telemetry().is_err());
            assert!(ask(&svc).await.is_err());

            // Without any good sample there is nothing to report either.
            svc.state.lock().unwrap().latest_sample = None;
            assert!(ask(&svc).await.is_err());
            assert!(!svc.state.lock().unwrap().runtime_snapshot().available);

            svc.state.lock().unwrap().telemetry_source =
                collector(ticking_cpu(), Box::new(|| Some((16_000, 12_000))));
            svc.state.lock().unwrap().refresh_telemetry().unwrap();
            assert!(ask(&svc).await.is_ok());
        }
    }

    #[tokio::test]
    async fn time_spent_collecting_counts_towards_the_age() {
        const DELAY: Duration = Duration::from_millis(60);
        let svc = build_service(WorkerKind::Real);
        svc.state.lock().unwrap().telemetry_source =
            TelemetrySource::Real(WindowsTelemetryCollector::with_readers(
                test_profile("test-worker", WorkerKind::Real),
                ticking_cpu(),
                Box::new(|| {
                    std::thread::sleep(DELAY);
                    Some((16_000, 12_000))
                }),
            ));
        svc.state.lock().unwrap().refresh_telemetry().unwrap();
        let age = ask(&svc).await.unwrap().sample_age_ms.unwrap();
        assert!(age >= DELAY.as_millis() as u64, "{age}");
    }

    /// Dropping the future is what tonic does when the caller disconnects.
    #[tokio::test]
    async fn cancelled_execution_does_not_leak_active_tasks() {
        for kind in [WorkerKind::Simulated, WorkerKind::Real] {
            let svc = build_service(kind);
            let running = {
                let svc = svc.clone();
                tokio::spawn(async move {
                    svc.execute_task(Request::new(TaskRequest {
                        task_id: "cancelled".into(),
                        task_type: "CpuBound".into(),
                        workload_size: 40_000_000,
                        memory_required_mb: 256,
                        requires_gpu: false,
                        memory_traffic_bytes: 0,
                        input_size_bytes: 0,
                    }))
                    .await
                })
            };
            wait_for_active_tasks(&svc, 1).await;

            running.abort();
            assert!(running.await.unwrap_err().is_cancelled());

            wait_for_active_tasks(&svc, 0).await;
        }
    }

    #[tokio::test]
    async fn simulated_worker_preserves_simulated_execution_path() {
        let svc = build_service(WorkerKind::Simulated);
        let resp = svc
            .execute_task(Request::new(TaskRequest {
                task_id: "sim-task-1".into(),
                task_type: "CpuBound".into(),
                workload_size: 200_000,
                memory_required_mb: 256,
                requires_gpu: false,
                memory_traffic_bytes: 1_000_000,
                input_size_bytes: 4096,
            }))
            .await
            .expect("Simulated worker execution should succeed")
            .into_inner();

        assert!(resp.success);
        assert!(resp.execution_time_ms > 0.0);
        assert!(resp.estimated_energy_joules > 0.0);
        assert!(resp.message.contains("[SIMULATED]"));
    }

    #[test]
    fn windows_telemetry_collector_produces_valid_telemetry() {
        let profile = test_profile("real-win-01", WorkerKind::Real);
        let mut collector = WindowsTelemetryCollector::new(profile);
        // The system's CPU counters advance only every few milliseconds.
        let telemetry = (0..100)
            .find_map(|_| {
                std::thread::sleep(Duration::from_millis(10));
                collector.sample(true, 2).ok()
            })
            .expect("the system should be readable");
        assert!(telemetry.validate().is_ok());
        assert_eq!(telemetry.queue_length, 2);
    }
}
