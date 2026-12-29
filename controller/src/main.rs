pub mod worker {
    tonic::include_proto!("runtime.worker.v1");
}

mod adaptive;
mod channel_pool;
mod control_plane;
mod db;
mod job_service;
mod jobs;
mod metrics;
mod offload;
mod predictor;
mod registry;
mod task_loop;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use db::PersistenceClient;
use metrics::{ControllerMetrics, DEFAULT_CONTROLLER_METRICS_PORT};
use predictor::PredictorSetup;
use scheduler_core::{SchedulingObjectives, Workload};

use tokio::sync::mpsc;
use tonic::transport::Server;
use uuid::Uuid;

use adaptive::{AdaptiveConfig, AdaptiveScheduler};
use channel_pool::ChannelPool;
use control_plane::ControlPlaneApi;
use job_service::JobApi;
use offload::{OffloadConfig, OffloadCoordinator, SchedulerSetup};
use registry::{DEFAULT_HEARTBEAT_INTERVAL_SECONDS, DEFAULT_LEASE_SECONDS, WorkerRegistry};
use task_loop::{DEFAULT_TASK_RETRY_INTERVAL_SECONDS, TaskLoop};

use worker::control_plane_service_server::ControlPlaneServiceServer;
use worker::job_service_server::JobServiceServer;

/// Default listening address for the master control plane.
///
/// Bound to all interfaces so workers can reach the master over the wireless
/// LAN. See `docs/phase1-wlan-setup.md` for the required firewall scoping.
const DEFAULT_CONTROL_PLANE_BIND_ADDR: &str = "0.0.0.0:50060";
const DEFAULT_METRICS_BIND_HOST: &str = "0.0.0.0";

fn env_u32(key: &str, default: u32) -> u32 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

/// Whether the built-in producer of synthetic tasks runs. Turn it off to watch
/// offloaded jobs without unrelated tasks competing for the workers.
fn synthetic_tasks_enabled() -> bool {
    !std::env::var("SYNTHETIC_TASKS").is_ok_and(|v| v.trim().eq_ignore_ascii_case("false"))
}

/// Seconds between printed registry summaries.
const REGISTRY_STATUS_INTERVAL_TICKS: u64 = 30;

/// Print which workers the master knows about and how each profile was obtained.
///
/// This is the master-side availability view for a multi-node run, where worker
/// logs live on other laptops.
async fn report_registry_status(registry: &WorkerRegistry, channels: &ChannelPool) {
    let now = Utc::now();
    let workers = registry.all().await;

    if workers.is_empty() {
        println!("[REGISTRY] No workers registered yet.");
        return;
    }

    if channels.is_empty().await {
        println!(
            "[REGISTRY] {} worker(s) known, no pooled channels yet:",
            workers.len()
        );
    } else {
        println!(
            "[REGISTRY] {} worker(s) known, {} pooled channel(s):",
            workers.len(),
            channels.len().await
        );
    }

    for worker in workers {
        let heartbeat_age_s = now
            .signed_duration_since(worker.last_heartbeat_at)
            .num_seconds();

        let state = if worker.session_token.is_none() {
            "MOVED"
        } else if !worker.lease_valid_at(now) {
            "EXPIRED"
        } else if worker.reported_available {
            "LIVE"
        } else {
            "UNAVAILABLE"
        };

        println!(
            "  {:<14} {:<12} grpc={} metrics={} agent={} last_heartbeat={}s ago",
            worker.profile.worker_id,
            state,
            worker.endpoint.grpc_uri(),
            worker.endpoint.metrics_uri(),
            if worker.agent_version.is_empty() {
                "unknown"
            } else {
                worker.agent_version.as_str()
            },
            heartbeat_age_s,
        );

        let non_measured = worker.provenance.non_measured_fields();
        if !non_measured.is_empty() {
            println!(
                "      profile values NOT measured (estimated or configured): {}",
                non_measured.join(", ")
            );
        }
    }
}

/// Withdraw workers whose heartbeat lease lapsed and keep the gauges current.
async fn run_lease_reaper(
    registry: Arc<WorkerRegistry>,
    channels: Arc<ChannelPool>,
    controller_metrics: Arc<ControllerMetrics>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    let mut ticks: u64 = 0;

    loop {
        interval.tick().await;
        let now = Utc::now();

        for worker_id in registry.expire_stale(now).await {
            eprintln!(
                "[CONTROL-PLANE] Worker {worker_id} heartbeat lease expired; withdrawn from scheduling"
            );
            controller_metrics.record_lease_expiration(&worker_id);
            channels.evict(&worker_id).await;
        }

        let counts = registry.counts(now).await;
        controller_metrics.set_registry_counts(counts.registered, counts.live);

        ticks = ticks.wrapping_add(1);
        if ticks.is_multiple_of(REGISTRY_STATUS_INTERVAL_TICKS) {
            report_registry_status(&registry, &channels).await;
        }
    }
}

/// Identify one controller run, so task ids stay unique across restarts.
///
/// `task_id` is the primary key of the `tasks` table and the sequence restarts
/// at 1 with every run. The timestamp keeps runs readable and sortable; the
/// random part separates runs started within the same second.
fn new_run_id() -> String {
    let random = Uuid::new_v4().simple().to_string();
    format!("{}-{}", Utc::now().format("%Y%m%dT%H%M%SZ"), &random[..12])
}

/// The simulated workload at `sequence`, cycling through the four task kinds.
fn generate_workload(run_id: &str, sequence: u64) -> Workload {
    let (
        task_kind,
        workload_size,
        memory_required_mb,
        memory_traffic_bytes,
        input_size_bytes,
        requires_gpu,
    ) = match sequence % 4 {
        0 => (
            scheduler_core::TaskKind::GpuBound,
            2_000_000,
            2048,
            100_000_000,
            4_000_000,
            true,
        ),
        1 => (
            scheduler_core::TaskKind::CpuBound,
            1_000_000,
            512,
            1_000_000,
            1_000_000,
            false,
        ),
        2 => (
            scheduler_core::TaskKind::MemoryBound,
            3_000_000,
            4096,
            500_000_000,
            2_000_000,
            false,
        ),
        _ => (
            scheduler_core::TaskKind::NetworkBound,
            1_500_000,
            1024,
            2_000_000,
            8_000_000,
            false,
        ),
    };

    Workload {
        task_id: format!("dynamic-task-{run_id}-{sequence:04}"),
        task_kind,
        workload_size,
        memory_required_mb,
        memory_traffic_bytes,
        input_size_bytes,
        requires_gpu,
    }
}

/// Simulated incoming workload producer.
fn spawn_task_producer(run_id: String, task_tx: mpsc::Sender<Workload>) {
    tokio::spawn(async move {
        let mut sequence: u64 = 1;

        loop {
            let workload = generate_workload(&run_id, sequence);

            println!("\n[PRODUCER] New task arrived: {}", workload.task_id);

            if task_tx.send(workload).await.is_err() {
                break;
            }

            sequence += 1;

            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        }
    });
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("RUNTIME-AWARE MULTI-OBJECTIVE SCHEDULER");
    println!("======================================");
    println!("Dynamic scheduling mode: ACTIVE");

    let controller_metrics = Arc::new(ControllerMetrics::new()?);

    let metrics_addr: SocketAddr = match std::env::var("CONTROLLER_METRICS_BIND_ADDR") {
        Ok(addr) if !addr.trim().is_empty() => addr.trim().parse()?,
        _ => {
            let metrics_port: u16 = std::env::var("CONTROLLER_METRICS_PORT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(DEFAULT_CONTROLLER_METRICS_PORT);
            format!("{DEFAULT_METRICS_BIND_HOST}:{metrics_port}").parse()?
        }
    };
    tokio::spawn(metrics::serve_metrics(
        Arc::clone(&controller_metrics),
        metrics_addr,
    ));

    // Master control plane: workers register and heartbeat here.
    let lease_seconds = env_u32("WORKER_LEASE_SECONDS", DEFAULT_LEASE_SECONDS);
    let heartbeat_interval_seconds = env_u32(
        "HEARTBEAT_INTERVAL_SECONDS",
        DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
    );

    if heartbeat_interval_seconds >= lease_seconds {
        eprintln!(
            "WARNING: HEARTBEAT_INTERVAL_SECONDS ({heartbeat_interval_seconds}) is not shorter than \
             WORKER_LEASE_SECONDS ({lease_seconds}); workers will expire between heartbeats."
        );
    }

    let worker_registry = Arc::new(WorkerRegistry::new(
        lease_seconds,
        heartbeat_interval_seconds,
    ));
    let channels = Arc::new(ChannelPool::with_defaults());

    let PredictorSetup {
        predictor,
        model_identity,
    } = PredictorSetup::from_env();
    let scheduler = SchedulerSetup {
        predictor,
        model_identity,
        objectives: SchedulingObjectives {
            execution_time_weight: 0.8,
            energy_weight: 0.1,
            network_weight: 0.1,
        },
    };
    let persistence = PersistenceClient::from_env(Arc::clone(&controller_metrics)).await;

    // Phase 3: what is observed at run time, for tasks and offloaded jobs alike.
    let adaptive_config = AdaptiveConfig::from_env();
    println!(
        "Adaptive scheduling: {}",
        if adaptive_config.enabled {
            "enabled"
        } else {
            "disabled"
        }
    );
    let adaptive = Arc::new(AdaptiveScheduler::new(
        adaptive_config,
        Arc::clone(&controller_metrics),
    ));

    // Phase 2: jobs owned by workers, offloaded in part to other workers.
    let coordinator = Arc::new(OffloadCoordinator::new(
        Arc::clone(&worker_registry),
        Arc::clone(&channels),
        Arc::clone(&controller_metrics),
        persistence.clone(),
        scheduler.clone(),
        OffloadConfig::from_env(),
        Arc::clone(&adaptive),
    ));
    tokio::spawn(Arc::clone(&coordinator).run_sweeper());

    let control_plane_addr: SocketAddr = std::env::var("CONTROL_PLANE_BIND_ADDR")
        .unwrap_or_else(|_| DEFAULT_CONTROL_PLANE_BIND_ADDR.to_string())
        .parse()?;

    let control_plane = ControlPlaneApi::new(
        Arc::clone(&worker_registry),
        Arc::clone(&channels),
        Arc::clone(&controller_metrics),
    );

    let job_api = JobApi::new(
        Arc::clone(&worker_registry),
        Arc::clone(&controller_metrics),
        coordinator,
    );

    tokio::spawn(async move {
        println!("Master control plane listening on {control_plane_addr}");
        if let Err(error) = Server::builder()
            .add_service(ControlPlaneServiceServer::new(control_plane))
            .add_service(JobServiceServer::new(job_api))
            .serve(control_plane_addr)
            .await
        {
            eprintln!("Master control plane server failed: {error}");
        }
    });

    tokio::spawn(run_lease_reaper(
        Arc::clone(&worker_registry),
        Arc::clone(&channels),
        Arc::clone(&controller_metrics),
    ));

    println!("Worker lease: {lease_seconds}s, heartbeat interval: {heartbeat_interval_seconds}s");
    println!("Awaiting dynamic worker registrations.");

    let retry_interval = Duration::from_secs(u64::from(env_u32(
        "TASK_RETRY_INTERVAL_SECONDS",
        DEFAULT_TASK_RETRY_INTERVAL_SECONDS,
    )));

    let (task_tx, task_rx) = mpsc::channel::<Workload>(32);

    let run_id = new_run_id();
    println!("Controller run: {run_id}");

    // Keeping the sender alive keeps the scheduling loop, and so the master, up.
    let _task_source = task_tx.clone();
    if synthetic_tasks_enabled() {
        spawn_task_producer(run_id, task_tx);
    } else {
        println!("Synthetic task producer: disabled");
    }

    // Continuous scheduling loop. Tasks without a suitable worker are deferred.
    let task_loop = TaskLoop::new(
        worker_registry,
        channels,
        controller_metrics,
        persistence,
        scheduler.predictor,
        scheduler.model_identity,
        scheduler.objectives,
        retry_interval,
        adaptive,
    );
    task_loop.run(task_rx).await;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use scheduler_core::TaskKind;
    use std::collections::HashSet;

    #[test]
    fn task_ids_never_repeat_across_controller_runs() {
        let runs: Vec<String> = (0..50).map(|_| new_run_id()).collect();
        let ids: HashSet<String> = runs
            .iter()
            .flat_map(|run| (1..=20).map(|sequence| generate_workload(run, sequence).task_id))
            .collect();

        assert_eq!(ids.len(), 50 * 20);
        assert!(ids.iter().all(|id| id.starts_with("dynamic-task-")));
    }

    #[test]
    fn generated_workloads_keep_their_order_and_parameters() {
        let expected = [
            (TaskKind::CpuBound, 1_000_000, 512, 1_000_000, 1_000_000),
            (
                TaskKind::MemoryBound,
                3_000_000,
                4096,
                500_000_000,
                2_000_000,
            ),
            (
                TaskKind::NetworkBound,
                1_500_000,
                1024,
                2_000_000,
                8_000_000,
            ),
            (TaskKind::GpuBound, 2_000_000, 2048, 100_000_000, 4_000_000),
        ];

        for sequence in 1..=8_u64 {
            let w = generate_workload("run", sequence);
            assert_eq!(w.task_id, format!("dynamic-task-run-{sequence:04}"));
            assert_eq!(
                (
                    w.task_kind,
                    w.workload_size,
                    w.memory_required_mb,
                    w.memory_traffic_bytes,
                    w.input_size_bytes
                ),
                expected[(sequence as usize - 1) % 4]
            );
            assert_eq!(w.requires_gpu, w.task_kind == TaskKind::GpuBound);
        }
    }
}
