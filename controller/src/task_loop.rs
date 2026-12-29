//! The master's scheduling loop: rank, dispatch, and defer when nothing fits.
//!
//! A task that cannot be placed is kept in memory and retried; it never ends the
//! loop and never blocks tasks that can be placed. Retries happen when a worker
//! registers or returns to a schedulable state, and otherwise once per retry
//! interval, which also picks up changes only telemetry shows (such as memory
//! being freed).
//!
//! Deferral covers tasks that were never dispatched. A dispatched task that
//! fails is recorded as a failed execution and is not retried here.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use scheduler_core::{
    MAX_TELEMETRY_AGE, NodeProfile, NodeTelemetry, SchedulingObjectives, TaskKind, Workload,
    adaptive::WorkClass,
    scheduler::{
        NO_FEASIBLE_WORKERS, ObjectivePredictor, WorkerCandidate,
        rank_workers_with_predictor_detailed,
    },
};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tonic::Status;
use tonic::transport::Channel;
use uuid::Uuid;

use crate::adaptive::{AdaptiveScheduler, Choice};
use crate::channel_pool::ChannelPool;
use crate::db::{DecisionRecordEvent, ExecutionCompletedEvent, PersistenceClient};
use crate::metrics::{ControllerMetrics, prediction_source_label, task_kind_label};
use crate::registry::{RegisteredWorker, WorkerRegistry};
use crate::worker::worker_service_client::WorkerServiceClient;
use crate::worker::{TaskRequest, TaskResponse, TelemetrySnapshot, WorkerStatusRequest};

pub const DEFAULT_TASK_RETRY_INTERVAL_SECONDS: u32 = 5;

/// How long a worker may take to report its telemetry.
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// A worker with telemetry, and how old that may be at most.
pub(crate) struct ProbedWorker {
    pub candidate: WorkerCandidate,
    /// The sample was not taken before this, by the master's own clock.
    pub sampled_after: Instant,
}

/// Bound the time a sample was taken, without knowing the worker's clock.
///
/// The worker stated the age after it received the request. Counted back from when
/// the request was sent, the sample therefore seems older than it is, never younger.
fn sampled_after(
    requested_at: Instant,
    answered_at: Instant,
    sample_age_ms: Option<u64>,
) -> Result<Instant, &'static str> {
    if answered_at.saturating_duration_since(requested_at) > PROBE_TIMEOUT {
        return Err("the answer came too late");
    }
    let age = sample_age_ms.ok_or("the age of its telemetry is unknown; update its agent")?;
    requested_at
        .checked_sub(Duration::from_millis(age))
        .filter(|sampled_after| is_fresh(*sampled_after, answered_at))
        .ok_or("its telemetry is stale")
}

/// To be asked immediately before a decision: samples age while others are awaited.
pub(crate) fn is_fresh(sampled_after: Instant, now: Instant) -> bool {
    now.saturating_duration_since(sampled_after) <= MAX_TELEMETRY_AGE
}

/// Which model artifact produced a prediction, recorded with each decision.
#[derive(Clone)]
pub struct ModelIdentity {
    pub artifact_path: String,
    pub sha256: String,
}

/// Why a task could not be dispatched yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeferReason {
    /// No worker holds a valid lease and reports itself available.
    WorkerUnavailable,
    /// Workers are registered, but none returned usable telemetry.
    TelemetryUnusable,
    /// Workers responded, but none meets this task's requirements.
    Infeasible,
}

impl DeferReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::WorkerUnavailable => "no_available_worker",
            Self::TelemetryUnusable => "no_usable_telemetry",
            Self::Infeasible => "no_feasible_worker",
        }
    }
}

struct PendingTask {
    workload: Workload,
    submitted_at: DateTime<Utc>,
}

/// A ranking that found at least one feasible worker.
struct Decision {
    /// What was ranked.
    candidates: Vec<WorkerCandidate>,
    choice: Choice,
    selected_profile: NodeProfile,
    duration_s: f64,
    decided_at: DateTime<Utc>,
}

enum Placement {
    Ready(Decision),
    Defer(DeferReason),
    /// The task itself is malformed, so no worker could ever run it.
    Reject(&'static str),
}

pub struct TaskLoop {
    registry: Arc<WorkerRegistry>,
    channels: Arc<ChannelPool>,
    metrics: Arc<ControllerMetrics>,
    persistence: PersistenceClient,
    predictor: Option<Arc<dyn ObjectivePredictor>>,
    model_identity: Option<ModelIdentity>,
    objectives: SchedulingObjectives,
    retry_interval: Duration,
    adaptive: Arc<AdaptiveScheduler>,
    deferred: VecDeque<PendingTask>,
}

impl TaskLoop {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        registry: Arc<WorkerRegistry>,
        channels: Arc<ChannelPool>,
        metrics: Arc<ControllerMetrics>,
        persistence: PersistenceClient,
        predictor: Option<Arc<dyn ObjectivePredictor>>,
        model_identity: Option<ModelIdentity>,
        objectives: SchedulingObjectives,
        retry_interval: Duration,
        adaptive: Arc<AdaptiveScheduler>,
    ) -> Self {
        Self {
            registry,
            channels,
            metrics,
            persistence,
            predictor,
            model_identity,
            objectives,
            retry_interval,
            adaptive,
            deferred: VecDeque::new(),
        }
    }

    /// Run until the task source closes and no deferred task remains.
    pub async fn run(mut self, mut task_rx: mpsc::Receiver<Workload>) {
        let registry = Arc::clone(&self.registry);
        let mut source_open = true;
        let mut retry_at = tokio::time::Instant::now() + self.retry_interval;

        while source_open || !self.deferred.is_empty() {
            let has_deferred = !self.deferred.is_empty();

            let retry = tokio::select! {
                received = task_rx.recv(), if source_open => {
                    match received {
                        Some(workload) => self.schedule_new(workload).await,
                        None => source_open = false,
                    }
                    false
                }
                () = registry.capacity_added(), if has_deferred => true,
                () = tokio::time::sleep_until(retry_at), if has_deferred => true,
            };

            if retry {
                // One dispatch per pass, so a long backlog cannot hold up new
                // arrivals. After a dispatch the next pass is due immediately;
                // after a fruitless pass it waits the full interval.
                let progressed = self.retry_deferred().await;
                retry_at = tokio::time::Instant::now();
                if !progressed {
                    retry_at += self.retry_interval;
                }
            } else if !has_deferred {
                retry_at = tokio::time::Instant::now() + self.retry_interval;
            }
        }
    }

    async fn schedule_new(&mut self, workload: Workload) {
        println!("\n======================================");
        println!("SCHEDULING TASK: {}", workload.task_id);
        println!("Task type: {:?}", workload.task_kind);
        println!("======================================");

        self.metrics.record_task_received(workload.task_kind);
        let task = PendingTask {
            workload,
            submitted_at: Utc::now(),
        };

        let candidates = match self.collect_candidates().await {
            Ok(candidates) => candidates,
            Err(reason) => return self.defer(task, reason),
        };

        match self.place(&candidates, &task.workload) {
            Placement::Ready(decision) => self.dispatch(task, decision).await,
            Placement::Defer(reason) => self.defer(task, reason),
            Placement::Reject(error) => self.reject(&task, error),
        }
    }

    /// Dispatch the oldest deferred task that now fits. Returns whether a task
    /// left the queue.
    async fn retry_deferred(&mut self) -> bool {
        let Ok(candidates) = self.collect_candidates().await else {
            return false;
        };

        let settled = self.deferred.iter().enumerate().find_map(|(index, task)| {
            match self.place(&candidates, &task.workload) {
                Placement::Ready(decision) => Some((index, Ok(decision))),
                Placement::Reject(error) => Some((index, Err(error))),
                Placement::Defer(_) => None,
            }
        });

        let Some((index, result)) = settled else {
            return false;
        };
        let Some(task) = self.deferred.remove(index) else {
            return false;
        };

        let kind = task.workload.task_kind;
        self.publish_pending(kind);

        // Deferred before any worker could be ranked, and only now found malformed.
        let decision = match result {
            Ok(decision) => decision,
            Err(error) => {
                self.reject(&task, error);
                return true;
            }
        };

        self.metrics.record_deferred_task_resumed(kind);
        println!(
            "\n[RESUMED] task={} kind={} waited_s={} pending={}",
            task.workload.task_id,
            task_kind_label(kind),
            Utc::now()
                .signed_duration_since(task.submitted_at)
                .num_seconds(),
            self.deferred.len()
        );

        self.dispatch(task, decision).await;
        true
    }

    fn defer(&mut self, task: PendingTask, reason: DeferReason) {
        let kind = task.workload.task_kind;
        self.metrics.record_task_deferred(kind, reason.as_str());
        println!(
            "[DEFERRED] task={} kind={} requires_gpu={} reason={} pending={}",
            task.workload.task_id,
            task_kind_label(kind),
            task.workload.requires_gpu,
            reason.as_str(),
            self.deferred.len() + 1
        );
        self.deferred.push_back(task);
        self.publish_pending(kind);
    }

    fn reject(&self, task: &PendingTask, error: &str) {
        let kind = task.workload.task_kind;
        self.metrics.record_task_rejected(kind);
        eprintln!(
            "[REJECTED] task={} kind={} error={error:?}",
            task.workload.task_id,
            task_kind_label(kind)
        );
    }

    fn publish_pending(&self, kind: TaskKind) {
        let pending = self
            .deferred
            .iter()
            .filter(|t| t.workload.task_kind == kind)
            .count();
        self.metrics.set_deferred_pending(kind, pending);
    }

    /// Build scheduling candidates from the live registry.
    ///
    /// Hardware profiles come from what each worker reported at registration.
    /// Telemetry is read from each worker at decision time over a reused channel.
    async fn collect_candidates(&self) -> Result<Vec<ProbedWorker>, DeferReason> {
        let workers = self.registry.schedulable(Utc::now()).await;

        if workers.is_empty() {
            return Err(DeferReason::WorkerUnavailable);
        }

        // All at once, so that a slow worker does not let the samples of the
        // others grow old.
        let mut probes = JoinSet::new();
        for registered in workers {
            let channels = Arc::clone(&self.channels);
            probes.spawn(async move {
                let started = Instant::now();
                let probe = probe_worker(&channels, &registered);
                let answer = tokio::time::timeout(PROBE_TIMEOUT, probe).await;
                if answer.is_err() {
                    eprintln!(
                        "Ignoring {}: no telemetry in time",
                        registered.profile.worker_id
                    );
                }
                let probed = answer.ok()??;
                Some((probed, started.elapsed().as_secs_f64() * 1000.0))
            });
        }
        let mut candidates = Vec::new();
        while let Some(joined) = probes.join_next().await {
            if let Ok(Some((probed, rtt_ms))) = joined {
                self.adaptive
                    .observe_link(&probed.candidate.telemetry, rtt_ms);
                candidates.push(probed);
            }
        }
        // Completion order is random; ranking ties must not be.
        candidates.sort_by(|a, b| {
            let id = |p: &ProbedWorker| p.candidate.profile.worker_id.clone();
            id(a).cmp(&id(b))
        });

        if candidates.is_empty() {
            return Err(DeferReason::TelemetryUnusable);
        }

        Ok(candidates)
    }

    /// Rank those of `probed` whose telemetry is fresh at this moment.
    fn place(&self, probed: &[ProbedWorker], workload: &Workload) -> Placement {
        let decision_start = Instant::now();
        let candidates: Vec<_> = probed
            .iter()
            .filter(|p| is_fresh(p.sampled_after, decision_start))
            .map(|p| p.candidate.clone())
            .collect();
        if candidates.is_empty() {
            return Placement::Defer(DeferReason::TelemetryUnusable);
        }
        let outcome = match rank_workers_with_predictor_detailed(
            &candidates,
            workload,
            self.objectives,
            self.predictor.as_deref(),
        ) {
            Ok(outcome) => outcome,
            Err(NO_FEASIBLE_WORKERS) => return Placement::Defer(DeferReason::Infeasible),
            Err(error) => return Placement::Reject(error),
        };
        let choice = self
            .adaptive
            .choose(&candidates, outcome, workload, self.objectives);
        let duration_s = decision_start.elapsed().as_secs_f64();

        let selected_profile = choice.outcome.estimates.first().and_then(|selected| {
            candidates
                .iter()
                .find(|c| c.profile.worker_id == selected.worker_id)
                .map(|c| c.profile.clone())
        });

        match selected_profile {
            Some(selected_profile) => Placement::Ready(Decision {
                candidates,
                choice,
                selected_profile,
                duration_s,
                decided_at: Utc::now(),
            }),
            None => Placement::Defer(DeferReason::Infeasible),
        }
    }

    async fn dispatch(&mut self, task: PendingTask, decision: Decision) {
        let Decision {
            candidates,
            choice,
            selected_profile,
            duration_s,
            decided_at,
        } = decision;
        let Choice {
            outcome,
            predicted,
            selection,
        } = choice;
        let selected_worker_id = selected_profile.worker_id.clone();
        let task_kind = task.workload.task_kind;

        let Some(selected_endpoint) = self.registry.endpoint_of(&selected_worker_id).await else {
            eprintln!("Selected worker {selected_worker_id} is no longer registered.");
            return self.defer(task, DeferReason::WorkerUnavailable);
        };
        let PendingTask {
            workload,
            submitted_at,
        } = task;

        println!(
            "\nWORKER RANKINGS (predictor: {}; adjusted by feedback)",
            prediction_source_label(outcome.source)
        );

        for estimate in &outcome.estimates {
            println!(
                "{} | Time: {:.2} ms | Energy: {:.2} J | Network: {:.2} ms | Score: {:.4}",
                estimate.worker_id,
                estimate.execution_time_ms,
                estimate.energy_joules,
                estimate.network_overhead_ms,
                estimate.total_score
            );
        }

        self.metrics.record_scheduling_decision(
            task_kind,
            &predicted[0],
            outcome.source,
            outcome.fallback_reason,
            duration_s,
        );

        let decision_uuid = Uuid::new_v4();
        let class = WorkClass::Task(task_kind, outcome.source);
        let predicted_ms = predicted[0].execution_time_ms;
        let adjusted_ms = outcome.estimates[0].execution_time_ms;
        let cpu_utilization = candidates
            .iter()
            .find(|c| c.profile.worker_id == selected_worker_id)
            .map_or(0.0, |c| c.telemetry.cpu_utilization);
        self.persistence.try_enqueue_decision(DecisionRecordEvent {
            decision_uuid,
            workload: workload.clone(),
            submitted_at,
            decided_at,
            candidates,
            predicted,
            rankings: outcome.estimates,
            selection_reason: selection.as_str(),
            prediction_source: outcome.source,
            fallback_reason: outcome.fallback_reason,
            model_artifact_path: self
                .model_identity
                .as_ref()
                .map(|m| m.artifact_path.clone()),
            model_sha256: self.model_identity.as_ref().map(|m| m.sha256.clone()),
            objectives: self.objectives,
            decision_latency_ms: duration_s * 1000.0,
        });

        println!(
            "\nSELECTED WORKER: {selected_worker_id} ({})",
            selection.as_str()
        );

        let dispatch_channel = match self
            .channels
            .get(&selected_worker_id, &selected_endpoint.grpc_uri())
            .await
        {
            Ok(channel) => channel,
            Err(error) => {
                eprintln!("Could not open channel to {selected_worker_id}: {error}");
                self.adaptive.forget_selection(&selected_worker_id);
                self.metrics
                    .record_task_completed(task_kind, &selected_worker_id, false);
                return;
            }
        };

        match dispatch_task(dispatch_channel, &selected_worker_id, workload.clone()).await {
            Ok(response) => {
                self.metrics.record_task_completed(
                    task_kind,
                    &selected_worker_id,
                    response.success,
                );
                if response.success {
                    let actual_ms = response.execution_time_ms;
                    for (estimate, estimated_ms) in
                        [("predicted", predicted_ms), ("adjusted", adjusted_ms)]
                    {
                        self.metrics.record_prediction_ratio(
                            "task",
                            estimate,
                            estimated_ms,
                            actual_ms,
                        );
                    }
                    self.adaptive.observe_execution(
                        &selected_worker_id,
                        class,
                        predicted_ms,
                        actual_ms,
                        cpu_utilization,
                    );
                } else {
                    self.adaptive.forget_selection(&selected_worker_id);
                }
                self.persistence
                    .try_enqueue_execution(ExecutionCompletedEvent {
                        requested_decision_uuid: decision_uuid,
                        workload,
                        submitted_at,
                        worker_profile: selected_profile,
                        success: response.success,
                        reported_execution_time_ms: Some(response.execution_time_ms),
                        estimated_energy_joules: Some(response.estimated_energy_joules),
                        result_message: response.message.clone(),
                        completed_at: Utc::now(),
                    });
                println!("\nEXECUTION RESULT");
                println!("Success: {}", response.success);
                println!("Execution time: {:.2} ms", response.execution_time_ms);
                println!(
                    "Estimated energy: {:.2} J",
                    response.estimated_energy_joules
                );
                println!("Message: {}", response.message);
            }
            Err(error) => {
                self.metrics
                    .record_task_completed(task_kind, &selected_worker_id, false);
                self.adaptive.forget_selection(&selected_worker_id);
                self.persistence
                    .try_enqueue_execution(ExecutionCompletedEvent {
                        requested_decision_uuid: decision_uuid,
                        workload,
                        submitted_at,
                        worker_profile: selected_profile,
                        success: false,
                        reported_execution_time_ms: None,
                        estimated_energy_joules: None,
                        result_message: format!("Dispatch error: {error}"),
                        completed_at: Utc::now(),
                    });
                eprintln!("Task dispatch failed: {error}");
            }
        }
    }
}

/// Read a worker's current telemetry and pair it with its registered profile.
///
/// Returns `None`, after logging why, for a worker that cannot be ranked.
pub(crate) async fn probe_worker(
    channels: &ChannelPool,
    registered: &RegisteredWorker,
) -> Option<ProbedWorker> {
    let worker_id = registered.profile.worker_id.as_str();
    let uri = registered.endpoint.grpc_uri();

    let channel = match channels.get(worker_id, &uri).await {
        Ok(channel) => channel,
        Err(error) => {
            eprintln!("Could not open channel to {worker_id} at {uri}: {error}");
            return None;
        }
    };

    let requested_at = Instant::now();
    let t = match collect_telemetry(channel, worker_id).await {
        Ok(t) => t,
        Err(error) => {
            eprintln!("Could not collect {worker_id}: {error}");
            return None;
        }
    };

    // Checked here as well as by the caller's timeout, which lets an answer pass
    // that is found together with the expiry.
    let sampled_after = match sampled_after(requested_at, Instant::now(), t.sample_age_ms) {
        Ok(time) => time,
        Err(reason) => {
            eprintln!("Ignoring {worker_id}: {reason}");
            return None;
        }
    };

    if t.worker_id != worker_id {
        eprintln!(
            "Telemetry identity mismatch: dialled {worker_id} at {uri} but it reported {}",
            t.worker_id
        );
        return None;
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

    // Ranking refuses the whole candidate set if one sample is invalid, so a
    // faulty worker is left out here instead.
    if let Err(error) = telemetry.validate() {
        eprintln!("Ignoring {worker_id}: invalid telemetry: {error}");
        return None;
    }

    println!("Collected telemetry: {worker_id}");
    Some(ProbedWorker {
        candidate: WorkerCandidate {
            profile: registered.profile.clone(),
            telemetry,
        },
        sampled_after,
    })
}

async fn collect_telemetry(channel: Channel, worker_id: &str) -> Result<TelemetrySnapshot, Status> {
    let mut client = WorkerServiceClient::new(channel);

    let telemetry = client
        .get_telemetry(WorkerStatusRequest {
            worker_id: worker_id.to_string(),
        })
        .await?
        .into_inner();

    Ok(telemetry)
}

async fn dispatch_task(
    channel: Channel,
    worker_id: &str,
    task: Workload,
) -> Result<TaskResponse, Status> {
    let mut client = WorkerServiceClient::new(channel);

    let response = client
        .execute_task(TaskRequest {
            task_id: task.task_id,
            task_type: format!("{:?}", task.task_kind),
            workload_size: task.workload_size,
            memory_required_mb: task.memory_required_mb,
            requires_gpu: task.requires_gpu,
            memory_traffic_bytes: task.memory_traffic_bytes,
            input_size_bytes: task.input_size_bytes,
        })
        .await?
        .into_inner();

    println!("Task dispatched to worker: {worker_id}");

    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use chrono::Duration as ChronoDuration;
    use scheduler_core::WorkerKind;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tonic::{Request, Response};

    use crate::adaptive::AdaptiveConfig;
    use crate::registry::{ProfileProvenance, WorkerEndpoint};
    use crate::worker::worker_service_server::{WorkerService, WorkerServiceServer};
    use crate::worker::{
        AssignmentAck, RegisterWorkerRequest, RegisterWorkerResponse, SubtaskAssignment,
        TelemetryRequest, TelemetryResponse, WorkerStatusResponse,
    };

    /// Long enough that only a registry change can explain a prompt retry.
    const NEVER: Duration = Duration::from_secs(3600);

    /// In-process worker serving the real `WorkerService` contract.
    #[derive(Clone)]
    struct StubWorker {
        executed: Arc<Mutex<Vec<String>>>,
        memory_utilization: Arc<Mutex<f64>>,
        cpu_utilization: Arc<Mutex<f64>>,
        execution_time_ms: Arc<Mutex<f64>>,
        telemetry_delay: Duration,
        sample_age_ms: Arc<Mutex<Option<u64>>>,
        execution_succeeds: bool,
    }

    impl StubWorker {
        fn new() -> Self {
            Self {
                executed: Arc::default(),
                memory_utilization: Arc::new(Mutex::new(0.2)),
                cpu_utilization: Arc::new(Mutex::new(0.2)),
                execution_time_ms: Arc::new(Mutex::new(1.0)),
                telemetry_delay: Duration::ZERO,
                sample_age_ms: Arc::new(Mutex::new(Some(0))),
                execution_succeeds: true,
            }
        }

        fn executed(&self) -> Vec<String> {
            self.executed.lock().unwrap().clone()
        }

        async fn serve(&self) -> u16 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let incoming = tonic::transport::server::TcpIncoming::from(listener);
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(WorkerServiceServer::new(self.clone()))
                    .serve_with_incoming(incoming),
            );
            port
        }
    }

    #[tonic::async_trait]
    impl WorkerService for StubWorker {
        async fn get_telemetry(
            &self,
            request: Request<WorkerStatusRequest>,
        ) -> Result<Response<TelemetrySnapshot>, Status> {
            tokio::time::sleep(self.telemetry_delay).await;
            Ok(Response::new(TelemetrySnapshot {
                worker_id: request.into_inner().worker_id,
                available: true,
                cpu_utilization: *self.cpu_utilization.lock().unwrap(),
                memory_utilization: *self.memory_utilization.lock().unwrap(),
                memory_bandwidth_utilization: 0.1,
                gpu_utilization: 0.0,
                network_latency_ms: 2.0,
                network_bandwidth_mbps: 800.0,
                queue_length: 0,
                estimated_power_watts: 60.0,
                sample_age_ms: *self.sample_age_ms.lock().unwrap(),
            }))
        }

        async fn execute_task(
            &self,
            request: Request<TaskRequest>,
        ) -> Result<Response<TaskResponse>, Status> {
            let task_id = request.into_inner().task_id;
            self.executed.lock().unwrap().push(task_id.clone());
            Ok(Response::new(TaskResponse {
                task_id,
                success: self.execution_succeeds,
                execution_time_ms: *self.execution_time_ms.lock().unwrap(),
                estimated_energy_joules: 0.1,
                message: "stub".into(),
            }))
        }

        async fn register_worker(
            &self,
            _: Request<RegisterWorkerRequest>,
        ) -> Result<Response<RegisterWorkerResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }

        async fn report_telemetry(
            &self,
            _: Request<TelemetryRequest>,
        ) -> Result<Response<TelemetryResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }

        async fn get_worker_status(
            &self,
            _: Request<WorkerStatusRequest>,
        ) -> Result<Response<WorkerStatusResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }

        async fn assign_subtask(
            &self,
            _: Request<SubtaskAssignment>,
        ) -> Result<Response<AssignmentAck>, Status> {
            Err(Status::unimplemented("not used"))
        }
    }

    struct Harness {
        registry: Arc<WorkerRegistry>,
        metrics: Arc<ControllerMetrics>,
        tasks: mpsc::Sender<Workload>,
        task_loop: JoinHandle<()>,
    }

    impl Harness {
        fn start(retry_interval: Duration) -> Self {
            let metrics = Arc::new(ControllerMetrics::new().unwrap());
            let persistence = PersistenceClient::with_channel(None, Arc::clone(&metrics));
            Self::start_with(retry_interval, metrics, persistence)
        }

        fn start_with(
            retry_interval: Duration,
            metrics: Arc<ControllerMetrics>,
            persistence: PersistenceClient,
        ) -> Self {
            let registry = Arc::new(WorkerRegistry::new(15, 5));
            let (tasks, task_rx) = mpsc::channel(32);
            let task_loop = TaskLoop::new(
                Arc::clone(&registry),
                Arc::new(ChannelPool::with_defaults()),
                Arc::clone(&metrics),
                persistence,
                None,
                None,
                SchedulingObjectives {
                    execution_time_weight: 0.8,
                    energy_weight: 0.1,
                    network_weight: 0.1,
                },
                retry_interval,
                Arc::new(AdaptiveScheduler::new(
                    AdaptiveConfig::default(),
                    Arc::clone(&metrics),
                )),
            );
            Self {
                registry,
                metrics,
                tasks,
                task_loop: tokio::spawn(task_loop.run(task_rx)),
            }
        }

        async fn register(&self, id: &str, has_gpu: bool, worker: &StubWorker) -> Uuid {
            let grpc_port = worker.serve().await;
            self.registry
                .register(
                    NodeProfile {
                        worker_id: id.into(),
                        worker_kind: WorkerKind::Simulated,
                        cpu_cores: 8,
                        memory_mb: 16_384,
                        memory_bandwidth_gbps: 40.0,
                        has_gpu,
                        gpu_memory_mb: if has_gpu { 8192 } else { 0 },
                        gpu_compute_units: if has_gpu { 40 } else { 0 },
                        idle_power_watts: 35.0,
                        max_power_watts: 120.0,
                        base_latency_ms: 2.0,
                        base_bandwidth_mbps: 1000.0,
                    },
                    WorkerEndpoint {
                        host: "127.0.0.1".into(),
                        grpc_port,
                        metrics_port: 0,
                    },
                    ProfileProvenance::default(),
                    "test".into(),
                    None,
                    Utc::now(),
                )
                .await
                .session_token
        }

        async fn submit(&self, id: &str, task_kind: TaskKind) {
            self.tasks
                .send(Workload {
                    task_id: id.into(),
                    task_kind,
                    workload_size: 1_000_000,
                    memory_required_mb: 512,
                    memory_traffic_bytes: 1_000_000,
                    input_size_bytes: 1_000_000,
                    requires_gpu: task_kind == TaskKind::GpuBound,
                })
                .await
                .expect("the scheduling loop must still be receiving tasks");
        }

        /// Value of a metric sample, or 0 when it has not been recorded.
        fn metric(&self, sample: &str) -> f64 {
            let name = format!("scheduler_controller_{sample} ");
            self.metrics
                .gather_prometheus_text()
                .unwrap()
                .lines()
                .find_map(|line| line.strip_prefix(&name)?.parse().ok())
                .unwrap_or(0.0)
        }

        async fn wait_for_metric(&self, sample: &str, expected: f64) {
            wait_until(sample, || self.metric(sample) == expected).await;
        }

        fn assert_running(&self) {
            assert!(!self.task_loop.is_finished(), "scheduling loop ended");
        }
    }

    async fn wait_until(what: &str, condition: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for: {what}"));
    }

    const GPU_PENDING: &str = r#"deferred_tasks_pending{task_kind="gpu_bound"}"#;
    const CPU_PENDING: &str = r#"deferred_tasks_pending{task_kind="cpu_bound"}"#;

    #[tokio::test]
    async fn no_workers_registered_defers_until_one_registers() {
        let harness = Harness::start(NEVER);
        harness.submit("cpu-1", TaskKind::CpuBound).await;
        harness.submit("cpu-2", TaskKind::CpuBound).await;
        harness.wait_for_metric(CPU_PENDING, 2.0).await;
        harness.assert_running();
        assert_eq!(
            harness.metric(
                r#"tasks_deferred_total{reason="no_available_worker",task_kind="cpu_bound"}"#
            ),
            2.0
        );

        let worker = StubWorker::new();
        harness.register("cpu", false, &worker).await;

        // One registration drains the backlog, oldest first.
        wait_until("both tasks", || worker.executed().len() == 2).await;
        assert_eq!(worker.executed(), ["cpu-1", "cpu-2"]);
        harness.assert_running();
    }

    #[tokio::test]
    async fn gpu_task_stays_pending_while_cpu_tasks_run_on_a_cpu_worker() {
        let harness = Harness::start(Duration::from_millis(20));
        let worker = StubWorker::new();
        harness.register("cpu", false, &worker).await;

        harness.submit("gpu-1", TaskKind::GpuBound).await;
        harness.wait_for_metric(GPU_PENDING, 1.0).await;
        harness.submit("cpu-1", TaskKind::CpuBound).await;
        harness.submit("cpu-2", TaskKind::CpuBound).await;
        wait_until("CPU tasks", || worker.executed().len() == 2).await;

        // Let several retry intervals pass.
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(worker.executed(), ["cpu-1", "cpu-2"]);
        assert_eq!(harness.metric(GPU_PENDING), 1.0);
        assert_eq!(
            harness.metric(
                r#"tasks_deferred_total{reason="no_feasible_worker",task_kind="gpu_bound"}"#
            ),
            1.0,
            "retries must not count as further deferrals"
        );
        let text = harness.metrics.gather_prometheus_text().unwrap();
        assert!(
            !text.contains(r#"status="failed""#),
            "a deferral is not a failed execution"
        );
        harness.assert_running();
    }

    #[tokio::test]
    async fn cpu_task_with_a_cpu_worker_is_dispatched_without_deferral() {
        let harness = Harness::start(NEVER);
        let worker = StubWorker::new();
        harness.register("cpu", false, &worker).await;

        harness.submit("cpu-1", TaskKind::CpuBound).await;
        harness
            .wait_for_metric(
                r#"tasks_completed_total{status="success",task_kind="cpu_bound",worker_id="cpu"}"#,
                1.0,
            )
            .await;

        assert_eq!(worker.executed(), ["cpu-1"]);
        let text = harness.metrics.gather_prometheus_text().unwrap();
        assert!(!text.contains("scheduler_controller_tasks_deferred_total{"));
    }

    #[tokio::test]
    async fn gpu_worker_registration_releases_a_deferred_gpu_task() {
        let harness = Harness::start(NEVER);
        let cpu = StubWorker::new();
        harness.register("cpu", false, &cpu).await;
        harness.submit("gpu-1", TaskKind::GpuBound).await;
        harness.wait_for_metric(GPU_PENDING, 1.0).await;

        let gpu = StubWorker::new();
        harness.register("gpu", true, &gpu).await;

        wait_until("GPU task", || gpu.executed() == ["gpu-1"]).await;
        harness.wait_for_metric(GPU_PENDING, 0.0).await;
        assert_eq!(
            harness.metric(r#"deferred_tasks_resumed_total{task_kind="gpu_bound"}"#),
            1.0
        );
        assert!(cpu.executed().is_empty());
    }

    #[tokio::test]
    async fn lease_expiry_while_tasks_are_pending_keeps_them_until_recovery() {
        let harness = Harness::start(NEVER);
        let worker = StubWorker::new();
        let token = harness.register("cpu", false, &worker).await.to_string();
        harness.submit("gpu-1", TaskKind::GpuBound).await;
        harness.wait_for_metric(GPU_PENDING, 1.0).await;

        // Backdate the last heartbeat so the lease has lapsed.
        let lapsed = Utc::now() - ChronoDuration::seconds(60);
        harness
            .registry
            .heartbeat("cpu", &token, true, 0, lapsed)
            .await
            .unwrap();
        assert_eq!(harness.registry.expire_stale(Utc::now()).await, ["cpu"]);

        harness.submit("cpu-1", TaskKind::CpuBound).await;
        harness.wait_for_metric(CPU_PENDING, 1.0).await;
        assert!(worker.executed().is_empty());
        harness.assert_running();

        // A renewed heartbeat, without re-registration, must wake the loop.
        harness
            .registry
            .heartbeat("cpu", &token, true, 0, Utc::now())
            .await
            .unwrap();

        wait_until("CPU task", || worker.executed() == ["cpu-1"]).await;
        harness.wait_for_metric(CPU_PENDING, 0.0).await;
        assert_eq!(harness.metric(GPU_PENDING), 1.0);
        harness.assert_running();
    }

    #[tokio::test]
    async fn interval_retry_notices_freed_memory_without_a_registry_change() {
        let harness = Harness::start(Duration::from_millis(20));
        let worker = StubWorker::new();
        *worker.memory_utilization.lock().unwrap() = 0.99;
        harness.register("cpu", false, &worker).await;
        harness.submit("cpu-1", TaskKind::CpuBound).await;
        harness.wait_for_metric(CPU_PENDING, 1.0).await;

        *worker.memory_utilization.lock().unwrap() = 0.2;

        wait_until("CPU task", || worker.executed() == ["cpu-1"]).await;
    }

    #[tokio::test]
    async fn invalid_telemetry_from_one_worker_does_not_block_the_others() {
        let harness = Harness::start(NEVER);
        let faulty = StubWorker::new();
        *faulty.memory_utilization.lock().unwrap() = 7.0;
        let healthy = StubWorker::new();
        harness.register("faulty", false, &faulty).await;
        harness.register("healthy", false, &healthy).await;

        harness.submit("cpu-1", TaskKind::CpuBound).await;

        wait_until("CPU task", || healthy.executed() == ["cpu-1"]).await;
        assert!(faulty.executed().is_empty());
    }

    /// Run one CPU task and return which of the two workers got it.
    async fn next_choice(harness: &Harness, a: &StubWorker, b: &StubWorker) -> &'static str {
        let count = || (a.executed().len(), b.executed().len());
        let before = count();
        let id = format!("cpu-{}", before.0 + before.1);
        harness.submit(&id, TaskKind::CpuBound).await;
        wait_until("the task", || count() != before).await;
        // Its result has to be processed before the next one is ranked.
        let done = (before.0 + before.1 + 1) as f64;
        wait_until("its result", || {
            ["a", "b"]
                .iter()
                .map(|w| {
                    harness.metric(&format!(
                r#"tasks_completed_total{{status="success",task_kind="cpu_bound",worker_id="{w}"}}"#
            ))
                })
                .sum::<f64>()
                == done
        })
        .await;
        if count().0 > before.0 { "a" } else { "b" }
    }

    #[tokio::test]
    async fn fluctuating_load_does_not_cause_oscillation_but_overload_does_move_tasks() {
        let harness = Harness::start(NEVER);
        let (a, b) = (StubWorker::new(), StubWorker::new());
        harness.register("a", false, &a).await;
        harness.register("b", false, &b).await;
        // Execution takes what was predicted, so only the load differs.
        for worker in [&a, &b] {
            *worker.execution_time_ms.lock().unwrap() = 156.0;
        }

        let first = next_choice(&harness, &a, &b).await;
        for round in 0..10 {
            let (load_a, load_b) = if round % 2 == 0 {
                (0.20, 0.24)
            } else {
                (0.24, 0.20)
            };
            *a.cpu_utilization.lock().unwrap() = load_a;
            *b.cpu_utilization.lock().unwrap() = load_b;
            assert_eq!(next_choice(&harness, &a, &b).await, first, "round {round}");
        }
        assert!(harness.metric(r#"selections_total{reason="kept_incumbent"}"#) >= 4.0);

        // Which one comes first depends on the round trips, so overload that one.
        let (incumbent, other, other_id) = match first {
            "a" => (&a, &b, "b"),
            _ => (&b, &a, "a"),
        };
        *incumbent.cpu_utilization.lock().unwrap() = 0.95;
        *other.cpu_utilization.lock().unwrap() = 0.20;
        assert_eq!(next_choice(&harness, &a, &b).await, other_id);
        assert_eq!(
            harness.metric(r#"selections_total{reason="switched"}"#),
            1.0
        );
    }

    /// Equal on paper, but "a" is much slower than its telemetry suggests.
    #[tokio::test]
    async fn feedback_moves_tasks_away_from_a_worker_slower_than_predicted() {
        let harness = Harness::start(NEVER);
        let (a, b) = (StubWorker::new(), StubWorker::new());
        *a.execution_time_ms.lock().unwrap() = 900.0;
        *b.execution_time_ms.lock().unwrap() = 150.0;
        *b.cpu_utilization.lock().unwrap() = 0.25;
        harness.register("a", false, &a).await;
        harness.register("b", false, &b).await;

        assert_eq!(
            next_choice(&harness, &a, &b).await,
            "a",
            "nothing known yet"
        );
        // Until "b" has run, it is assumed to be as slow as "a".
        *a.cpu_utilization.lock().unwrap() = 0.6;
        assert_eq!(next_choice(&harness, &a, &b).await, "b");
        *a.cpu_utilization.lock().unwrap() = 0.2;
        for _ in 0..4 {
            assert_eq!(next_choice(&harness, &a, &b).await, "b");
        }
    }

    #[tokio::test]
    async fn telemetry_that_arrives_too_late_is_not_used() {
        let harness = Harness::start(NEVER);
        let late = StubWorker {
            telemetry_delay: PROBE_TIMEOUT * 5,
            ..StubWorker::new()
        };
        let prompt = StubWorker::new();
        harness.register("late", false, &late).await;
        harness.register("prompt", false, &prompt).await;
        harness.submit("cpu-1", TaskKind::CpuBound).await;
        wait_until("CPU task", || prompt.executed() == ["cpu-1"]).await;
        assert!(late.executed().is_empty());
    }

    #[test]
    fn the_age_of_a_sample_is_never_understated() {
        let requested = Instant::now() + Duration::from_secs(60);
        let after = |ms| requested + Duration::from_millis(ms);
        let limit = MAX_TELEMETRY_AGE.as_millis() as u64;

        let time = sampled_after(requested, after(200), Some(1_000)).unwrap();
        assert_eq!(time, requested - Duration::from_secs(1));
        // It goes on aging while the master is busy with something else.
        assert!(is_fresh(time, after(limit - 1_000)));
        assert!(!is_fresh(time, after(limit - 999)));

        assert!(sampled_after(requested, after(0), Some(limit)).is_ok());
        // The way back counts, although the worker thought the sample was fresh.
        assert!(sampled_after(requested, after(200), Some(limit - 100)).is_err());
        assert!(sampled_after(requested, after(0), Some(u64::MAX)).is_err());
        assert!(sampled_after(requested, after(0), None).is_err());
        let late = PROBE_TIMEOUT.as_millis() as u64 + 1;
        assert!(sampled_after(requested, after(late), Some(0)).is_err());
    }

    #[tokio::test]
    async fn workers_without_fresh_telemetry_are_passed_over_until_they_recover() {
        // Stale, stale on arrival after a slow answer, and of unknown age.
        for (age, delay_ms) in [(Some(6_000), 0), (Some(4_900), 200), (None, 0)] {
            let harness = Harness::start(Duration::from_millis(20));
            let stale = StubWorker {
                telemetry_delay: Duration::from_millis(delay_ms),
                ..StubWorker::new()
            };
            *stale.sample_age_ms.lock().unwrap() = age;
            harness.register("a-stale", false, &stale).await;

            // Alone, it leaves the task waiting instead of getting it.
            harness.submit("cpu-1", TaskKind::CpuBound).await;
            harness.wait_for_metric(CPU_PENDING, 1.0).await;
            let deferred =
                r#"tasks_deferred_total{reason="no_usable_telemetry",task_kind="cpu_bound"}"#;
            assert_eq!(harness.metric(deferred), 1.0);

            // The scheduler goes on with the others.
            let healthy = StubWorker::new();
            let token = harness.register("b-healthy", false, &healthy).await;
            wait_until("the healthy worker", || healthy.executed() == ["cpu-1"]).await;
            assert!(stale.executed().is_empty());

            harness
                .registry
                .heartbeat("b-healthy", &token.to_string(), false, 0, Utc::now())
                .await
                .unwrap();
            *stale.sample_age_ms.lock().unwrap() = Some(0);
            harness.submit("cpu-2", TaskKind::CpuBound).await;
            wait_until("recovery", || stale.executed() == ["cpu-2"]).await;
        }
    }

    #[tokio::test]
    async fn failed_execution_is_counted_as_failed_and_not_deferred() {
        let harness = Harness::start(Duration::from_millis(20));
        let worker = StubWorker {
            execution_succeeds: false,
            ..StubWorker::new()
        };
        harness.register("cpu", false, &worker).await;

        harness.submit("cpu-1", TaskKind::CpuBound).await;
        harness
            .wait_for_metric(
                r#"tasks_completed_total{status="failed",task_kind="cpu_bound",worker_id="cpu"}"#,
                1.0,
            )
            .await;

        let text = harness.metrics.gather_prometheus_text().unwrap();
        assert!(!text.contains("scheduler_controller_tasks_deferred_total{"));
        assert_eq!(worker.executed(), ["cpu-1"]);
    }

    #[tokio::test]
    async fn malformed_task_is_rejected_without_ending_the_loop() {
        let harness = Harness::start(NEVER);
        let worker = StubWorker::new();

        // Once out of the deferred queue, and once on arrival.
        harness.submit("", TaskKind::CpuBound).await;
        harness.wait_for_metric(CPU_PENDING, 1.0).await;
        harness.register("cpu", false, &worker).await;
        harness
            .wait_for_metric(r#"tasks_rejected_total{task_kind="cpu_bound"}"#, 1.0)
            .await;
        assert_eq!(harness.metric(CPU_PENDING), 0.0);
        harness.submit("", TaskKind::CpuBound).await;
        harness
            .wait_for_metric(r#"tasks_rejected_total{task_kind="cpu_bound"}"#, 2.0)
            .await;

        harness.submit("cpu-1", TaskKind::CpuBound).await;
        wait_until("CPU task", || worker.executed() == ["cpu-1"]).await;
    }

    /// Runs the real scheduling loop and persistence writer twice against one
    /// database, as two controller processes would.
    #[tokio::test]
    #[ignore = "Requires running PostgreSQL instance via DATABASE_URL"]
    async fn live_postgres_two_controller_runs_keep_tasks_and_records_distinct() {
        const TASKS_PER_RUN: i64 = 4;

        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        sqlx::migrate!("../migrations").run(&pool).await.unwrap();

        let mut runs = Vec::new();
        for _ in 0..2 {
            let run_id = crate::new_run_id();
            let pattern = format!("dynamic-task-{run_id}-%");
            let started_at = Utc::now();

            let metrics = Arc::new(ControllerMetrics::new().unwrap());
            let persistence = PersistenceClient::with_pool(pool.clone(), Arc::clone(&metrics));
            let harness = Harness::start_with(NEVER, metrics, persistence);
            let worker = StubWorker::new();
            harness.register("pg-two-runs", true, &worker).await;

            for sequence in 1..=TASKS_PER_RUN as u64 {
                harness
                    .tasks
                    .send(crate::generate_workload(&run_id, sequence))
                    .await
                    .unwrap();
            }

            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let saved: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*) FROM execution_records WHERE task_id LIKE $1",
                    )
                    .bind(&pattern)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                    if saved == TASKS_PER_RUN {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("every execution should be persisted");

            harness.task_loop.abort();
            runs.push((pattern, started_at));
        }

        assert_ne!(runs[0].0, runs[1].0);
        for (pattern, started_at) in &runs {
            // Every task of the run has its own row, exactly one decision and one
            // execution linked to that decision, and this run's submission time.
            let (tasks, distinct_decisions, joined): (i64, i64, i64) = sqlx::query_as(
                r#"
                SELECT COUNT(DISTINCT t.task_id), COUNT(DISTINCT d.decision_uuid), COUNT(*)
                FROM tasks t
                JOIN scheduling_decisions d ON d.task_id = t.task_id
                JOIN execution_records e
                    ON e.task_id = t.task_id AND e.decision_uuid = d.decision_uuid
                WHERE t.task_id LIKE $1
                    AND e.reconciliation_status = 'linked'
                    AND t.submitted_at >= $2
                    AND t.submitted_at <= d.decided_at
                    AND d.decided_at <= e.completed_at
                "#,
            )
            .bind(pattern)
            .bind(*started_at - ChronoDuration::milliseconds(1))
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                (tasks, distinct_decisions, joined),
                (TASKS_PER_RUN, TASKS_PER_RUN, TASKS_PER_RUN)
            );
        }
    }
}
