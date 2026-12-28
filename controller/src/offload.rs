//! The master's offloading coordinator.
//!
//! Plans jobs submitted by origin workers, assigns their subtasks to remote
//! workers with the existing multi-objective scheduler, and replaces attempts
//! that fail, time out or lose their worker. Job state lives in
//! [`crate::jobs::JobTable`]; the decision whether to split a job is
//! [`scheduler_core::offload::decide`].
//!
//! Only workers of kind `real` take part. A simulated worker computes nothing,
//! so it has no result to return.
//!
//! Everything is held in memory. After a master restart jobs are unknown, their
//! origins finish them locally, and late results are refused.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use chrono::{Duration as ChronoDuration, Utc};
use scheduler_core::offload::{
    Link, MAX_JOB_RECORDS, OffloadDecision, OffloadInput, OffloadPolicy, RECORD_BYTES,
    RemoteOption, SplitEstimate, decide,
};
use scheduler_core::scheduler::{
    ObjectivePredictor, RankingOutcome, WorkerCandidate, rank_workers_with_predictor_detailed,
};
use scheduler_core::{SchedulingObjectives, TaskKind, WorkerKind, Workload};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tonic::Code;
use uuid::Uuid;

use crate::channel_pool::ChannelPool;
use crate::db::{DecisionRecordEvent, ExecutionCompletedEvent, PersistenceClient};
use crate::jobs::{AfterFailure, Assignment, JobError, JobTable, NewJob, PendingAttempt, Verdict};
use crate::metrics::ControllerMetrics;
use crate::registry::{RegisteredWorker, WorkerRegistry};
use crate::task_loop::{ModelIdentity, probe_worker};
use crate::worker::worker_service_client::WorkerServiceClient;
use crate::worker::{
    CollectRequest, CollectResponse, JobDescriptor, JobKind, JobPlan, JobReport, JobState,
    ResultDisposition, SubtaskAssignment, SubtaskResult, SubtaskState, SubtaskSubmission,
    WorkerStatusRequest,
};

/// Rounds of the hash kernel that count as one scheduler workload unit. The
/// scheduler's heuristic allots one core-millisecond to 1,000 units, which is in
/// the order of what 1,000,000 rounds take.
const ROUNDS_PER_WORKLOAD_UNIT: u64 = 1_000;
const MAX_ESTIMATED_LOCAL_MS: f64 = 24.0 * 3_600_000.0;

const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
/// How often a planned worker is asked before its silence costs it its part. One
/// answer may be late because of load or a large transfer on the same link.
const PLANNED_WORKER_PROBES: u32 = 2;
const ASSIGN_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_COLLECT_WAIT: Duration = Duration::from_secs(5);
const SWEEP_INTERVAL: Duration = Duration::from_millis(200);
/// An attempt is given up after this multiple of the plan's estimated duration,
/// on top of `subtask_timeout`.
const TIMEOUT_ESTIMATE_FACTOR: f64 = 4.0;
/// Time an origin may be without a lease before its jobs are failed.
const ORIGIN_LOST_GRACE_SECONDS: i64 = 60;
const MIN_IDLE_LIMIT: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Copy)]
pub struct OffloadConfig {
    pub policy: OffloadPolicy,
    /// Shortest time a worker is given for one subtask, and the longest time a
    /// subtask waits for a worker that is busy with other work.
    pub subtask_timeout: Duration,
    /// Attempts per subtask, each on a different worker.
    pub max_attempts: u32,
}

impl Default for OffloadConfig {
    fn default() -> Self {
        Self {
            policy: OffloadPolicy::default(),
            subtask_timeout: Duration::from_secs(10),
            max_attempts: 3,
        }
    }
}

impl OffloadConfig {
    /// Defaults, with any valid environment overrides applied.
    pub fn from_env() -> Self {
        fn parsed<T: std::str::FromStr>(key: &str, valid: impl Fn(&T) -> bool) -> Option<T> {
            let raw = std::env::var(key).ok()?;
            let value = raw.trim().parse().ok().filter(valid);
            if value.is_none() {
                eprintln!("WARNING: ignoring invalid {key}='{raw}'");
            }
            value
        }

        let mut config = Self::default();
        let non_negative = |v: &f64| v.is_finite() && *v >= 0.0;
        if let Some(v) = parsed("OFFLOAD_MIN_BENEFIT", non_negative) {
            config.policy.min_benefit = v;
        }
        if let Some(v) = parsed("OFFLOAD_COORDINATION_OVERHEAD_MS", non_negative) {
            config.policy.coordination_overhead_ms = v;
        }
        if let Some(v) = parsed("OFFLOAD_MAX_REMOTE_WORKERS", |_: &usize| true) {
            config.policy.max_remote_workers = v;
        }
        if let Some(v) = parsed("SUBTASK_TIMEOUT_SECONDS", |v: &u64| *v > 0) {
            config.subtask_timeout = Duration::from_secs(v);
        }
        if let Some(v) = parsed("SUBTASK_MAX_ATTEMPTS", |v: &u32| *v > 0) {
            config.max_attempts = v;
        }
        config
    }
}

/// The scheduler as configured for this master, shared with the task loop.
#[derive(Clone)]
pub struct SchedulerSetup {
    pub predictor: Option<Arc<dyn ObjectivePredictor>>,
    pub model_identity: Option<ModelIdentity>,
    pub objectives: SchedulingObjectives,
}

pub struct OffloadCoordinator {
    registry: Arc<WorkerRegistry>,
    channels: Arc<ChannelPool>,
    metrics: Arc<ControllerMetrics>,
    persistence: PersistenceClient,
    scheduler: SchedulerSetup,
    config: OffloadConfig,
    table: Mutex<JobTable>,
    /// Held while a worker is being chosen, so that two subtasks choosing at the
    /// same time see each other's assignment.
    choosing: tokio::sync::Mutex<()>,
    /// Signalled when a worker may have a free core again.
    slot_freed: Notify,
}

/// A worker that answered, with the round trip its answer took.
struct Probed {
    registered: RegisteredWorker,
    candidate: WorkerCandidate,
    rtt_ms: f64,
    /// Tasks running on it at this moment, whoever sent them.
    active_tasks: u32,
}

impl Probed {
    /// The link as reported, but never faster than what was just observed.
    fn link(&self) -> Link {
        let telemetry = &self.candidate.telemetry;
        Link {
            latency_ms: telemetry.network_latency_ms.max(self.rtt_ms / 2.0),
            bandwidth_mbps: telemetry.network_bandwidth_mbps,
        }
    }

    /// Whether a core is free. `occupied` also counts assignments that are still
    /// on their way to the worker.
    fn has_free_core(&self, occupied: &HashMap<String, u32>) -> bool {
        let profile = &self.registered.profile;
        let occupied = occupied.get(&profile.worker_id).copied().unwrap_or(0);
        self.active_tasks.max(occupied) < profile.cpu_cores
    }
}

/// What is to happen with a pending subtask.
enum Placement {
    Assign(Box<(PendingAttempt, Assignment, String)>),
    /// Every suitable worker is busy. `queued` tells that one of them is busy
    /// with this very job, so that waiting is part of the plan.
    Wait {
        queued: bool,
    },
    /// Handed back to its origin, or no longer pending.
    Settled,
}

/// Why a worker did not take an assignment.
enum Refusal {
    /// It has no free core; nothing is wrong with it.
    Busy(String),
    Failed(String),
}

/// Describe hashing work in the scheduler's terms.
fn hash_workload(task_id: &str, records: u64, rounds: u32) -> Workload {
    let bytes = records * RECORD_BYTES;
    Workload {
        task_id: task_id.to_string(),
        task_kind: TaskKind::CpuBound,
        workload_size: (records.saturating_mul(u64::from(rounds)) / ROUNDS_PER_WORKLOAD_UNIT)
            .max(1),
        memory_required_mb: (2 * bytes).div_ceil(1024 * 1024).max(1),
        memory_traffic_bytes: 2 * bytes,
        input_size_bytes: bytes,
        requires_gpu: false,
    }
}

fn validate(descriptor: &JobDescriptor) -> Result<JobKind, JobError> {
    let invalid = |message: String| Err(JobError::Invalid(message));
    let id = &descriptor.job_id;
    let id_is_valid = (1..=128).contains(&id.len())
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    if !id_is_valid {
        return invalid("job_id must be 1-128 letters, digits, '-', '_' or '.'".into());
    }
    let kind = descriptor.kind();
    if kind == JobKind::Unspecified {
        return invalid(format!("unknown job kind {}", descriptor.kind));
    }
    if descriptor.partitionable && kind != JobKind::IteratedHash {
        return invalid(format!("{} cannot be partitioned", kind.as_str_name()));
    }
    if !(1..=MAX_JOB_RECORDS).contains(&descriptor.records) || descriptor.rounds == 0 {
        return invalid(format!(
            "a job needs 1 to {MAX_JOB_RECORDS} records and at least one round"
        ));
    }
    if !(descriptor.estimated_local_ms > 0.0
        && descriptor.estimated_local_ms <= MAX_ESTIMATED_LOCAL_MS)
    {
        return invalid("estimated_local_ms is out of range".into());
    }
    Ok(kind)
}

impl OffloadCoordinator {
    pub fn new(
        registry: Arc<WorkerRegistry>,
        channels: Arc<ChannelPool>,
        metrics: Arc<ControllerMetrics>,
        persistence: PersistenceClient,
        scheduler: SchedulerSetup,
        config: OffloadConfig,
    ) -> Self {
        Self {
            registry,
            channels,
            metrics,
            persistence,
            scheduler,
            table: Mutex::new(JobTable::new(config.max_attempts)),
            config,
            choosing: tokio::sync::Mutex::new(()),
            slot_freed: Notify::new(),
        }
    }

    fn table(&self) -> MutexGuard<'_, JobTable> {
        self.table.lock().expect("job table mutex poisoned")
    }

    fn publish_active(&self) {
        let active = self.table().active();
        self.metrics.set_active_jobs(active);
    }

    /// Read current telemetry from `workers`, all at once. Workers that do not
    /// answer in time are left out.
    async fn probe(&self, workers: Vec<RegisteredWorker>) -> Vec<Probed> {
        let mut probes = JoinSet::new();
        for registered in workers {
            let channels = Arc::clone(&self.channels);
            probes.spawn(tokio::time::timeout(PROBE_TIMEOUT, async move {
                let started = Instant::now();
                let candidate = probe_worker(&channels, &registered).await?;
                let rtt_ms = started.elapsed().as_secs_f64() * 1000.0;
                // Telemetry is sampled once a second; whether a core is free has
                // to be known as of now.
                let active_tasks = active_tasks(&channels, &registered).await?;
                Some(Probed {
                    registered,
                    candidate,
                    rtt_ms,
                    active_tasks,
                })
            }));
        }

        let mut answered = Vec::new();
        while let Some(joined) = probes.join_next().await {
            if let Ok(Ok(Some(probed))) = joined {
                answered.push(probed);
            }
        }
        // Completion order is random; ranking ties must not be.
        answered.sort_by(|a, b| {
            a.registered
                .profile
                .worker_id
                .cmp(&b.registered.profile.worker_id)
        });
        answered
    }

    /// Live workers that execute real work, except those listed.
    async fn real_workers_except(&self, excluded: &[String]) -> Vec<RegisteredWorker> {
        let mut workers = self.registry.schedulable(Utc::now()).await;
        workers.retain(|w| {
            w.profile.worker_kind == WorkerKind::Real && !excluded.contains(&w.profile.worker_id)
        });
        workers
    }

    fn rank(
        &self,
        candidates: &[WorkerCandidate],
        workload: &Workload,
    ) -> Result<RankingOutcome, &'static str> {
        rank_workers_with_predictor_detailed(
            candidates,
            workload,
            self.scheduler.objectives,
            self.scheduler.predictor.as_deref(),
        )
    }

    /// Decide how a job is to be run and start tracking it.
    pub async fn submit_job(
        &self,
        origin: RegisteredWorker,
        descriptor: JobDescriptor,
    ) -> Result<JobPlan, JobError> {
        let origin_id = origin.profile.worker_id.clone();
        let kind = validate(&descriptor)?;
        if origin.profile.worker_kind != WorkerKind::Real {
            return Err(JobError::Invalid(
                "a simulated worker executes nothing and cannot own a job".into(),
            ));
        }
        if let Some(plan) =
            self.table()
                .existing_plan(&descriptor.job_id, &origin_id, Instant::now())?
        {
            return Ok(plan);
        }

        let (plan, planned_workers) = if descriptor.partitionable {
            self.plan(origin, &descriptor).await
        } else {
            let plan = local_plan(&descriptor, "not_partitionable", None);
            (plan, Vec::new())
        };
        let allocation: Vec<_> = planned_workers
            .iter()
            .zip(&plan.remote_records)
            .map(|(worker, records)| format!("{worker}:{records}"))
            .collect();

        let idle_limit = MIN_IDLE_LIMIT.max(Duration::from_secs_f64(
            descriptor.estimated_local_ms / 1000.0 * 10.0,
        ));
        let plan = self.table().insert(
            NewJob {
                origin_id: origin_id.clone(),
                kind,
                rounds: descriptor.rounds,
                plan,
                planned_workers,
                idle_limit,
            },
            Instant::now(),
        )?;

        let offloaded = plan.state() != JobState::LocalOnly;
        self.metrics.record_job_planned(offloaded, &plan.reason);
        self.publish_active();
        println!(
            "[JOB] {} from {origin_id}: {} ({}) local_records={} remote_records=[{}] \
             estimated local={:.0}ms offload={:.0}ms network={:.0}ms benefit={:.3}",
            plan.job_id,
            if offloaded { "OFFLOAD" } else { "LOCAL" },
            plan.reason,
            plan.local_records,
            allocation.join(", "),
            plan.estimated_local_ms,
            plan.estimated_offload_ms,
            plan.estimated_network_ms,
            plan.expected_benefit,
        );
        Ok(plan)
    }

    /// The plan for a partitionable job, and the worker each of its remote parts
    /// was sized for.
    async fn plan(
        &self,
        origin: RegisteredWorker,
        descriptor: &JobDescriptor,
    ) -> (JobPlan, Vec<String>) {
        let local_plan = |reason, rejected| (local_plan(descriptor, reason, rejected), Vec::new());
        let origin_id = origin.profile.worker_id.clone();
        let mut workers = self
            .real_workers_except(std::slice::from_ref(&origin_id))
            .await;
        if workers.is_empty() {
            return local_plan("no_eligible_remote_worker", None);
        }
        workers.push(origin);

        let probed = self.probe(workers).await;
        let Some(origin_probe) = probed
            .iter()
            .find(|p| p.registered.profile.worker_id == origin_id)
        else {
            return local_plan("origin_unreachable", None);
        };

        // The origin is ranked along with the others, so every estimate compared
        // below comes from the same predictor.
        let candidates: Vec<_> = probed.iter().map(|p| p.candidate.clone()).collect();
        let workload = hash_workload(&descriptor.job_id, descriptor.records, descriptor.rounds);
        let Ok(ranking) = self.rank(&candidates, &workload) else {
            return local_plan("no_eligible_remote_worker", None);
        };
        let Some(local) = ranking.estimates.iter().find(|e| e.worker_id == origin_id) else {
            return local_plan("origin_not_rankable", None);
        };

        // The scheduler's estimates are only meaningful relative to one another.
        // The origin's timed sample anchors them to this workload.
        let scale = descriptor.estimated_local_ms / local.execution_time_ms;
        for estimate in &ranking.estimates {
            let probe = probed
                .iter()
                .find(|p| p.registered.profile.worker_id == estimate.worker_id);
            println!(
                "[JOB] {} candidate {}: whole job {:.0} ms, {:.1} J (estimates) at cpu={:.2} \
                 rtt={:.1}ms score={:.4}",
                descriptor.job_id,
                estimate.worker_id,
                estimate.execution_time_ms * scale,
                estimate.energy_joules * scale,
                probe.map_or(0.0, |p| p.candidate.telemetry.cpu_utilization),
                probe.map_or(0.0, |p| p.rtt_ms),
                estimate.total_score,
            );
        }

        let (remote_ids, remotes): (Vec<String>, Vec<RemoteOption>) = ranking
            .estimates
            .iter()
            .filter(|e| e.worker_id != origin_id)
            .filter_map(|e| {
                let probe = probed
                    .iter()
                    .find(|p| p.registered.profile.worker_id == e.worker_id)?;
                let option = RemoteOption {
                    execution_time_ms: e.execution_time_ms * scale,
                    energy_joules: e.energy_joules * scale,
                    link: probe.link(),
                };
                Some((e.worker_id.clone(), option))
            })
            .unzip();
        let input = OffloadInput {
            records: descriptor.records,
            local_time_ms: descriptor.estimated_local_ms,
            local_energy_joules: local.energy_joules * scale,
            origin_link: origin_probe.link(),
            remotes,
        };

        match decide(&input, self.scheduler.objectives, self.config.policy) {
            OffloadDecision::Offload(split) => {
                let plan = JobPlan {
                    job_id: descriptor.job_id.clone(),
                    state: JobState::AwaitingSubtasks as i32,
                    reason: "beneficial".into(),
                    local_records: split.local_records,
                    remote_records: split.remote_records.clone(),
                    estimated_local_energy_joules: input.local_energy_joules,
                    ..estimates(descriptor, &split)
                };
                let workers = split
                    .remote_workers
                    .iter()
                    .map(|index| remote_ids[*index].clone())
                    .collect();
                (plan, workers)
            }
            OffloadDecision::Local { reason, rejected } => {
                let (mut plan, workers) = local_plan(reason.as_str(), rejected.as_ref());
                plan.estimated_local_energy_joules = input.local_energy_joules;
                (plan, workers)
            }
        }
    }

    /// Take over the input of a planned subtask and start looking for a worker.
    pub fn submit_subtask(
        self: &Arc<Self>,
        origin_id: &str,
        submission: SubtaskSubmission,
    ) -> Result<SubtaskState, JobError> {
        let (state, is_new) = self.table().accept_input(
            &submission.job_id,
            origin_id,
            submission.index,
            &submission.subtask_id,
            submission.input,
            submission.input_sha256,
            Utc::now(),
            Instant::now(),
        )?;
        if is_new {
            self.spawn_assignment(submission.job_id, submission.index);
        }
        Ok(state)
    }

    fn spawn_assignment(self: &Arc<Self>, job_id: String, index: u32) {
        let coordinator = Arc::clone(self);
        tokio::spawn(async move { coordinator.assign(&job_id, index).await });
    }

    /// Place a pending subtask, waiting for a busy worker and moving on from a
    /// failed one while attempts remain.
    async fn assign(&self, job_id: &str, index: u32) {
        let recheck = self.config.subtask_timeout / 10;
        // Since when workers have been too busy with work other than this job.
        let mut blocked_since: Option<Instant> = None;
        loop {
            // Listening starts before looking, so that no signal is missed.
            let slot_freed = self.slot_freed.notified();
            tokio::pin!(slot_freed);
            slot_freed.as_mut().enable();
            let may_wait =
                blocked_since.is_none_or(|since| since.elapsed() < self.config.subtask_timeout);

            let (attempt, assignment, uri) = match self.place(job_id, index, may_wait).await {
                Placement::Assign(chosen) => *chosen,
                Placement::Settled => return,
                Placement::Wait { queued } => {
                    if queued {
                        blocked_since = None;
                    } else {
                        blocked_since.get_or_insert_with(Instant::now);
                    }
                    let _ = tokio::time::timeout(recheck, slot_freed).await;
                    continue;
                }
            };
            println!(
                "[SUBTASK] {} assigned to {} (attempt {})",
                attempt.subtask_id,
                assignment.worker.worker_id,
                attempt.tried.len() + 1
            );

            match self
                .send_assignment(job_id, &attempt, &assignment, &uri)
                .await
            {
                Ok(()) => {
                    self.table()
                        .confirm_assignment(job_id, index, assignment.id);
                    return;
                }
                // Something else took the core in the meantime.
                Err(Refusal::Busy(detail)) if may_wait => {
                    if !self.worker_was_busy(job_id, index, assignment.id, &detail) {
                        return;
                    }
                    blocked_since.get_or_insert_with(Instant::now);
                    let _ = tokio::time::timeout(recheck, slot_freed).await;
                }
                Err(Refusal::Busy(detail) | Refusal::Failed(detail)) => {
                    if !self.attempt_failed(
                        job_id,
                        index,
                        assignment.id,
                        "assignment_failed",
                        &detail,
                    ) {
                        return;
                    }
                }
            }
        }
    }

    /// Find a worker with a free core for a pending subtask and bind it.
    ///
    /// The plan's estimates hold for the worker each part was sized for, so that
    /// worker comes first and is waited for while it is busy. Only if it is gone,
    /// repeatedly silent, has failed this subtask, or stays busy with other work for too long
    /// (`may_wait` is false) does the scheduler choose among the others. Without
    /// any, the subtask goes back to its origin.
    async fn place(&self, job_id: &str, index: u32, may_wait: bool) -> Placement {
        let _turn = self.choosing.lock().await;
        let Some(attempt) = self.table().pending_attempt(job_id, index) else {
            return Placement::Settled;
        };
        let mut excluded = attempt.tried.clone();
        excluded.push(attempt.origin_id.clone());
        let mut workers = self.real_workers_except(&excluded).await;

        let planned = workers
            .iter()
            .position(|w| w.profile.worker_id == attempt.planned_worker)
            .map(|position| workers.swap_remove(position));
        if let Some(planned) = planned.filter(|_| may_wait) {
            for _ in 0..PLANNED_WORKER_PROBES {
                let found = self.look_for_free_core(vec![planned.clone()], &attempt);
                match found.await {
                    Ok(free) if free.is_empty() => continue,
                    Ok(free) => {
                        if let Some(placement) = self.bind(job_id, index, &attempt, free) {
                            return placement;
                        }
                        break;
                    }
                    Err(wait) => return wait,
                }
            }
        }

        // Workers that are part of the plan were judged useful for this job;
        // the others were not, or came later.
        let (participants, others): (Vec<_>, Vec<_>) = workers
            .into_iter()
            .partition(|w| attempt.participants.contains(&w.profile.worker_id));
        let mut wait = None;
        for group in [participants, others] {
            match self.look_for_free_core(group, &attempt).await {
                Ok(free) if free.is_empty() => {}
                Ok(free) => {
                    if let Some(placement) = self.bind(job_id, index, &attempt, free) {
                        return placement;
                    }
                }
                Err(busy) => wait = wait.or(Some(busy)),
            }
        }
        if let Some(wait) = wait.filter(|_| may_wait) {
            return wait;
        }

        println!(
            "[SUBTASK] {} has no eligible worker left; returned to its origin",
            attempt.subtask_id
        );
        self.table().give_up(job_id, index, "no_eligible_worker");
        Placement::Settled
    }

    /// Those of `workers` that answer and have a free core. If all that answer
    /// are busy, the error says how to wait for them.
    async fn look_for_free_core(
        &self,
        mut workers: Vec<RegisteredWorker>,
        attempt: &PendingAttempt,
    ) -> Result<Vec<Probed>, Placement> {
        let queued = workers
            .iter()
            .any(|w| attempt.in_flight.contains_key(&w.profile.worker_id));
        let known = workers.len();
        // No need to ask a worker that the master itself has filled up.
        workers.retain(|w| {
            let occupied = attempt.occupied.get(&w.profile.worker_id);
            occupied.copied().unwrap_or(0) < w.profile.cpu_cores
        });
        let mut busy = workers.len() < known;

        let mut probed = self.probe(workers).await;
        let answered = probed.len();
        probed.retain(|p| p.has_free_core(&attempt.occupied));
        busy |= probed.len() < answered;

        if probed.is_empty() && busy {
            Err(Placement::Wait { queued })
        } else {
            Ok(probed)
        }
    }

    /// Bind a pending subtask to the best of `workers`, as ranked by the
    /// scheduler. Returns `None` if it finds none of them suitable.
    fn bind(
        &self,
        job_id: &str,
        index: u32,
        attempt: &PendingAttempt,
        workers: Vec<Probed>,
    ) -> Option<Placement> {
        let candidates: Vec<_> = workers.iter().map(|p| p.candidate.clone()).collect();
        let workload = hash_workload(&attempt.subtask_id, attempt.records, attempt.rounds);
        let started = Instant::now();
        let ranking = self.rank(&candidates, &workload).ok()?;
        let decision_seconds = started.elapsed().as_secs_f64();

        let best = &ranking.estimates.first()?.worker_id;
        let worker = workers
            .into_iter()
            .map(|p| p.registered)
            .find(|w| w.profile.worker_id == *best)?;
        let worker_session = worker.session_token?;

        let timeout = self.config.subtask_timeout
            + Duration::from_secs_f64(
                attempt.estimated_offload_ms / 1000.0 * TIMEOUT_ESTIMATE_FACTOR,
            );
        let assignment = Assignment {
            id: Uuid::new_v4(),
            worker: worker.profile.clone(),
            worker_session,
            workload: workload.clone(),
            submitted_at: attempt.submitted_at,
            deadline: Instant::now() + timeout,
        };
        if !self
            .table()
            .begin_assignment(job_id, index, assignment.clone())
        {
            return Some(Placement::Settled);
        }

        self.metrics
            .record_subtask_assigned(&worker.profile.worker_id);
        self.metrics.record_scheduling_decision(
            workload.task_kind,
            &ranking.estimates[0],
            ranking.source,
            ranking.fallback_reason,
            decision_seconds,
        );
        let model = self.scheduler.model_identity.as_ref();
        self.persistence.try_enqueue_decision(DecisionRecordEvent {
            decision_uuid: assignment.id,
            workload,
            submitted_at: attempt.submitted_at,
            decided_at: Utc::now(),
            candidates,
            rankings: ranking.estimates,
            prediction_source: ranking.source,
            fallback_reason: ranking.fallback_reason,
            model_artifact_path: model.map(|m| m.artifact_path.clone()),
            model_sha256: model.map(|m| m.sha256.clone()),
            objectives: self.scheduler.objectives,
            decision_latency_ms: decision_seconds * 1000.0,
        });

        Some(Placement::Assign(Box::new((
            attempt.clone(),
            assignment,
            worker.endpoint.grpc_uri(),
        ))))
    }

    async fn send_assignment(
        &self,
        job_id: &str,
        attempt: &PendingAttempt,
        assignment: &Assignment,
        uri: &str,
    ) -> Result<(), Refusal> {
        let worker_id = &assignment.worker.worker_id;
        let channel = self
            .channels
            .get(worker_id, uri)
            .await
            .map_err(Refusal::Failed)?;
        let call = SubtaskAssignment {
            worker_id: worker_id.clone(),
            session_token: assignment.worker_session.to_string(),
            assignment_id: assignment.id.to_string(),
            job_id: job_id.to_string(),
            subtask_id: attempt.subtask_id.clone(),
            kind: attempt.kind as i32,
            rounds: attempt.rounds,
            input: attempt.input.as_ref().clone(),
            input_sha256: attempt.input_sha256.clone(),
        };

        let mut client = WorkerServiceClient::new(channel);
        match tokio::time::timeout(ASSIGN_TIMEOUT, client.assign_subtask(call)).await {
            Err(_) => Err(Refusal::Failed("the worker did not confirm in time".into())),
            Ok(Err(status)) if status.code() == Code::ResourceExhausted => {
                Err(Refusal::Busy(status.message().into()))
            }
            Ok(Err(status)) => Err(Refusal::Failed(status.to_string())),
            Ok(Ok(ack)) => {
                let ack = ack.into_inner();
                if ack.accepted {
                    Ok(())
                } else {
                    Err(Refusal::Failed(ack.message))
                }
            }
        }
    }

    /// Take back an assignment its worker had no free core for. Returns whether
    /// the subtask is pending again.
    fn worker_was_busy(&self, job_id: &str, index: u32, assignment_id: Uuid, detail: &str) -> bool {
        const REASON: &str = "worker_busy";
        let released = self
            .table()
            .release_assignment(job_id, index, assignment_id);
        let Some(assignment) = released else {
            return false;
        };
        let worker_id = assignment.worker.worker_id.clone();
        println!(
            "[SUBTASK] {} waits for {worker_id}: {detail}",
            assignment.workload.task_id
        );
        self.metrics
            .record_subtask_attempt_failed(&worker_id, REASON);
        self.record_execution(assignment, None, format!("{REASON}: {detail}"));
        true
    }

    /// Record a failed attempt. Returns whether the subtask should be tried on
    /// another worker.
    fn attempt_failed(
        &self,
        job_id: &str,
        index: u32,
        assignment_id: Uuid,
        reason: &'static str,
        detail: &str,
    ) -> bool {
        let next = self
            .table()
            .fail_attempt(job_id, index, assignment_id, reason);
        let (assignment, retry) = match next {
            AfterFailure::NotCurrent => return false,
            AfterFailure::Retry(assignment) => (assignment, true),
            AfterFailure::Exhausted(assignment) => (assignment, false),
        };
        self.slot_freed.notify_waiters();

        let worker_id = assignment.worker.worker_id.clone();
        eprintln!(
            "[SUBTASK] {} failed on {worker_id}: {reason} ({detail}); {}",
            assignment.workload.task_id,
            if retry {
                "looking for another worker"
            } else {
                "no attempts left, returned to its origin"
            }
        );
        self.metrics
            .record_subtask_attempt_failed(&worker_id, reason);
        self.record_execution(assignment, None, format!("{reason}: {detail}"));
        retry
    }

    /// Persist how an attempt ended. `measured` is absent for a failure.
    fn record_execution(
        &self,
        assignment: Assignment,
        measured: Option<(f64, f64)>,
        result_message: String,
    ) {
        self.persistence
            .try_enqueue_execution(ExecutionCompletedEvent {
                requested_decision_uuid: assignment.id,
                workload: assignment.workload,
                submitted_at: assignment.submitted_at,
                worker_profile: assignment.worker,
                success: measured.is_some(),
                reported_execution_time_ms: measured.map(|(time, _)| time),
                estimated_energy_joules: measured.map(|(_, energy)| energy),
                result_message,
                completed_at: Utc::now(),
            });
    }

    /// Judge a result delivered by an authenticated worker.
    pub fn report_result(
        self: &Arc<Self>,
        worker_id: &str,
        result: SubtaskResult,
    ) -> Result<ResultDisposition, JobError> {
        let assignment_id = Uuid::parse_str(&result.assignment_id)
            .map_err(|_| JobError::Invalid("assignment_id is not a UUID".into()))?;
        let job_id = result.job_id.clone();
        let subtask_id = result.subtask_id.clone();
        let measured = (result.execution_time_ms, result.estimated_energy_joules);
        let message = result.message.clone();

        let (index, verdict) = {
            let mut table = self.table();
            let index = table
                .locate(&job_id, &subtask_id)
                .ok_or(JobError::Unknown)?;
            (
                index,
                table.accept_result(worker_id, index, assignment_id, result),
            )
        };

        let (label, outcome) = match verdict {
            Verdict::Accepted(assignment) => {
                self.slot_freed.notify_waiters();
                println!(
                    "[SUBTASK] {subtask_id} completed by {worker_id} in {:.1} ms",
                    measured.0
                );
                self.record_execution(assignment, Some(measured), message);
                ("accepted", Ok(ResultDisposition::Accepted))
            }
            Verdict::AttemptFailed {
                disposition,
                reason,
            } => {
                let (label, kind) = if disposition == ResultDisposition::Invalid {
                    ("invalid", "invalid_result")
                } else {
                    ("worker_failure", "execution_failed")
                };
                if self.attempt_failed(&job_id, index, assignment_id, kind, &reason) {
                    self.spawn_assignment(job_id, index);
                }
                (label, Ok(disposition))
            }
            Verdict::Duplicate => ("duplicate", Ok(ResultDisposition::Duplicate)),
            Verdict::Stale => ("stale", Ok(ResultDisposition::Stale)),
            Verdict::NotAssignee => {
                eprintln!(
                    "[SUBTASK] {subtask_id}: refused a result from {worker_id}, which does not hold the assignment"
                );
                ("unauthorized", Err(JobError::NotOwner))
            }
        };
        self.metrics.record_subtask_result(worker_id, label);
        outcome
    }

    /// Hand the origin its next finished subtask, waiting briefly for one.
    pub async fn collect(
        &self,
        origin_id: &str,
        request: CollectRequest,
    ) -> Result<CollectResponse, JobError> {
        let wait = Duration::from_millis(u64::from(request.max_wait_ms)).min(MAX_COLLECT_WAIT);
        let deadline = tokio::time::Instant::now() + wait;

        loop {
            let (state, outcome, outstanding, changed) = self.table().collect(
                &request.job_id,
                origin_id,
                &request.acknowledged_subtask_ids,
                Instant::now(),
            )?;
            let nothing_to_wait_for =
                outstanding == 0 || matches!(state, JobState::Completed | JobState::Failed);
            if outcome.is_some()
                || nothing_to_wait_for
                || tokio::time::timeout_at(deadline, changed.notified())
                    .await
                    .is_err()
            {
                return Ok(CollectResponse {
                    state: state as i32,
                    outcome,
                    outstanding,
                });
            }
        }
    }

    /// Apply the origin's report on how its job ended.
    pub fn report_job(&self, origin_id: &str, report: &JobReport) -> Result<JobState, JobError> {
        let (state, ended_now) = self.table().report(
            &report.job_id,
            origin_id,
            report.success,
            &report.recovered_subtask_ids,
            Instant::now(),
        )?;
        if !ended_now {
            return Ok(state);
        }
        self.slot_freed.notify_waiters();
        self.metrics.record_job_finished(report.success);
        self.publish_active();
        println!(
            "[JOB] {} {} by {origin_id}: total={:.0}ms recovered_by_origin={} result_sha256={} {}",
            report.job_id,
            state.as_str_name(),
            report.total_time_ms,
            report.recovered_subtask_ids.len(),
            report
                .result_sha256
                .iter()
                .take(8)
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            report.message,
        );
        Ok(state)
    }

    /// Withdraw attempts that timed out or lost their worker, and fail jobs
    /// whose origin is gone.
    pub async fn sweep(self: &Arc<Self>) {
        if self.table().active() == 0 {
            return;
        }
        let now = Instant::now();
        let utc_now = Utc::now();
        let workers = self.registry.all().await;

        // Registering again issues a new session. The process may have restarted
        // and lost its work, so the old session's assignments are replaced.
        let live: HashSet<(&str, Uuid)> = workers
            .iter()
            .filter(|w| w.lease_valid_at(utc_now))
            .filter_map(|w| Some((w.profile.worker_id.as_str(), w.session_token?)))
            .collect();

        let in_flight = self.table().in_flight();
        for (job_id, index, assignment) in in_flight {
            let holder = (
                assignment.worker.worker_id.as_str(),
                assignment.worker_session,
            );
            let (reason, detail) = if !live.contains(&holder) {
                ("worker_lost", "its session ended")
            } else if now >= assignment.deadline {
                ("timeout", "no result before the deadline")
            } else {
                continue;
            };
            if self.attempt_failed(&job_id, index, assignment.id, reason, detail) {
                self.spawn_assignment(job_id, index);
            }
        }

        let origin_lost = |origin: &str| {
            !workers.iter().any(|w| {
                let tolerated = i64::from(w.lease_seconds) + ORIGIN_LOST_GRACE_SECONDS;
                w.profile.worker_id == origin
                    && utc_now.signed_duration_since(w.last_heartbeat_at)
                        <= ChronoDuration::seconds(tolerated)
            })
        };
        let expired = self.table().expire(now, origin_lost);
        for (job_id, reason) in expired {
            eprintln!("[JOB] {job_id} FAILED: {reason}");
            self.metrics.record_job_finished(false);
            self.slot_freed.notify_waiters();
        }
        self.publish_active();
    }

    pub async fn run_sweeper(self: Arc<Self>) {
        let mut interval = tokio::time::interval(SWEEP_INTERVAL);
        loop {
            interval.tick().await;
            self.sweep().await;
        }
    }
}

/// How many tasks a worker is running, or `None` if it does not answer.
async fn active_tasks(channels: &ChannelPool, registered: &RegisteredWorker) -> Option<u32> {
    let worker_id = &registered.profile.worker_id;
    let channel = channels
        .get(worker_id, &registered.endpoint.grpc_uri())
        .await
        .ok()?;
    let request = WorkerStatusRequest {
        worker_id: worker_id.clone(),
    };
    let status = WorkerServiceClient::new(channel)
        .get_worker_status(request)
        .await
        .inspect_err(|error| eprintln!("Could not read the status of {worker_id}: {error}"))
        .ok()?;
    Some(status.into_inner().active_tasks)
}

fn estimates(descriptor: &JobDescriptor, split: &SplitEstimate) -> JobPlan {
    JobPlan {
        estimated_local_ms: descriptor.estimated_local_ms,
        estimated_offload_ms: split.time_ms,
        estimated_network_ms: split.network_ms,
        estimated_offload_energy_joules: split.energy_joules,
        expected_benefit: split.benefit,
        ..JobPlan::default()
    }
}

fn local_plan(
    descriptor: &JobDescriptor,
    reason: &str,
    rejected: Option<&SplitEstimate>,
) -> JobPlan {
    JobPlan {
        job_id: descriptor.job_id.clone(),
        state: JobState::LocalOnly as i32,
        reason: reason.into(),
        local_records: descriptor.records,
        estimated_local_ms: descriptor.estimated_local_ms,
        ..rejected.map_or_else(JobPlan::default, |split| estimates(descriptor, split))
    }
}

#[cfg(test)]
#[path = "offload_tests.rs"]
mod tests;
