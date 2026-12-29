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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use chrono::{Duration as ChronoDuration, Utc};
use scheduler_core::adaptive::{Replacement, Selection, WorkClass};
use scheduler_core::baseline;
use scheduler_core::offload::{
    Link, MAX_JOB_RECORDS, MAX_RECORDS_PER_SUBTASK, OffloadDecision, OffloadInput, OffloadPolicy,
    RECORD_BYTES, RemoteOption, SplitEstimate, decide,
};
use scheduler_core::scheduler::{
    ObjectivePredictor, RankingOutcome, WorkerCandidate, rank_workers_with_predictor_detailed,
    rescore,
};
use scheduler_core::{SchedulingObjectives, TaskKind, WorkerKind, Workload};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tonic::Code;
use uuid::Uuid;

use crate::adaptive::{AdaptiveScheduler, Choice, added_cost_ms};
use crate::channel_pool::ChannelPool;
use crate::db::{DecisionRecordEvent, ExecutionCompletedEvent, PersistenceClient};
use crate::jobs::{
    AfterFailure, Assignment, Expectation, JobError, JobTable, NewJob, PendingAttempt, PlanBasis,
    Straggler, Verdict,
};
use crate::metrics::{ControllerMetrics, prediction_source_label};
use crate::registry::{RegisteredWorker, WorkerRegistry};
use crate::task_loop::{ModelIdentity, PROBE_TIMEOUT, ProbedWorker, is_fresh, probe_worker};
use crate::worker::worker_service_client::WorkerServiceClient;
use crate::worker::{
    AttemptReport, CollectRequest, CollectResponse, JobDescriptor, JobKind, JobPlan, JobReport,
    JobState, ResultDisposition, SchedulingPolicy, SubtaskAssignment, SubtaskResult, SubtaskState,
    SubtaskSubmission, WorkerStatusRequest,
};

/// Rounds of the hash kernel that count as one scheduler workload unit. The
/// scheduler's heuristic allots one core-millisecond to 1,000 units, which is in
/// the order of what 1,000,000 rounds take.
const ROUNDS_PER_WORKLOAD_UNIT: u64 = 1_000;
const TIMED_OUT: &str = "timeout";
const MAX_ESTIMATED_LOCAL_MS: f64 = 24.0 * 3_600_000.0;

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
    /// Whether a job may choose the policy it is scheduled with.
    pub allow_policy_choice: bool,
}

impl Default for OffloadConfig {
    fn default() -> Self {
        Self {
            policy: OffloadPolicy::default(),
            subtask_timeout: Duration::from_secs(10),
            max_attempts: 3,
            allow_policy_choice: false,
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
        config.allow_policy_choice = std::env::var("ALLOW_BENCHMARK_POLICIES")
            .is_ok_and(|v| v.trim().eq_ignore_ascii_case("true"));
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
    adaptive: Arc<AdaptiveScheduler>,
    table: Mutex<JobTable>,
    /// Held while a worker is being chosen, so that two subtasks choosing at the
    /// same time see each other's assignment.
    choosing: tokio::sync::Mutex<()>,
    /// Signalled when a worker may have a free core again.
    slot_freed: Notify,
    /// Whose turn it is to begin with, for the round-robin baseline.
    next_turn: AtomicUsize,
}

/// A worker that answered, with the round trip its answer took.
struct Probed {
    registered: RegisteredWorker,
    candidate: WorkerCandidate,
    /// Its telemetry was not sampled before this.
    sampled_after: Instant,
    rtt_ms: f64,
    /// Its link as reported, but never better than observed.
    link: Link,
    /// Tasks running on it at this moment, whoever sent them.
    active_tasks: u32,
}

impl Probed {
    /// Whether a core is free. `occupied` also counts assignments that are still
    /// on their way to the worker.
    fn has_free_core(&self, occupied: &HashMap<String, u32>) -> bool {
        let profile = &self.registered.profile;
        let occupied = occupied.get(&profile.worker_id).copied().unwrap_or(0);
        self.active_tasks.max(occupied) < profile.cpu_cores
    }
}

/// What one part is expected to take on a particular worker.
#[derive(Debug, Clone, Copy)]
struct PartCost {
    execution_ms: f64,
    /// Including latency and the transfer of input and result.
    total_ms: f64,
}

/// Why a worker is bound to a subtask, as recorded with the decision.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Role {
    /// Takes the pending subtask.
    Main(&'static str),
    /// Runs alongside the straggling assignment with this id.
    Backup(Uuid),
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

/// Outcome of reviewing a planned placement.
enum Reviewed {
    /// Choose among these, for the stated reason.
    Take(Vec<Probed>, &'static str),
    /// Have the origin compute the part.
    Return,
    /// The planned worker's telemetry expired meanwhile; ask it again.
    Expired,
}

/// Leave out workers whose telemetry is too old by now. Samples age while other
/// workers are awaited, so this comes right before every ranking.
fn retain_fresh(probed: &mut Vec<Probed>) {
    let now = Instant::now();
    probed.retain(|p| is_fresh(p.sampled_after, now));
}

/// Why a worker did not take an assignment.
enum Refusal {
    /// It has no free core; nothing is wrong with it.
    Busy(String),
    Failed(String),
}

/// Duration of hashing work on an imaginary machine that computes a million rounds
/// per millisecond. Unlike the scheduler's estimates it is strictly proportional
/// to the work, so parts and jobs of any size can be compared through it.
fn nominal_ms(records: u64, rounds: u32) -> f64 {
    records as f64 * f64::from(rounds) / 1e6
}

/// Time a payload spends on the way to a worker and its result on the way back.
fn round_trip_ms(origin: Link, worker: Link, bytes: f64) -> f64 {
    2.0 * (origin.latency_ms + worker.latency_ms)
        + 2.0 * (origin.transfer_ms(bytes) + worker.transfer_ms(bytes))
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
        adaptive: Arc<AdaptiveScheduler>,
    ) -> Self {
        Self {
            registry,
            channels,
            metrics,
            persistence,
            scheduler,
            table: Mutex::new(JobTable::new(config.max_attempts)),
            config,
            adaptive,
            choosing: tokio::sync::Mutex::new(()),
            slot_freed: Notify::new(),
            next_turn: AtomicUsize::new(0),
        }
    }

    fn table(&self) -> MutexGuard<'_, JobTable> {
        self.table.lock().expect("job table mutex poisoned")
    }

    fn publish_active(&self) {
        let active = self.table().active();
        self.metrics.set_active_jobs(active);
    }

    /// What adapts a job: its own learner, or else the state shared by all.
    fn learner<'a>(
        &'a self,
        own: &'a Option<Arc<AdaptiveScheduler>>,
    ) -> &'a Arc<AdaptiveScheduler> {
        own.as_ref().unwrap_or(&self.adaptive)
    }

    /// Read current telemetry from `workers`, all at once. Workers that do not
    /// answer in time are left out.
    async fn probe(
        &self,
        workers: Vec<RegisteredWorker>,
        learner: &AdaptiveScheduler,
    ) -> Vec<Probed> {
        let mut probes = JoinSet::new();
        for registered in workers {
            let channels = Arc::clone(&self.channels);
            probes.spawn(tokio::time::timeout(PROBE_TIMEOUT, async move {
                let started = Instant::now();
                let ProbedWorker {
                    candidate,
                    sampled_after,
                } = probe_worker(&channels, &registered).await?;
                let rtt_ms = started.elapsed().as_secs_f64() * 1000.0;
                // Telemetry is sampled once a second; whether a core is free has
                // to be known as of now.
                let active_tasks = active_tasks(&channels, &registered).await?;
                Some((registered, candidate, sampled_after, rtt_ms, active_tasks))
            }));
        }

        let mut answered = Vec::new();
        while let Some(joined) = probes.join_next().await {
            if let Ok(Ok(Some((registered, candidate, sampled_after, rtt_ms, active_tasks)))) =
                joined
            {
                answered.push(Probed {
                    link: learner.observe_link(&candidate.telemetry, rtt_ms),
                    registered,
                    candidate,
                    sampled_after,
                    rtt_ms,
                    active_tasks,
                });
            }
        }
        retain_fresh(&mut answered);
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
        let policy = self.requested_policy(&descriptor)?;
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

        let started = Instant::now();
        let mut probing = Duration::ZERO;
        let (mut plan, planned_workers, basis) = if descriptor.partitionable {
            self.plan_with(policy, origin, &descriptor, &mut probing)
                .await
        } else {
            let plan = local_plan(&descriptor, "not_partitionable", None);
            (plan, Vec::new(), PlanBasis::default())
        };
        let planning = started.elapsed();
        plan.policy = policy.map(|policy| policy as i32);
        plan.planning_ms = planning.as_secs_f64() * 1000.0;
        plan.decision_ms = planning.saturating_sub(probing).as_secs_f64() * 1000.0;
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
                basis,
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

    /// The policy a job asks for. Refused rather than ignored if it cannot be
    /// honoured: a benchmark must not attribute results to the wrong policy.
    fn requested_policy(
        &self,
        descriptor: &JobDescriptor,
    ) -> Result<Option<SchedulingPolicy>, JobError> {
        let Some(requested) = descriptor.policy else {
            return Ok(None);
        };
        let invalid = |message: &str| Err(JobError::Invalid(message.into()));
        if !self.config.allow_policy_choice {
            return invalid("this master does not let jobs choose a scheduling policy");
        }
        match SchedulingPolicy::try_from(requested) {
            Err(_) | Ok(SchedulingPolicy::Unspecified) => invalid("unknown scheduling policy"),
            Ok(SchedulingPolicy::Adaptive | SchedulingPolicy::AdaptiveCold)
                if !self.adaptive.config.enabled =>
            {
                invalid("adaptive scheduling is switched off on this master")
            }
            Ok(policy) => Ok(Some(policy)),
        }
    }

    /// Plan a partitionable job with the policy it asked for, if any. The time
    /// spent waiting for telemetry is added to `probing`.
    async fn plan_with(
        &self,
        policy: Option<SchedulingPolicy>,
        origin: RegisteredWorker,
        descriptor: &JobDescriptor,
        probing: &mut Duration,
    ) -> (JobPlan, Vec<String>, PlanBasis) {
        let separate = |enabled| Some(Arc::new(self.adaptive.separate(enabled)));
        match policy {
            None | Some(SchedulingPolicy::Unspecified | SchedulingPolicy::Adaptive) => {
                self.plan(origin, descriptor, None, probing).await
            }
            Some(SchedulingPolicy::AdaptiveCold) => {
                self.plan(origin, descriptor, separate(true), probing).await
            }
            Some(SchedulingPolicy::Static) => {
                self.plan(origin, descriptor, separate(false), probing)
                    .await
            }
            Some(SchedulingPolicy::LocalOnly) => {
                let plan = local_plan(descriptor, "local_only_policy", None);
                (plan, Vec::new(), PlanBasis::default())
            }
            Some(baseline @ (SchedulingPolicy::RoundRobin | SchedulingPolicy::LeastLoaded)) => {
                let learner = self.adaptive.separate(false);
                self.plan_baseline(baseline, origin, descriptor, learner, probing)
                    .await
            }
        }
    }

    /// Split a job as a baseline scheduler would. It estimates nothing, so the
    /// plan carries no expectations that a part could be compared with.
    async fn plan_baseline(
        &self,
        policy: SchedulingPolicy,
        origin: RegisteredWorker,
        descriptor: &JobDescriptor,
        learner: AdaptiveScheduler,
        probing: &mut Duration,
    ) -> (JobPlan, Vec<String>, PlanBasis) {
        let local_plan = |reason| {
            let plan = local_plan(descriptor, reason, None);
            (plan, Vec::new(), PlanBasis::default())
        };
        let origin_id = origin.profile.worker_id.clone();
        let mut workers = self
            .real_workers_except(std::slice::from_ref(&origin_id))
            .await;
        workers.sort_by(|a, b| a.profile.worker_id.cmp(&b.profile.worker_id));
        workers.truncate(self.config.policy.max_remote_workers);
        // The origin comes first and takes part like everybody else.
        workers.insert(0, origin);

        let (ids, shares): (Vec<String>, Vec<u64>) = if policy == SchedulingPolicy::RoundRobin {
            let first = self.next_turn.fetch_add(1, Ordering::Relaxed);
            let shares = baseline::round_robin(descriptor.records, workers.len(), first);
            let ids = workers.into_iter().map(|w| w.profile.worker_id);
            (ids.collect(), shares)
        } else {
            let started = Instant::now();
            let mut probed = self.probe(workers, &learner).await;
            *probing += started.elapsed();
            let id = |p: &Probed| p.registered.profile.worker_id.clone();
            probed.sort_by_key(|p| id(p) != origin_id);
            if probed.first().map(id).as_ref() != Some(&origin_id) {
                return local_plan("origin_unreachable");
            }
            let loads: Vec<f64> = probed
                .iter()
                .map(|p| {
                    let cores = f64::from(p.registered.profile.cpu_cores.max(1));
                    let utilization = p.candidate.telemetry.cpu_utilization;
                    utilization.max(f64::from(p.active_tasks) / cores)
                })
                .collect();
            let shares = baseline::least_loaded(descriptor.records, &loads);
            (probed.iter().map(id).collect(), shares)
        };

        let mut remote_records = Vec::new();
        let mut planned_workers = Vec::new();
        for (worker, share) in ids.iter().zip(&shares).skip(1) {
            let mut rest = *share;
            while rest > 0 {
                let part = rest.min(MAX_RECORDS_PER_SUBTASK);
                remote_records.push(part);
                planned_workers.push(worker.clone());
                rest -= part;
            }
        }
        if remote_records.is_empty() {
            return local_plan("no_eligible_remote_worker");
        }
        // Only for the deadline of the parts: what the largest share would take
        // on the origin.
        let largest = shares.iter().copied().max().unwrap_or(0) as f64;
        let plan = JobPlan {
            job_id: descriptor.job_id.clone(),
            state: JobState::AwaitingSubtasks as i32,
            reason: "baseline".into(),
            local_records: shares[0],
            remote_records,
            estimated_local_ms: descriptor.estimated_local_ms,
            estimated_offload_ms: descriptor.estimated_local_ms * largest
                / descriptor.records as f64,
            ..JobPlan::default()
        };
        let basis = PlanBasis {
            learner: Some(Arc::new(learner)),
            ..PlanBasis::default()
        };
        (plan, planned_workers, basis)
    }

    /// The plan for a partitionable job, the worker each of its remote parts was
    /// sized for, and what the plan assumes. The job is adapted by `own_learner`,
    /// or by the state shared by all jobs if it is `None`.
    async fn plan(
        &self,
        origin: RegisteredWorker,
        descriptor: &JobDescriptor,
        own_learner: Option<Arc<AdaptiveScheduler>>,
        probing: &mut Duration,
    ) -> (JobPlan, Vec<String>, PlanBasis) {
        let local_plan = |reason, rejected| {
            let plan = local_plan(descriptor, reason, rejected);
            (plan, Vec::new(), PlanBasis::default())
        };
        let learner = self.learner(&own_learner);
        let origin_id = origin.profile.worker_id.clone();
        let mut workers = self
            .real_workers_except(std::slice::from_ref(&origin_id))
            .await;
        if workers.is_empty() {
            return local_plan("no_eligible_remote_worker", None);
        }
        workers.push(origin);

        let started = Instant::now();
        let probed = self.probe(workers, learner).await;
        *probing += started.elapsed();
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
        // What was measured on a remote worker corrects them further.
        let scale = descriptor.estimated_local_ms / local.execution_time_ms;
        let nominal = nominal_ms(descriptor.records, descriptor.rounds);
        for estimate in &ranking.estimates {
            let probe = probed
                .iter()
                .find(|p| p.registered.profile.worker_id == estimate.worker_id);
            println!(
                "[JOB] {} candidate {}: whole job {:.0} ms, {:.1} J (estimates before feedback) at cpu={:.2} \
                 rtt={:.1}ms score={:.4} predictor={}",
                descriptor.job_id,
                estimate.worker_id,
                estimate.execution_time_ms * scale,
                estimate.energy_joules * scale,
                probe.map_or(0.0, |p| p.candidate.telemetry.cpu_utilization),
                probe.map_or(0.0, |p| p.rtt_ms),
                estimate.total_score,
                prediction_source_label(ranking.source),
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
                let prior_ms = e.execution_time_ms * scale;
                let execution_time_ms = learner.predict_offloaded(
                    &e.worker_id,
                    nominal,
                    prior_ms,
                    probe.candidate.telemetry.cpu_utilization,
                );
                let option = RemoteOption {
                    execution_time_ms,
                    // Energy is the product of time and an assumed power.
                    energy_joules: e.energy_joules
                        * if prior_ms > 0.0 {
                            scale * execution_time_ms / prior_ms
                        } else {
                            scale
                        },
                    link: probe.link,
                };
                Some((e.worker_id.clone(), option))
            })
            .unzip();
        let input = OffloadInput {
            records: descriptor.records,
            local_time_ms: descriptor.estimated_local_ms,
            local_energy_joules: local.energy_joules * scale,
            origin_link: origin_probe.link,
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
                let part_ms = split.remote_workers.iter().zip(&split.remote_records);
                let part_ms = part_ms
                    .map(|(index, records)| {
                        let remote = &input.remotes[*index];
                        let share = *records as f64 / input.records as f64;
                        let bytes = (records * RECORD_BYTES) as f64;
                        remote.execution_time_ms * share
                            + round_trip_ms(input.origin_link, remote.link, bytes)
                    })
                    .collect();
                let basis = PlanBasis {
                    scale,
                    source: Some(ranking.source),
                    origin_link: Some(input.origin_link),
                    part_ms,
                    learner: own_learner.clone(),
                };
                (plan, workers, basis)
            }
            OffloadDecision::Local { reason, rejected } => {
                let mut local = local_plan(reason.as_str(), rejected.as_ref());
                local.0.estimated_local_energy_joules = input.local_energy_joules;
                local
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
                    let now = Instant::now();
                    self.table()
                        .confirm_assignment(job_id, index, assignment.id, now);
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
    ///
    /// When the planned worker is ready, the part is reviewed once more: see
    /// [`Self::review`].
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
                        let (free, role) = match self.review(&attempt, free, &workers).await {
                            Reviewed::Take(free, reason) => (free, Role::Main(reason)),
                            Reviewed::Expired => continue,
                            Reviewed::Return => {
                                println!(
                                    "[SUBTASK] {} returned to its origin: conditions changed",
                                    attempt.subtask_id
                                );
                                self.table().give_up(job_id, index, "no_longer_beneficial");
                                return Placement::Settled;
                            }
                        };
                        if let Some(placement) = self.bind(job_id, index, &attempt, free, role) {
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
                    let role = Role::Main(Selection::BestScore.as_str());
                    if let Some(placement) = self.bind(job_id, index, &attempt, free, role) {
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

    /// Decide whether a part still belongs on its planned worker, given current
    /// telemetry, network conditions and feedback.
    ///
    /// The plan stands unless this worker got much slower than planned. Then the
    /// part goes to a clearly better worker, or back to the origin if that would
    /// be done with it sooner. A part is placed once, so it cannot move back and
    /// forth.
    async fn review(
        &self,
        attempt: &PendingAttempt,
        mut planned: Vec<Probed>,
        others: &[RegisteredWorker],
    ) -> Reviewed {
        const PLANNED: &str = "planned";
        let adaptive = self.learner(&attempt.learner).config;
        let policy = adaptive.replan;
        let cost_now = self
            .part_costs(attempt, &planned)
            .and_then(|costs| costs.values().next().copied());
        let Some(now) = cost_now.filter(|cost| {
            adaptive.enabled && policy.is_degraded(attempt.planned_ms, cost.total_ms)
        }) else {
            return Reviewed::Take(planned, PLANNED);
        };

        let mut others = self
            .look_for_free_core(others.to_vec(), attempt)
            .await
            .unwrap_or_default();
        retain_fresh(&mut planned);
        if planned.is_empty() {
            return Reviewed::Expired;
        }
        let costs = self.part_costs(attempt, &others).unwrap_or_default();
        let best = costs
            .iter()
            .min_by(|a, b| a.1.total_ms.total_cmp(&b.1.total_ms));
        let best_ms = best.map(|(_, cost)| cost.total_ms);
        let decision = policy.decide(now.total_ms, best_ms, attempt.origin_ms);
        let (outcome, reviewed) = match (decision, best) {
            (Replacement::Move, Some((best, _))) => {
                others.retain(|p| p.registered.profile.worker_id == *best);
                ("moved", Reviewed::Take(others, "replanned"))
            }
            (Replacement::Return, _) => ("returned", Reviewed::Return),
            _ => ("kept", Reviewed::Take(planned, PLANNED)),
        };
        self.metrics.record_placement_review(outcome);
        println!(
            "[SUBTASK] {} reviewed: {} planned {:.0} ms, now {:.0} ms; best other {:.0} ms, \
             origin {:.0} ms (estimates): {outcome}",
            attempt.subtask_id,
            attempt.planned_worker,
            attempt.planned_ms,
            now.total_ms,
            best_ms.unwrap_or(f64::NAN),
            attempt.origin_ms,
        );
        reviewed
    }

    /// What a part would take on each of `workers`, calculated like the plan but
    /// from current conditions. `None` if that would not be comparable.
    fn part_costs(
        &self,
        attempt: &PendingAttempt,
        workers: &[Probed],
    ) -> Option<HashMap<String, PartCost>> {
        let origin_link = attempt.origin_link?;
        let candidates: Vec<_> = workers.iter().map(|p| p.candidate.clone()).collect();
        // The plan's scale holds for the whole job; the model is not linear.
        let whole = hash_workload(&attempt.subtask_id, attempt.job_records, attempt.rounds);
        let ranking = self.rank(&candidates, &whole).ok()?;
        if Some(ranking.source) != attempt.source {
            return None;
        }
        let share = attempt.records as f64 / attempt.job_records as f64;
        let bytes = (attempt.records * RECORD_BYTES) as f64;
        let costs = ranking.estimates.into_iter().filter_map(|estimate| {
            let worker = workers
                .iter()
                .find(|p| p.registered.profile.worker_id == estimate.worker_id)?;
            let execution_ms = self.learner(&attempt.learner).predict_offloaded(
                &estimate.worker_id,
                nominal_ms(attempt.records, attempt.rounds),
                estimate.execution_time_ms * attempt.scale * share,
                worker.candidate.telemetry.cpu_utilization,
            );
            let total_ms = execution_ms + round_trip_ms(origin_link, worker.link, bytes);
            Some((
                estimate.worker_id,
                PartCost {
                    execution_ms,
                    total_ms,
                },
            ))
        });
        Some(costs.collect())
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

        let learner = self.learner(&attempt.learner);
        let mut probed = self.probe(workers, learner).await;
        let answered = probed.len();
        probed.retain(|p| p.has_free_core(&attempt.occupied));
        busy |= probed.len() < answered;

        if probed.is_empty() && busy {
            Err(Placement::Wait { queued })
        } else {
            Ok(probed)
        }
    }

    /// Correct the ranking of workers for a part by what the part is expected to
    /// take on each of them.
    fn adjust(
        &self,
        predicted: RankingOutcome,
        costs: Option<&HashMap<String, PartCost>>,
        workers: &[Probed],
        bytes: f64,
        learner: &AdaptiveScheduler,
    ) -> Choice {
        let before = predicted.estimates.clone();
        let Some(costs) = costs.filter(|_| learner.config.enabled) else {
            return Choice::new(&before, predicted, Selection::BestScore);
        };
        let mut estimates = predicted.estimates;
        for estimate in &mut estimates {
            if let Some(cost) = costs.get(&estimate.worker_id)
                && estimate.execution_time_ms > 0.0
            {
                // Energy is the product of time and an assumed power.
                estimate.energy_joules *= cost.execution_ms / estimate.execution_time_ms;
                estimate.execution_time_ms = cost.execution_ms;
            }
            let mut workers = workers.iter();
            if let Some(worker) =
                workers.find(|p| p.registered.profile.worker_id == estimate.worker_id)
            {
                let telemetry = &worker.candidate.telemetry;
                let reported = Link {
                    latency_ms: telemetry.network_latency_ms,
                    bandwidth_mbps: telemetry.network_bandwidth_mbps,
                };
                estimate.network_overhead_ms += added_cost_ms(reported, worker.link, bytes);
            }
        }
        let outcome = RankingOutcome {
            estimates: rescore(estimates, self.scheduler.objectives),
            source: predicted.source,
            fallback_reason: predicted.fallback_reason,
        };
        Choice::new(&before, outcome, Selection::BestScore)
    }

    /// Bind a subtask to the best of `workers`, as ranked by the scheduler.
    /// Returns `None` if it finds none of them suitable, or none with telemetry that
    /// is still fresh.
    fn bind(
        &self,
        job_id: &str,
        index: u32,
        attempt: &PendingAttempt,
        mut workers: Vec<Probed>,
        role: Role,
    ) -> Option<Placement> {
        retain_fresh(&mut workers);
        let candidates: Vec<_> = workers.iter().map(|p| p.candidate.clone()).collect();
        let workload = hash_workload(&attempt.subtask_id, attempt.records, attempt.rounds);
        let started = Instant::now();
        let predicted = self.rank(&candidates, &workload).ok()?;
        let costs = self.part_costs(attempt, &workers);
        let bytes = workload.input_size_bytes as f64;
        let Choice {
            outcome: ranking,
            predicted,
            ..
        } = self.adjust(
            predicted,
            costs.as_ref(),
            &workers,
            bytes,
            self.learner(&attempt.learner),
        );
        let decision_seconds = started.elapsed().as_secs_f64();

        let best = &ranking.estimates.first()?.worker_id;
        let cost = costs.as_ref().and_then(|costs| costs.get(best));
        let expectation = Expectation {
            nominal_ms: nominal_ms(attempt.records, attempt.rounds),
            expected_ms: cost.map_or(0.0, |cost| cost.execution_ms),
            cpu_utilization: candidates
                .iter()
                .find(|c| c.profile.worker_id == *best)
                .map_or(0.0, |c| c.telemetry.cpu_utilization),
        };
        let worker = workers
            .into_iter()
            .map(|p| p.registered)
            .find(|w| w.profile.worker_id == *best)?;
        let worker_session = worker.session_token?;

        let timeout = self.config.subtask_timeout
            + Duration::from_secs_f64(
                attempt.estimated_offload_ms / 1000.0 * TIMEOUT_ESTIMATE_FACTOR,
            );
        let assigned_at = Instant::now();
        let assignment = Assignment {
            id: Uuid::new_v4(),
            worker: worker.profile.clone(),
            worker_session,
            workload: workload.clone(),
            submitted_at: attempt.submitted_at,
            deadline: assigned_at + timeout,
            expectation,
            assigned_at,
            learner: attempt.learner.clone(),
            confirmed_at: None,
            is_backup: matches!(role, Role::Backup(_)),
        };
        let (begun, selection_reason) = {
            let mut table = self.table();
            let assignment = assignment.clone();
            match role {
                Role::Main(reason) => (table.begin_assignment(job_id, index, assignment), reason),
                Role::Backup(straggler) => (
                    table.begin_backup(job_id, index, straggler, assignment),
                    "backup",
                ),
            }
        };
        if !begun {
            return Some(Placement::Settled);
        }

        println!(
            "[SUBTASK] {} ranked by predictor: {}",
            attempt.subtask_id,
            prediction_source_label(ranking.source)
        );
        self.metrics
            .record_subtask_assigned(&worker.profile.worker_id);
        self.metrics.record_scheduling_decision(
            workload.task_kind,
            &predicted[0],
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
            predicted,
            rankings: ranking.estimates,
            selection_reason,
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
        let started = Instant::now();
        match tokio::time::timeout(ASSIGN_TIMEOUT, client.assign_subtask(call)).await {
            Err(_) => Err(Refusal::Failed("the worker did not confirm in time".into())),
            Ok(Err(status)) if status.code() == Code::ResourceExhausted => {
                Err(Refusal::Busy(status.message().into()))
            }
            Ok(Err(status)) => Err(Refusal::Failed(status.to_string())),
            Ok(Ok(ack)) => {
                let ack = ack.into_inner();
                if ack.accepted {
                    // The worker has received and checked the whole input.
                    self.learner(&attempt.learner).observe_transfer(
                        worker_id,
                        attempt.input.len(),
                        started.elapsed(),
                    );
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
        let released = {
            let mut table = self.table();
            let released = table.release_assignment(job_id, index, assignment_id);
            if let Some((assignment, _)) = &released {
                table.log_attempt(job_id, attempt_report(index, assignment, REASON, None));
            }
            released
        };
        let Some((assignment, released_to_pending)) = released else {
            return false;
        };
        let worker_id = assignment.worker.worker_id.clone();
        println!(
            "[SUBTASK] {} not taken by {worker_id}: {detail}",
            assignment.workload.task_id
        );
        self.metrics
            .record_subtask_attempt_failed(&worker_id, REASON);
        self.record_execution(assignment, None, format!("{REASON}: {detail}"));
        released_to_pending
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
        let next = {
            let mut table = self.table();
            let next = table.fail_attempt(job_id, index, assignment_id, reason);
            if let AfterFailure::Retry(assignment)
            | AfterFailure::Covered(assignment)
            | AfterFailure::Exhausted(assignment) = &next
            {
                table.log_attempt(job_id, attempt_report(index, assignment, reason, None));
            }
            next
        };
        let is_covered = matches!(next, AfterFailure::Covered(_));
        let (assignment, retry) = match next {
            AfterFailure::NotCurrent => return false,
            AfterFailure::Retry(assignment) => (assignment, true),
            AfterFailure::Covered(assignment) => {
                self.metrics.record_backup("survivor_continues");
                (assignment, false)
            }
            AfterFailure::Exhausted(assignment) => (assignment, false),
        };
        self.slot_freed.notify_waiters();

        let worker_id = assignment.worker.worker_id.clone();
        eprintln!(
            "[SUBTASK] {} failed on {worker_id}: {reason} ({detail}); {}",
            assignment.workload.task_id,
            if is_covered {
                "its other attempt continues"
            } else if retry {
                "looking for another worker"
            } else {
                "no attempts left, returned to its origin"
            }
        );
        self.metrics
            .record_subtask_attempt_failed(&worker_id, reason);
        if reason == TIMED_OUT {
            self.learn_from_overdue(&assignment);
        }
        self.record_execution(assignment, None, format!("{reason}: {detail}"));
        retry
    }

    /// Learn from an attempt that was given up while it was running. Its duration
    /// is unknown, but was at least the time that has passed.
    fn learn_from_overdue(&self, assignment: &Assignment) {
        let expected = assignment.expectation;
        let Some(confirmed_at) = assignment.confirmed_at else {
            return;
        };
        let elapsed_ms = confirmed_at.elapsed().as_secs_f64() * 1000.0;
        if elapsed_ms > expected.expected_ms {
            self.learner(&assignment.learner).observe_execution(
                &assignment.worker.worker_id,
                WorkClass::Offload,
                expected.nominal_ms,
                elapsed_ms,
                expected.cpu_utilization,
            );
        }
    }

    /// Learn from a verified result, and record how good the estimate was.
    fn learn_from_result(&self, assignment: &Assignment, actual_ms: f64) {
        let expected = assignment.expectation;
        self.metrics.record_prediction_ratio(
            "subtask",
            "adjusted",
            expected.expected_ms,
            actual_ms,
        );
        self.learner(&assignment.learner).observe_execution(
            &assignment.worker.worker_id,
            WorkClass::Offload,
            expected.nominal_ms,
            actual_ms,
            expected.cpu_utilization,
        );
    }

    /// Start a second attempt for a straggler on another worker, if one has a
    /// free core and can be expected to need less time than has already passed.
    /// The straggler continues; the first valid result wins.
    async fn back_up(self: Arc<Self>, straggler: Straggler) {
        let Straggler {
            job_id,
            index,
            assignment_id,
            worker_id,
            elapsed,
            is_new,
        } = straggler;
        let elapsed_ms = elapsed.as_secs_f64() * 1000.0;
        if is_new {
            self.metrics.record_straggler(&worker_id);
            println!(
                "[SUBTASK] {job_id} part {index} is straggling on {worker_id}: {elapsed_ms:.0} ms so far"
            );
        }

        let bound = {
            let _turn = self.choosing.lock().await;
            let described = self.table().backup_attempt(&job_id, index, assignment_id);
            let Some(attempt) = described else {
                return;
            };
            let mut excluded = attempt.tried.clone();
            excluded.push(attempt.origin_id.clone());
            let workers = self.real_workers_except(&excluded).await;
            let mut free = self
                .look_for_free_core(workers, &attempt)
                .await
                .unwrap_or_default();
            let costs = self.part_costs(&attempt, &free).unwrap_or_default();
            free.retain(|p| {
                let cost = costs.get(&p.registered.profile.worker_id);
                cost.is_some_and(|cost| cost.total_ms < elapsed_ms)
            });
            if free.is_empty() {
                if is_new {
                    self.metrics.record_backup("no_suitable_worker");
                }
                return;
            }
            self.bind(&job_id, index, &attempt, free, Role::Backup(assignment_id))
        };
        let Some(Placement::Assign(chosen)) = bound else {
            return;
        };
        let (attempt, assignment, uri) = *chosen;
        self.metrics.record_backup("started");
        println!(
            "[SUBTASK] {} also assigned to {} as a backup",
            attempt.subtask_id, assignment.worker.worker_id
        );
        match self
            .send_assignment(&job_id, &attempt, &assignment, &uri)
            .await
        {
            Ok(()) => {
                let now = Instant::now();
                self.table()
                    .confirm_assignment(&job_id, index, assignment.id, now);
            }
            // The straggler may have failed meanwhile. Then the subtask is pending
            // again and nobody else is looking for a worker.
            Err(Refusal::Busy(detail)) => {
                if self.worker_was_busy(&job_id, index, assignment.id, &detail) {
                    self.spawn_assignment(job_id, index);
                }
            }
            Err(Refusal::Failed(detail)) => {
                let reason = "assignment_failed";
                if self.attempt_failed(&job_id, index, assignment.id, reason, &detail) {
                    self.spawn_assignment(job_id, index);
                }
            }
        }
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
            let verdict = table.accept_result(worker_id, index, assignment_id, result);
            // Before the origin can collect the result and end the job.
            if let Verdict::Accepted {
                assignment,
                overtaken,
            } = &verdict
            {
                let report = attempt_report(index, assignment, "completed", Some(measured.0));
                table.log_attempt(&job_id, report);
                if let Some(overtaken) = overtaken {
                    let report = attempt_report(index, overtaken, "overtaken", None);
                    table.log_attempt(&job_id, report);
                }
            }
            (index, verdict)
        };

        let (label, outcome) = match verdict {
            Verdict::Accepted {
                assignment,
                overtaken,
            } => {
                self.slot_freed.notify_waiters();
                self.learn_from_result(&assignment, measured.0);
                if let Some(overtaken) = overtaken {
                    let backup_won = assignment.is_backup;
                    self.metrics.record_backup(if backup_won {
                        "backup_won"
                    } else {
                        "original_won"
                    });
                    if backup_won {
                        self.learn_from_overdue(&overtaken);
                    }
                    let detail = format!("overtaken: {worker_id} delivered first");
                    self.record_execution(*overtaken, None, detail);
                }
                println!(
                    "[SUBTASK] {subtask_id} completed by {worker_id} in {:.1} ms",
                    measured.0
                );
                self.record_execution(*assignment, Some(measured), message);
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

    pub fn ended_attempts(&self, job_id: &str) -> Vec<AttemptReport> {
        self.table().ended_attempts(job_id)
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
                (TIMED_OUT, "no result before the deadline")
            } else {
                continue;
            };
            if self.attempt_failed(&job_id, index, assignment.id, reason, detail) {
                self.spawn_assignment(job_id, index);
            }
        }

        if self.adaptive.config.enabled {
            let policy = self.adaptive.config.straggler;
            let stragglers = self.table().stragglers(&policy, now);
            for straggler in stragglers {
                tokio::spawn(Arc::clone(self).back_up(straggler));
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

/// Describe an attempt that has just ended. `execution_ms` is what the worker
/// measured.
fn attempt_report(
    index: u32,
    assignment: &Assignment,
    outcome: &str,
    execution_ms: Option<f64>,
) -> AttemptReport {
    let ms = |duration: Duration| duration.as_secs_f64() * 1000.0;
    let assigned_at = assignment.assigned_at;
    AttemptReport {
        index,
        worker_id: assignment.worker.worker_id.clone(),
        records: assignment.workload.input_size_bytes / RECORD_BYTES,
        is_backup: assignment.is_backup,
        outcome: outcome.into(),
        expected_ms: assignment.expectation.expected_ms,
        execution_ms,
        input_delivery_ms: assignment
            .confirmed_at
            .map(|at| ms(at.saturating_duration_since(assigned_at))),
        turnaround_ms: ms(assigned_at.elapsed()),
    }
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
