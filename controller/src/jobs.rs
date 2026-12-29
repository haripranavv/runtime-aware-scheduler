//! Lifecycle of offloaded jobs and their subtasks, as the master tracks them.
//!
//! The origin worker owns a job: it created it, holds the original input and
//! builds the final result. What is kept here is bookkeeping, plus the subtask
//! inputs and results in transit. This module performs no I/O and knows no
//! clock, so every transition can be tested directly.
//!
//! Three rules prevent a false completion or a result being counted twice:
//!
//! 1. Every attempt has its own assignment id, and only the result of the
//!    *current* assignment, or of the one backup a straggler may have, from the
//!    worker holding it, can complete a subtask.
//! 2. A subtask completes at most once; later deliveries change nothing.
//! 3. A job completes only when its origin says so *and* every subtask is
//!    accounted for.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use scheduler_core::adaptive::StragglerPolicy;
use scheduler_core::offload::{Link, RECORD_BYTES, payload_sha256, subtask_id};
use scheduler_core::scheduler::PredictionSource;
use scheduler_core::{NodeProfile, Workload};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::adaptive::AdaptiveScheduler;
use crate::worker::{
    AttemptReport, JobKind, JobPlan, JobState, ResultDisposition, SubtaskOutcome, SubtaskResult,
    SubtaskState,
};

/// Finished jobs kept, without payloads, to answer repeated calls.
const FINISHED_JOBS_KEPT: usize = 256;
/// Bound on the payload memory that unfinished jobs can occupy.
pub const MAX_ACTIVE_JOBS: usize = 32;
/// Shortest time between two searches for a worker to back up one straggler.
const BACKUP_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Why a call about a job was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobError {
    /// Not known here, which is also the state after a master restart.
    Unknown,
    /// The caller is registered but does not own the job.
    NotOwner,
    Invalid(String),
    /// Valid, but not in the current state.
    Conflict(String),
    Overloaded,
}

/// One attempt at running a subtask on a remote worker.
#[derive(Debug, Clone)]
pub struct Assignment {
    /// Doubles as the id of the persisted scheduling decision.
    pub id: Uuid,
    pub worker: NodeProfile,
    /// Session the worker held when the subtask was assigned to it.
    pub worker_session: Uuid,
    pub workload: Workload,
    pub submitted_at: DateTime<Utc>,
    pub deadline: Instant,
    pub expectation: Expectation,
    pub assigned_at: Instant,
    /// The job's own learner, see [`PlanBasis::learner`].
    pub learner: Option<Arc<AdaptiveScheduler>>,
    /// When the worker confirmed that it is executing the assignment.
    pub confirmed_at: Option<Instant>,
    /// Whether it was started alongside a straggler.
    pub is_backup: bool,
}

/// What an attempt was expected to take, to compare with what it takes.
#[derive(Debug, Clone, Copy, Default)]
pub struct Expectation {
    /// Proportional to the amount of work, the same for every worker.
    pub nominal_ms: f64,
    /// Expected computing time on the assigned worker; 0 if unknown.
    pub expected_ms: f64,
    /// CPU utilization the worker reported when it was chosen.
    pub cpu_utilization: f64,
}

/// The assumptions behind a plan, needed to tell later whether they still hold.
#[derive(Debug, Clone, Default)]
pub struct PlanBasis {
    /// Turns the predictor's estimates into those of the plan.
    pub scale: f64,
    /// `None` if the plan rests on no estimates.
    pub source: Option<PredictionSource>,
    pub origin_link: Option<Link>,
    /// Expected duration of each remote part, with its transfers.
    pub part_ms: Vec<f64>,
    /// What adapts this job instead of the master's shared state, so that jobs of
    /// a benchmark do not influence each other through it.
    pub learner: Option<Arc<AdaptiveScheduler>>,
}

/// An attempt that takes conspicuously long.
#[derive(Debug, Clone, PartialEq)]
pub struct Straggler {
    pub job_id: String,
    pub index: u32,
    pub assignment_id: Uuid,
    pub worker_id: String,
    pub elapsed: Duration,
    /// Whether it is reported for the first time.
    pub is_new: bool,
}

#[derive(Debug)]
struct Subtask {
    id: String,
    records: u64,
    /// The worker this part was sized for.
    planned_worker: String,
    state: SubtaskState,
    input: Arc<Vec<u8>>,
    input_sha256: Vec<u8>,
    submitted_at: Option<DateTime<Utc>>,
    attempts: u32,
    /// Workers that already failed this subtask.
    tried: Vec<String>,
    /// The attempt in progress or, once completed, the one that succeeded.
    current: Option<Assignment>,
    /// A second attempt running alongside a straggling `current` one. Whichever
    /// delivers a valid result first completes the subtask.
    backup: Option<Assignment>,
    /// When a backup was last sought for the assignment with this id.
    straggling: Option<(Uuid, Instant)>,
    /// Ids of replaced attempts and the workers they belonged to.
    superseded: Vec<(Uuid, String)>,
    outcome: Option<SubtaskOutcome>,
    /// The outcome was returned to the origin at least once.
    delivered: bool,
    acknowledged: bool,
}

impl Subtask {
    fn has_ended(&self) -> bool {
        matches!(
            self.state,
            SubtaskState::Completed | SubtaskState::Failed | SubtaskState::RecoveredByOrigin
        )
    }

    fn is_in_flight(&self) -> bool {
        matches!(self.state, SubtaskState::Assigned | SubtaskState::Running)
    }

    /// The attempts in progress.
    fn attempts_in_flight(&self) -> impl Iterator<Item = &Assignment> {
        let current = self.current.as_ref().filter(|_| self.is_in_flight());
        current.into_iter().chain(&self.backup)
    }

    fn supersede(&mut self, assignment: &Assignment) {
        self.superseded
            .push((assignment.id, assignment.worker.worker_id.clone()));
    }

    fn end(&mut self, state: SubtaskState, outcome: SubtaskOutcome) {
        self.state = state;
        self.outcome = Some(outcome);
        self.input = Arc::default();
    }
}

struct Job {
    origin_id: String,
    kind: JobKind,
    rounds: u32,
    state: JobState,
    plan: JobPlan,
    basis: PlanBasis,
    subtasks: Vec<Subtask>,
    /// Attempts that have ended.
    attempts: Vec<AttemptReport>,
    last_contact: Instant,
    idle_limit: Duration,
    /// Signalled when the origin may have something to collect.
    changed: Arc<Notify>,
}

impl Job {
    fn is_finished(&self) -> bool {
        matches!(self.state, JobState::Completed | JobState::Failed)
    }

    fn refresh_state(&mut self) {
        if !matches!(self.state, JobState::AwaitingSubtasks | JobState::Running) {
            return;
        }
        if self.subtasks.iter().all(Subtask::has_ended) {
            self.state = JobState::Aggregating;
        } else if self
            .subtasks
            .iter()
            .all(|s| s.state != SubtaskState::Planned)
        {
            self.state = JobState::Running;
        }
    }
}

/// A job as first planned.
pub struct NewJob {
    pub origin_id: String,
    pub kind: JobKind,
    pub rounds: u32,
    pub plan: JobPlan,
    /// The worker each of the plan's remote parts was sized for.
    pub planned_workers: Vec<String>,
    pub basis: PlanBasis,
    pub idle_limit: Duration,
}

/// What the coordinator needs to choose a worker for a pending subtask.
#[derive(Debug, Clone)]
pub struct PendingAttempt {
    pub origin_id: String,
    pub subtask_id: String,
    pub kind: JobKind,
    pub rounds: u32,
    pub records: u64,
    pub input: Arc<Vec<u8>>,
    pub input_sha256: Vec<u8>,
    pub submitted_at: DateTime<Utc>,
    pub tried: Vec<String>,
    pub planned_worker: String,
    /// Every worker that has a part in this job's plan.
    pub participants: HashSet<String>,
    /// Subtasks of this job in flight on each worker.
    pub in_flight: HashMap<String, u32>,
    /// The same for all jobs together: slots known to be taken.
    pub occupied: HashMap<String, u32>,
    pub estimated_offload_ms: f64,
    /// Size of the whole job, which the plan's estimates refer to.
    pub job_records: u64,
    pub scale: f64,
    pub source: Option<PredictionSource>,
    pub origin_link: Option<Link>,
    /// Expected duration of this part according to the plan; 0 if unknown.
    pub planned_ms: f64,
    /// When the origin could have this part done, after its own share and the
    /// parts already returned to it.
    pub origin_ms: f64,
    pub learner: Option<Arc<AdaptiveScheduler>>,
}

/// What follows from an attempt that did not produce a result.
#[derive(Debug)]
pub enum AfterFailure {
    /// The subtask is pending again.
    Retry(Assignment),
    /// Another attempt at the subtask is still running.
    Covered(Assignment),
    /// No attempt is left; the origin has to compute this part.
    Exhausted(Assignment),
    /// The attempt was no longer the current one.
    NotCurrent,
}

/// The master's judgement of a delivered result.
#[derive(Debug)]
pub enum Verdict {
    Accepted {
        assignment: Box<Assignment>,
        /// The other attempt, if two were running. Its result is discarded.
        overtaken: Option<Box<Assignment>>,
    },
    /// The worker reported failure, or its payload did not verify.
    AttemptFailed {
        disposition: ResultDisposition,
        reason: String,
    },
    Duplicate,
    Stale,
    /// The assignment belongs to a different worker.
    NotAssignee,
}

pub struct JobTable {
    jobs: HashMap<String, Job>,
    finished: VecDeque<String>,
    max_attempts: u32,
}

impl JobTable {
    pub fn new(max_attempts: u32) -> Self {
        Self {
            jobs: HashMap::new(),
            finished: VecDeque::new(),
            max_attempts: max_attempts.max(1),
        }
    }

    pub fn active(&self) -> usize {
        self.jobs.len() - self.finished.len()
    }

    fn owned(&mut self, job_id: &str, origin_id: &str, now: Instant) -> Result<&mut Job, JobError> {
        let job = self.jobs.get_mut(job_id).ok_or(JobError::Unknown)?;
        if job.origin_id != origin_id {
            return Err(JobError::NotOwner);
        }
        job.last_contact = now;
        Ok(job)
    }

    /// Record that a job ended. Its payloads are released at once.
    fn finish(&mut self, job_id: &str, state: JobState) {
        let Some(job) = self.jobs.get_mut(job_id).filter(|job| !job.is_finished()) else {
            return;
        };
        job.state = state;
        for subtask in &mut job.subtasks {
            subtask.input = Arc::default();
            if let Some(backup) = subtask.backup.take() {
                subtask.supersede(&backup);
            }
            if let Some(outcome) = &mut subtask.outcome {
                outcome.output = Vec::new();
            }
        }
        job.changed.notify_one();

        self.finished.push_back(job_id.to_string());
        if self.finished.len() > FINISHED_JOBS_KEPT
            && let Some(oldest) = self.finished.pop_front()
        {
            self.jobs.remove(&oldest);
        }
    }

    /// The plan issued earlier for `job_id`, if this is a repeated submission.
    pub fn existing_plan(
        &mut self,
        job_id: &str,
        origin_id: &str,
        now: Instant,
    ) -> Result<Option<JobPlan>, JobError> {
        let overloaded = self.active() >= MAX_ACTIVE_JOBS;
        match self.owned(job_id, origin_id, now) {
            Ok(job) => Ok(Some(job.plan.clone())),
            Err(JobError::Unknown) if overloaded => Err(JobError::Overloaded),
            Err(JobError::Unknown) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Track a planned job. Returns the plan that is in force, which is an
    /// earlier one if the same submission was planned twice concurrently.
    pub fn insert(&mut self, new: NewJob, now: Instant) -> Result<JobPlan, JobError> {
        let job_id = new.plan.job_id.clone();
        if let Some(plan) = self.existing_plan(&job_id, &new.origin_id, now)? {
            return Ok(plan);
        }

        debug_assert_eq!(new.plan.remote_records.len(), new.planned_workers.len());
        let subtasks = (0_u32..)
            .zip(&new.plan.remote_records)
            .zip(new.planned_workers)
            .map(|((index, records), planned_worker)| Subtask {
                id: subtask_id(&job_id, index),
                records: *records,
                planned_worker,
                state: SubtaskState::Planned,
                input: Arc::default(),
                input_sha256: Vec::new(),
                submitted_at: None,
                attempts: 0,
                tried: Vec::new(),
                current: None,
                backup: None,
                straggling: None,
                superseded: Vec::new(),
                outcome: None,
                delivered: false,
                acknowledged: false,
            })
            .collect();

        let plan = new.plan.clone();
        self.jobs.insert(
            job_id,
            Job {
                origin_id: new.origin_id,
                kind: new.kind,
                rounds: new.rounds,
                state: new.plan.state(),
                plan: new.plan,
                basis: new.basis,
                subtasks,
                attempts: Vec::new(),
                last_contact: now,
                idle_limit: new.idle_limit,
                changed: Arc::new(Notify::new()),
            },
        );
        Ok(plan)
    }

    /// Accept the input of a planned subtask from the job's origin. Returns
    /// whether it was new, and therefore needs to be assigned.
    #[allow(clippy::too_many_arguments)]
    pub fn accept_input(
        &mut self,
        job_id: &str,
        origin_id: &str,
        index: u32,
        id: &str,
        input: Vec<u8>,
        input_sha256: Vec<u8>,
        submitted_at: DateTime<Utc>,
        now: Instant,
    ) -> Result<(SubtaskState, bool), JobError> {
        let job = self.owned(job_id, origin_id, now)?;
        if job.is_finished() {
            return Err(JobError::Conflict("the job has already ended".into()));
        }
        let subtask = job
            .subtasks
            .get_mut(index as usize)
            .ok_or_else(|| JobError::Invalid(format!("the plan has no subtask {index}")))?;

        if subtask.id != id {
            return Err(JobError::Invalid(format!(
                "subtask {index} of this job is {}, not {id}",
                subtask.id
            )));
        }
        if input.len() as u64 != subtask.records * RECORD_BYTES {
            return Err(JobError::Invalid(format!(
                "{id} was planned with {} records but {} bytes arrived",
                subtask.records,
                input.len()
            )));
        }
        if payload_sha256(&input) != input_sha256 {
            return Err(JobError::Invalid(format!(
                "{id}: input checksum does not match"
            )));
        }

        if subtask.state != SubtaskState::Planned {
            return if subtask.input_sha256 == input_sha256 {
                Ok((subtask.state, false))
            } else {
                Err(JobError::Conflict(format!(
                    "{id} was already submitted with different input"
                )))
            };
        }

        subtask.state = SubtaskState::Pending;
        subtask.input = Arc::new(input);
        subtask.input_sha256 = input_sha256;
        subtask.submitted_at = Some(submitted_at);
        job.refresh_state();
        Ok((SubtaskState::Pending, true))
    }

    /// Describe a subtask that is waiting for a worker, or `None` if it is not.
    pub fn pending_attempt(&self, job_id: &str, index: u32) -> Option<PendingAttempt> {
        self.describe(job_id, index, |s| s.state == SubtaskState::Pending)
    }

    /// Describe a subtask that may be given a backup for its straggling attempt.
    /// The straggler counts as tried, so the backup goes elsewhere.
    pub fn backup_attempt(
        &self,
        job_id: &str,
        index: u32,
        straggler: Uuid,
    ) -> Option<PendingAttempt> {
        let mut attempt = self.describe(job_id, index, |s| self.may_be_backed_up(s, straggler))?;
        let subtask = &self.jobs[job_id].subtasks[index as usize];
        let worker = &subtask.current.as_ref()?.worker.worker_id;
        attempt.tried.push(worker.clone());
        Some(attempt)
    }

    fn may_be_backed_up(&self, subtask: &Subtask, straggler: Uuid) -> bool {
        subtask.is_in_flight()
            && subtask.backup.is_none()
            && subtask.attempts < self.max_attempts
            && subtask.current.as_ref().is_some_and(|a| a.id == straggler)
    }

    fn describe(
        &self,
        job_id: &str,
        index: u32,
        is_eligible: impl Fn(&Subtask) -> bool,
    ) -> Option<PendingAttempt> {
        let job = self.jobs.get(job_id).filter(|job| !job.is_finished())?;
        let subtask = job
            .subtasks
            .get(index as usize)
            .filter(|s| is_eligible(s))?;

        let mut in_flight = HashMap::new();
        let mut occupied = HashMap::new();
        for (other_job, _, assignment) in self.in_flight() {
            let worker_id = assignment.worker.worker_id;
            if other_job == job_id {
                *in_flight.entry(worker_id.clone()).or_default() += 1;
            }
            *occupied.entry(worker_id).or_default() += 1;
        }
        let job_records =
            job.plan.local_records + job.subtasks.iter().map(|s| s.records).sum::<u64>();
        let returned = job.subtasks.iter().filter(|s| {
            matches!(
                s.state,
                SubtaskState::Failed | SubtaskState::RecoveredByOrigin
            )
        });
        let for_origin = subtask.records + returned.map(|s| s.records).sum::<u64>();

        Some(PendingAttempt {
            origin_id: job.origin_id.clone(),
            subtask_id: subtask.id.clone(),
            kind: job.kind,
            rounds: job.rounds,
            records: subtask.records,
            input: Arc::clone(&subtask.input),
            input_sha256: subtask.input_sha256.clone(),
            submitted_at: subtask.submitted_at?,
            tried: subtask.tried.clone(),
            planned_worker: subtask.planned_worker.clone(),
            participants: job
                .subtasks
                .iter()
                .map(|s| s.planned_worker.clone())
                .collect(),
            in_flight,
            occupied,
            estimated_offload_ms: job.plan.estimated_offload_ms,
            job_records,
            scale: job.basis.scale,
            source: job.basis.source,
            origin_link: job.basis.origin_link,
            planned_ms: job
                .basis
                .part_ms
                .get(index as usize)
                .copied()
                .unwrap_or(0.0),
            origin_ms: job.plan.estimated_offload_ms
                + job.plan.estimated_local_ms * for_origin as f64 / job_records.max(1) as f64,
            learner: job.basis.learner.clone(),
        })
    }

    /// Bind a pending subtask to a worker. Returns false if it is not pending.
    pub fn begin_assignment(&mut self, job_id: &str, index: u32, assignment: Assignment) -> bool {
        let Some(subtask) = self.subtask_mut(job_id, index) else {
            return false;
        };
        if subtask.state != SubtaskState::Pending {
            return false;
        }
        subtask.state = SubtaskState::Assigned;
        subtask.attempts += 1;
        subtask.current = Some(assignment);
        true
    }

    /// Start a second attempt alongside the straggling one. Returns false if
    /// that is not running any more or was given a backup already.
    pub fn begin_backup(
        &mut self,
        job_id: &str,
        index: u32,
        straggler: Uuid,
        backup: Assignment,
    ) -> bool {
        if self.backup_attempt(job_id, index, straggler).is_none() {
            return false;
        }
        let Some(subtask) = self.subtask_mut(job_id, index) else {
            return false;
        };
        subtask.attempts += 1;
        subtask.backup = Some(backup);
        true
    }

    /// The worker confirmed that it is executing the assignment.
    pub fn confirm_assignment(
        &mut self,
        job_id: &str,
        index: u32,
        assignment_id: Uuid,
        now: Instant,
    ) {
        // A quick worker may have delivered its result before its confirmation
        // was processed; the subtask has then moved on already.
        let Some(subtask) = self.subtask_mut(job_id, index).filter(|s| s.is_in_flight()) else {
            return;
        };
        if let Some(current) = subtask.current.as_mut().filter(|a| a.id == assignment_id) {
            current.confirmed_at = Some(now);
            subtask.state = SubtaskState::Running;
        } else if let Some(backup) = subtask.backup.as_mut().filter(|a| a.id == assignment_id) {
            backup.confirmed_at = Some(now);
        }
    }

    /// Attempts that take conspicuously long and may be given a backup. Each is
    /// returned again after a while, in case no worker was free for it.
    pub fn stragglers(&mut self, policy: &StragglerPolicy, now: Instant) -> Vec<Straggler> {
        let max_attempts = self.max_attempts;
        let mut found = Vec::new();
        for (job_id, job) in self.jobs.iter_mut().filter(|(_, job)| !job.is_finished()) {
            let learner = job.basis.learner.as_ref();
            if learner.is_some_and(|learner| !learner.config.enabled) {
                continue;
            }
            // How long finished parts took, relative to their size.
            let mut paces: Vec<f64> = job
                .subtasks
                .iter()
                .filter(|s| s.state == SubtaskState::Completed)
                .filter_map(|s| {
                    let nominal_ms = s.current.as_ref()?.expectation.nominal_ms;
                    let pace = s.outcome.as_ref()?.execution_time_ms / nominal_ms;
                    pace.is_finite().then_some(pace)
                })
                .collect();
            paces.sort_by(f64::total_cmp);
            let typical_pace = paces.get(paces.len() / 2).copied();

            for (index, subtask) in (0_u32..).zip(&mut job.subtasks) {
                if !subtask.is_in_flight()
                    || subtask.backup.is_some()
                    || subtask.attempts >= max_attempts
                {
                    continue;
                }
                let Some((attempt, confirmed_at)) = subtask
                    .current
                    .as_ref()
                    .and_then(|a| Some((a, a.confirmed_at?)))
                else {
                    continue;
                };
                let elapsed = now.saturating_duration_since(confirmed_at);
                let sibling_ms = typical_pace.map(|pace| pace * attempt.expectation.nominal_ms);
                if !policy.is_straggler(elapsed, attempt.expectation.expected_ms, sibling_ms) {
                    continue;
                }
                let known = subtask.straggling.filter(|(id, _)| *id == attempt.id);
                if known.is_some_and(|(_, at)| {
                    now.saturating_duration_since(at) < BACKUP_RETRY_INTERVAL
                }) {
                    continue;
                }
                subtask.straggling = Some((attempt.id, now));
                found.push(Straggler {
                    job_id: job_id.clone(),
                    index,
                    assignment_id: attempt.id,
                    worker_id: attempt.worker.worker_id.clone(),
                    elapsed,
                    is_new: known.is_none(),
                });
            }
        }
        found
    }

    fn subtask_mut(&mut self, job_id: &str, index: u32) -> Option<&mut Subtask> {
        self.jobs
            .get_mut(job_id)
            .filter(|job| !job.is_finished())?
            .subtasks
            .get_mut(index as usize)
    }

    /// End the current attempt without a result. `assignment_id` guards against
    /// failing a newer attempt than the one the caller observed.
    pub fn fail_attempt(
        &mut self,
        job_id: &str,
        index: u32,
        assignment_id: Uuid,
        reason: &str,
    ) -> AfterFailure {
        let max_attempts = self.max_attempts;
        let Some((subtask, assignment)) = self.withdraw(job_id, index, assignment_id) else {
            return AfterFailure::NotCurrent;
        };
        subtask.tried.push(assignment.worker.worker_id.clone());
        if subtask.is_in_flight() {
            return AfterFailure::Covered(assignment);
        }

        if subtask.attempts < max_attempts {
            return AfterFailure::Retry(assignment);
        }
        self.give_up(job_id, index, reason);
        AfterFailure::Exhausted(assignment)
    }

    /// Take back an assignment that its worker had no free core for. This is not
    /// a failure: no attempt is used up and the worker may be asked again.
    /// Returns `None` if the assignment had ended already, and otherwise also
    /// whether the subtask is pending now, having no other attempt.
    pub fn release_assignment(
        &mut self,
        job_id: &str,
        index: u32,
        assignment_id: Uuid,
    ) -> Option<(Assignment, bool)> {
        let (subtask, assignment) = self.withdraw(job_id, index, assignment_id)?;
        subtask.attempts -= 1;
        Some((assignment, subtask.state == SubtaskState::Pending))
    }

    /// End the attempt `assignment_id`. If the subtask has another one, that is
    /// its current attempt from now on; otherwise the subtask is pending again.
    fn withdraw(
        &mut self,
        job_id: &str,
        index: u32,
        assignment_id: Uuid,
    ) -> Option<(&mut Subtask, Assignment)> {
        let subtask = self
            .subtask_mut(job_id, index)
            .filter(|s| s.is_in_flight())?;
        let assignment = match subtask.current.take_if(|a| a.id == assignment_id) {
            Some(assignment) => {
                subtask.current = subtask.backup.take();
                if subtask.current.is_none() {
                    subtask.state = SubtaskState::Pending;
                }
                assignment
            }
            None => subtask.backup.take_if(|a| a.id == assignment_id)?,
        };
        subtask.supersede(&assignment);
        Some((subtask, assignment))
    }

    /// Stop looking for a worker for a pending subtask and hand it back.
    pub fn give_up(&mut self, job_id: &str, index: u32, reason: &str) {
        let Some(job) = self.jobs.get_mut(job_id).filter(|job| !job.is_finished()) else {
            return;
        };
        let Some(subtask) = job
            .subtasks
            .get_mut(index as usize)
            .filter(|s| s.state == SubtaskState::Pending)
        else {
            return;
        };
        let outcome = SubtaskOutcome {
            subtask_id: subtask.id.clone(),
            index,
            state: SubtaskState::Failed as i32,
            attempts: subtask.attempts,
            message: reason.to_string(),
            ..SubtaskOutcome::default()
        };
        subtask.end(SubtaskState::Failed, outcome);
        job.refresh_state();
        job.changed.notify_one();
    }

    /// Locate a subtask from the ids in a delivered result.
    pub fn locate(&self, job_id: &str, id: &str) -> Option<u32> {
        let position = self
            .jobs
            .get(job_id)?
            .subtasks
            .iter()
            .position(|s| s.id == id)?;
        u32::try_from(position).ok()
    }

    /// Judge a result delivered by the authenticated worker `worker_id`.
    ///
    /// On `AttemptFailed` the caller must follow up with [`Self::fail_attempt`].
    pub fn accept_result(
        &mut self,
        worker_id: &str,
        index: u32,
        assignment_id: Uuid,
        result: SubtaskResult,
    ) -> Verdict {
        let Some(job) = self.jobs.get_mut(&result.job_id) else {
            return Verdict::Stale;
        };
        let job_finished = job.is_finished();
        let Some(subtask) = job.subtasks.get_mut(index as usize) else {
            return Verdict::Stale;
        };

        let superseded = subtask
            .superseded
            .iter()
            .find(|(id, _)| *id == assignment_id);
        if let Some((_, assignee)) = superseded {
            return if assignee == worker_id {
                Verdict::Stale
            } else {
                Verdict::NotAssignee
            };
        }
        let held = subtask.current.iter().chain(&subtask.backup);
        let Some(assignment) = held.clone().find(|a| a.id == assignment_id).cloned() else {
            return Verdict::NotAssignee;
        };
        if assignment.worker.worker_id != worker_id {
            return Verdict::NotAssignee;
        }
        if subtask.state == SubtaskState::Completed {
            return Verdict::Duplicate;
        }
        if job_finished || !subtask.is_in_flight() {
            return Verdict::Stale;
        }

        if !result.success {
            return Verdict::AttemptFailed {
                disposition: ResultDisposition::Accepted,
                reason: format!("worker reported failure: {}", result.message),
            };
        }
        let valid_number = |v: f64| v.is_finite() && v >= 0.0;
        let defect = if result.output.len() as u64 != subtask.records * RECORD_BYTES {
            Some("result has the wrong size")
        } else if payload_sha256(&result.output) != result.output_sha256 {
            Some("result checksum does not match")
        } else if !valid_number(result.execution_time_ms)
            || !valid_number(result.estimated_energy_joules)
        {
            Some("result metadata is invalid")
        } else {
            None
        };
        if let Some(defect) = defect {
            return Verdict::AttemptFailed {
                disposition: ResultDisposition::Invalid,
                reason: defect.into(),
            };
        }

        let outcome = SubtaskOutcome {
            subtask_id: subtask.id.clone(),
            index,
            state: SubtaskState::Completed as i32,
            executed_by: worker_id.to_string(),
            attempts: subtask.attempts,
            output: result.output,
            output_sha256: result.output_sha256,
            execution_time_ms: result.execution_time_ms,
            estimated_energy_joules: result.estimated_energy_joules,
            message: result.message,
        };
        let attempts = [subtask.current.take(), subtask.backup.take()];
        let overtaken = attempts
            .into_iter()
            .flatten()
            .find(|a| a.id != assignment_id);
        if let Some(overtaken) = &overtaken {
            subtask.supersede(overtaken);
        }
        subtask.current = Some(assignment.clone());
        subtask.end(SubtaskState::Completed, outcome);
        job.refresh_state();
        job.changed.notify_one();
        Verdict::Accepted {
            assignment: Box::new(assignment),
            overtaken: overtaken.map(Box::new),
        }
    }

    /// Remember how an attempt ended.
    pub fn log_attempt(&mut self, job_id: &str, attempt: AttemptReport) {
        if let Some(job) = self.jobs.get_mut(job_id) {
            job.attempts.push(attempt);
        }
    }

    /// The attempts of a job that have ended, in that order.
    pub fn ended_attempts(&self, job_id: &str) -> Vec<AttemptReport> {
        self.jobs
            .get(job_id)
            .map_or_else(Vec::new, |job| job.attempts.clone())
    }

    /// Attempts in flight, for the timeout and liveness checks.
    pub fn in_flight(&self) -> Vec<(String, u32, Assignment)> {
        let mut found = Vec::new();
        for (job_id, job) in self.jobs.iter().filter(|(_, job)| !job.is_finished()) {
            for (index, subtask) in (0_u32..).zip(&job.subtasks) {
                for assignment in subtask.attempts_in_flight() {
                    found.push((job_id.clone(), index, assignment.clone()));
                }
            }
        }
        found
    }

    /// Record which outcomes the origin has processed and return the next one,
    /// the number still outstanding, and the signal to wait on.
    pub fn collect(
        &mut self,
        job_id: &str,
        origin_id: &str,
        acknowledged: &[String],
        now: Instant,
    ) -> Result<(JobState, Option<SubtaskOutcome>, u32, Arc<Notify>), JobError> {
        let job = self.owned(job_id, origin_id, now)?;

        for subtask in &mut job.subtasks {
            if subtask.delivered && !subtask.acknowledged && acknowledged.contains(&subtask.id) {
                subtask.acknowledged = true;
                if let Some(outcome) = &mut subtask.outcome {
                    outcome.output = Vec::new();
                }
            }
        }

        let outstanding = job.subtasks.iter().filter(|s| !s.acknowledged).count() as u32;
        let next = if job.is_finished() {
            None
        } else {
            job.subtasks
                .iter_mut()
                .find(|s| !s.acknowledged && s.outcome.is_some())
        };
        let outcome = next.and_then(|subtask| {
            subtask.delivered = true;
            subtask.outcome.clone()
        });
        Ok((job.state, outcome, outstanding, Arc::clone(&job.changed)))
    }

    /// Apply the origin's final report.
    ///
    /// Success is refused, leaving the job as it was, unless every subtask was
    /// either completed remotely and handed to the origin or is named in
    /// `recovered`. Repeating a report is accepted; the second value tells
    /// whether this call was the one that ended the job.
    pub fn report(
        &mut self,
        job_id: &str,
        origin_id: &str,
        success: bool,
        recovered: &[String],
        now: Instant,
    ) -> Result<(JobState, bool), JobError> {
        let job = self.owned(job_id, origin_id, now)?;
        let reported = if success {
            JobState::Completed
        } else {
            JobState::Failed
        };

        if job.is_finished() {
            return if job.state == reported {
                Ok((reported, false))
            } else {
                Err(JobError::Conflict(format!(
                    "the job already ended as {}",
                    job.state.as_str_name()
                )))
            };
        }

        if let Some(unknown) = recovered
            .iter()
            .find(|id| !job.subtasks.iter().any(|s| s.id == **id))
        {
            return Err(JobError::Invalid(format!(
                "{unknown} is not a subtask of this job"
            )));
        }

        if success {
            let unaccounted = job.subtasks.iter().find(|s| {
                !recovered.contains(&s.id) && !(s.state == SubtaskState::Completed && s.delivered)
            });
            if let Some(subtask) = unaccounted {
                return Err(JobError::Conflict(format!(
                    "{} is {} and was not recovered by the origin",
                    subtask.id,
                    subtask.state.as_str_name()
                )));
            }
        }

        for subtask in &mut job.subtasks {
            if recovered.contains(&subtask.id) {
                subtask.state = SubtaskState::RecoveredByOrigin;
            }
        }
        self.finish(job_id, reported);
        Ok((reported, true))
    }

    /// Fail unfinished jobs whose origin is gone or has gone silent. Returns the
    /// job ids with the reason.
    pub fn expire(
        &mut self,
        now: Instant,
        origin_lost: impl Fn(&str) -> bool,
    ) -> Vec<(String, &'static str)> {
        let expired: Vec<_> = self
            .jobs
            .iter()
            .filter(|(_, job)| !job.is_finished())
            .filter_map(|(id, job)| {
                if origin_lost(&job.origin_id) {
                    Some((id.clone(), "origin_lost"))
                } else if now.saturating_duration_since(job.last_contact) > job.idle_limit {
                    Some((id.clone(), "origin_silent"))
                } else {
                    None
                }
            })
            .collect();
        for (job_id, _) in &expired {
            self.finish(job_id, JobState::Failed);
        }
        expired
    }

    #[cfg(test)]
    pub fn states(&self, job_id: &str) -> Option<(JobState, Vec<SubtaskState>)> {
        let job = self.jobs.get(job_id)?;
        Some((job.state, job.subtasks.iter().map(|s| s.state).collect()))
    }

    /// Worker and size of every planned remote part.
    #[cfg(test)]
    pub fn allocation(&self, job_id: &str) -> Vec<(String, u64)> {
        let subtasks = &self.jobs[job_id].subtasks;
        subtasks
            .iter()
            .map(|s| (s.planned_worker.clone(), s.records))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scheduler_core::{TaskKind, WorkerKind};

    const JOB: &str = "job-1";
    const ORIGIN: &str = "origin";

    fn profile(id: &str) -> NodeProfile {
        NodeProfile {
            worker_id: id.into(),
            worker_kind: WorkerKind::Real,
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

    fn new_job(state: JobState, remote_records: Vec<u64>) -> NewJob {
        let planned_workers = vec!["w1".to_string(); remote_records.len()];
        NewJob {
            origin_id: ORIGIN.into(),
            kind: JobKind::IteratedHash,
            rounds: 10,
            plan: JobPlan {
                job_id: JOB.into(),
                state: state as i32,
                local_records: 4,
                remote_records,
                ..JobPlan::default()
            },
            planned_workers,
            basis: PlanBasis::default(),
            idle_limit: Duration::from_secs(60),
        }
    }

    /// A table with one offloaded job whose inputs have all been received.
    fn running(parts: usize) -> JobTable {
        let mut table = JobTable::new(2);
        table
            .insert(
                new_job(JobState::AwaitingSubtasks, vec![2; parts]),
                Instant::now(),
            )
            .unwrap();
        for index in 0..parts as u32 {
            assert_eq!(submit(&mut table, index), Ok((SubtaskState::Pending, true)));
        }
        table
    }

    fn submit(table: &mut JobTable, index: u32) -> Result<(SubtaskState, bool), JobError> {
        let input = vec![index as u8; 16];
        let sum = payload_sha256(&input);
        table.accept_input(
            JOB,
            ORIGIN,
            index,
            &subtask_id(JOB, index),
            input,
            sum,
            Utc::now(),
            Instant::now(),
        )
    }

    /// An assignment that is expected to take 1,000 ms.
    fn assignment(index: u32, worker: &str) -> Assignment {
        Assignment {
            id: Uuid::new_v4(),
            worker: profile(worker),
            worker_session: Uuid::new_v4(),
            workload: Workload {
                task_id: subtask_id(JOB, index),
                task_kind: TaskKind::CpuBound,
                workload_size: 1,
                memory_required_mb: 1,
                memory_traffic_bytes: 0,
                input_size_bytes: 16,
                requires_gpu: false,
            },
            submitted_at: Utc::now(),
            deadline: Instant::now(),
            expectation: Expectation {
                nominal_ms: 500.0,
                expected_ms: 1_000.0,
                cpu_utilization: 0.1,
            },
            assigned_at: Instant::now(),
            learner: None,
            confirmed_at: None,
            is_backup: false,
        }
    }

    fn assign(table: &mut JobTable, index: u32, worker: &str) -> Uuid {
        let assignment = assignment(index, worker);
        let id = assignment.id;
        assert!(table.begin_assignment(JOB, index, assignment));
        id
    }

    /// Give `straggler` a backup on `worker`.
    fn back_up(table: &mut JobTable, straggler: Uuid, worker: &str) -> Uuid {
        let backup = assignment(0, worker);
        let id = backup.id;
        assert!(table.begin_backup(JOB, 0, straggler, backup));
        id
    }

    fn result(index: u32) -> SubtaskResult {
        let output = vec![0xAB; 16];
        SubtaskResult {
            job_id: JOB.into(),
            subtask_id: subtask_id(JOB, index),
            success: true,
            output_sha256: payload_sha256(&output),
            output,
            execution_time_ms: 1.0,
            estimated_energy_joules: 0.1,
            ..SubtaskResult::default()
        }
    }

    fn collect(table: &mut JobTable, acknowledged: &[String]) -> (Option<SubtaskOutcome>, u32) {
        let (_, outcome, outstanding, _) = table
            .collect(JOB, ORIGIN, acknowledged, Instant::now())
            .unwrap();
        (outcome, outstanding)
    }

    fn report(
        table: &mut JobTable,
        success: bool,
        recovered: &[&str],
    ) -> Result<JobState, JobError> {
        let recovered: Vec<String> = recovered.iter().map(|s| s.to_string()).collect();
        table
            .report(JOB, ORIGIN, success, &recovered, Instant::now())
            .map(|(state, _)| state)
    }

    #[test]
    fn job_passes_through_every_state_to_completion() {
        let mut table = JobTable::new(2);
        table
            .insert(
                new_job(JobState::AwaitingSubtasks, vec![2, 2]),
                Instant::now(),
            )
            .unwrap();
        submit(&mut table, 0).unwrap();
        assert_eq!(table.states(JOB).unwrap().0, JobState::AwaitingSubtasks);
        submit(&mut table, 1).unwrap();
        assert_eq!(table.states(JOB).unwrap().0, JobState::Running);

        let first = assign(&mut table, 0, "w1");
        assert_eq!(table.states(JOB).unwrap().1[0], SubtaskState::Assigned);
        table.confirm_assignment(JOB, 0, first, Instant::now());
        assert_eq!(table.states(JOB).unwrap().1[0], SubtaskState::Running);
        let second = assign(&mut table, 1, "w2");

        assert!(matches!(
            table.accept_result("w1", 0, first, result(0)),
            Verdict::Accepted { .. }
        ));
        assert_eq!(table.states(JOB).unwrap().0, JobState::Running);
        assert!(matches!(
            table.accept_result("w2", 1, second, result(1)),
            Verdict::Accepted { .. }
        ));
        assert_eq!(
            table.states(JOB).unwrap().0,
            JobState::Aggregating,
            "remote completion alone must not complete the job"
        );

        let (outcome, _) = collect(&mut table, &[]);
        assert_eq!(outcome.unwrap().executed_by, "w1");
        let (outcome, _) = collect(&mut table, &[subtask_id(JOB, 0)]);
        assert_eq!(outcome.unwrap().executed_by, "w2");
        assert_eq!(report(&mut table, true, &[]), Ok(JobState::Completed));
        assert_eq!(table.active(), 0);
    }

    #[test]
    fn a_busy_worker_costs_no_attempt_and_its_old_assignment_is_void() {
        let mut table = running(2);
        for _ in 0..5 {
            let id = assign(&mut table, 0, "w1");
            assert!(table.release_assignment(JOB, 0, id).is_some());
            assert!(table.release_assignment(JOB, 0, id).is_none());
            assert!(matches!(
                table.accept_result("w1", 0, id, result(0)),
                Verdict::Stale
            ));
        }
        let pending = table.pending_attempt(JOB, 0).unwrap();
        assert!(pending.tried.is_empty(), "it may be asked again");
        assert_eq!(pending.planned_worker, "w1");
        assert!(pending.occupied.is_empty());

        // The slots in use elsewhere are known to whoever is placed next.
        let id = assign(&mut table, 0, "w1");
        let other = table.pending_attempt(JOB, 1).unwrap();
        assert_eq!((other.in_flight["w1"], other.occupied["w1"]), (1, 1));
        assert!(matches!(
            table.accept_result("w1", 0, id, result(0)),
            Verdict::Accepted { .. }
        ));
        assert_eq!(collect(&mut table, &[]).0.unwrap().attempts, 1);
    }

    #[test]
    fn success_is_refused_while_a_subtask_is_unaccounted_for() {
        let mut table = running(2);
        let first = assign(&mut table, 0, "w1");
        assign(&mut table, 1, "w2");

        assert!(matches!(
            report(&mut table, true, &[]),
            Err(JobError::Conflict(_))
        ));
        table.accept_result("w1", 0, first, result(0));
        // Completed remotely, but the origin never received it.
        assert!(matches!(
            report(&mut table, true, &["job-1/0001"]),
            Err(JobError::Conflict(_))
        ));
        collect(&mut table, &[]);
        assert!(matches!(
            report(&mut table, true, &["job-1/0007"]),
            Err(JobError::Invalid(_))
        ));
        assert_eq!(table.states(JOB).unwrap().0, JobState::Running);

        assert_eq!(
            report(&mut table, true, &["job-1/0001"]),
            Ok(JobState::Completed)
        );
        assert_eq!(
            table.states(JOB).unwrap().1,
            [SubtaskState::Completed, SubtaskState::RecoveredByOrigin]
        );
        // Repeating the report is harmless; contradicting it is not accepted.
        assert_eq!(
            report(&mut table, true, &["job-1/0001"]),
            Ok(JobState::Completed)
        );
        assert!(matches!(
            report(&mut table, false, &[]),
            Err(JobError::Conflict(_))
        ));
    }

    #[test]
    fn duplicate_result_changes_nothing() {
        let mut table = running(1);
        let id = assign(&mut table, 0, "w1");
        table.accept_result("w1", 0, id, result(0));

        let mut altered = result(0);
        altered.output = vec![0xCD; 16];
        altered.output_sha256 = payload_sha256(&altered.output);
        assert!(matches!(
            table.accept_result("w1", 0, id, altered),
            Verdict::Duplicate
        ));
        assert_eq!(collect(&mut table, &[]).0.unwrap().output, vec![0xAB; 16]);
    }

    #[test]
    fn only_the_current_assignee_can_deliver() {
        let mut table = running(1);
        let first = assign(&mut table, 0, "w1");
        assert!(matches!(
            table.accept_result("intruder", 0, first, result(0)),
            Verdict::NotAssignee
        ));
        assert!(matches!(
            table.accept_result("w1", 0, Uuid::new_v4(), result(0)),
            Verdict::NotAssignee
        ));

        assert!(matches!(
            table.fail_attempt(JOB, 0, first, "timeout"),
            AfterFailure::Retry(_)
        ));
        let second = assign(&mut table, 0, "w2");
        assert!(
            matches!(
                table.accept_result("w1", 0, first, result(0)),
                Verdict::Stale
            ),
            "a late result of a replaced attempt is discarded"
        );
        assert!(matches!(
            table.accept_result("w1", 0, second, result(0)),
            Verdict::NotAssignee
        ));
        assert!(matches!(
            table.accept_result("w2", 0, second, result(0)),
            Verdict::Accepted { .. }
        ));
    }

    #[test]
    fn corrupt_results_are_not_accepted() {
        type Corruption = fn(&mut SubtaskResult);
        let corruptions: [Corruption; 4] = [
            |r| r.output[3] ^= 1,
            |r| r.output_sha256.clear(),
            |r| {
                r.output.truncate(8);
                r.output_sha256 = payload_sha256(&r.output);
            },
            |r| r.execution_time_ms = f64::NAN,
        ];
        for corrupt in corruptions {
            let mut table = running(1);
            let id = assign(&mut table, 0, "w1");
            let mut bad = result(0);
            corrupt(&mut bad);
            assert!(matches!(
                table.accept_result("w1", 0, id, bad),
                Verdict::AttemptFailed {
                    disposition: ResultDisposition::Invalid,
                    ..
                }
            ));
            assert!(collect(&mut table, &[]).0.is_none());
        }
    }

    #[test]
    fn attempts_are_bounded_and_the_origin_learns_of_the_failure() {
        let mut table = running(1);
        let first = assign(&mut table, 0, "w1");
        table.fail_attempt(JOB, 0, first, "timeout");
        assert_eq!(table.pending_attempt(JOB, 0).unwrap().tried, ["w1"]);

        let second = assign(&mut table, 0, "w2");
        assert!(matches!(
            table.fail_attempt(JOB, 0, first, "seen late"),
            AfterFailure::NotCurrent
        ));
        assert!(matches!(
            table.fail_attempt(JOB, 0, second, "worker_lost"),
            AfterFailure::Exhausted(_)
        ));

        let outcome = collect(&mut table, &[]).0.unwrap();
        assert_eq!(outcome.state(), SubtaskState::Failed);
        assert_eq!(outcome.attempts, 2);
        assert_eq!(outcome.message, "worker_lost");
        assert!(matches!(
            report(&mut table, true, &[]),
            Err(JobError::Conflict(_))
        ));
    }

    #[test]
    fn outcomes_are_repeated_until_acknowledged() {
        let mut table = running(1);
        let id = assign(&mut table, 0, "w1");
        // Acknowledging something never delivered has no effect.
        assert_eq!(collect(&mut table, &[subtask_id(JOB, 0)]).1, 1);
        table.accept_result("w1", 0, id, result(0));

        assert!(collect(&mut table, &[]).0.is_some());
        assert!(collect(&mut table, &[]).0.is_some());
        let (outcome, outstanding) = collect(&mut table, &[subtask_id(JOB, 0)]);
        assert!(outcome.is_none());
        assert_eq!(outstanding, 0);
    }

    #[test]
    fn another_worker_cannot_touch_the_job() {
        let mut table = running(1);
        let now = Instant::now();
        assert_eq!(
            table.collect(JOB, "other", &[], now).err(),
            Some(JobError::NotOwner)
        );
        assert_eq!(
            table.report(JOB, "other", true, &[], now),
            Err(JobError::NotOwner)
        );
        assert_eq!(
            table.existing_plan(JOB, "other", now),
            Err(JobError::NotOwner)
        );
        assert_eq!(
            table.report("missing", ORIGIN, true, &[], now),
            Err(JobError::Unknown)
        );
    }

    #[test]
    fn inputs_must_match_the_plan_and_are_accepted_once() {
        let mut table = JobTable::new(2);
        table
            .insert(new_job(JobState::AwaitingSubtasks, vec![2]), Instant::now())
            .unwrap();
        let mut send = |index: u32, id: &str, input: Vec<u8>, sum: Vec<u8>| {
            table.accept_input(
                JOB,
                ORIGIN,
                index,
                id,
                input,
                sum,
                Utc::now(),
                Instant::now(),
            )
        };
        let good = vec![1_u8; 16];
        let sum = payload_sha256(&good);

        for refused in [
            send(1, "job-1/0001", good.clone(), sum.clone()),
            send(0, "job-2/0000", good.clone(), sum.clone()),
            send(0, "job-1/0000", vec![1; 24], sum.clone()),
            send(0, "job-1/0000", good.clone(), vec![0; 32]),
        ] {
            assert!(matches!(refused, Err(JobError::Invalid(_))), "{refused:?}");
        }
        assert_eq!(
            send(0, "job-1/0000", good.clone(), sum.clone()),
            Ok((SubtaskState::Pending, true))
        );
        assert_eq!(
            send(0, "job-1/0000", good, sum),
            Ok((SubtaskState::Pending, false))
        );
        let other = vec![2_u8; 16];
        let other_sum = payload_sha256(&other);
        assert!(matches!(
            send(0, "job-1/0000", other, other_sum),
            Err(JobError::Conflict(_))
        ));
    }

    #[test]
    fn local_only_job_completes_without_subtasks() {
        let mut table = JobTable::new(2);
        table
            .insert(new_job(JobState::LocalOnly, vec![]), Instant::now())
            .unwrap();
        assert_eq!(report(&mut table, true, &[]), Ok(JobState::Completed));
    }

    #[test]
    fn abandoned_jobs_fail_and_late_success_is_refused() {
        let mut table = running(1);
        let id = assign(&mut table, 0, "w1");
        let now = Instant::now();
        assert!(table.expire(now, |_| false).is_empty());
        assert_eq!(
            table.expire(now + Duration::from_secs(61), |_| false),
            [(JOB.to_string(), "origin_silent")]
        );
        assert!(matches!(
            table.accept_result("w1", 0, id, result(0)),
            Verdict::Stale
        ));
        assert!(matches!(
            report(&mut table, true, &["job-1/0000"]),
            Err(JobError::Conflict(_))
        ));

        let mut table = running(1);
        assert_eq!(
            table.expire(now, |origin| origin == ORIGIN),
            [(JOB.to_string(), "origin_lost")]
        );
        assert!(table.pending_attempt(JOB, 0).is_none());
    }

    #[test]
    fn finished_jobs_are_forgotten_eventually_and_active_ones_are_limited() {
        let mut table = JobTable::new(2);
        let job = |n: usize| {
            let mut job = new_job(JobState::LocalOnly, vec![]);
            job.plan.job_id = format!("job-{n}");
            job
        };
        for n in 0..FINISHED_JOBS_KEPT + 5 {
            table.insert(job(n), Instant::now()).unwrap();
            table
                .report(&format!("job-{n}"), ORIGIN, true, &[], Instant::now())
                .unwrap();
        }
        assert_eq!(table.jobs.len(), FINISHED_JOBS_KEPT);

        for n in 0..MAX_ACTIVE_JOBS {
            table.insert(job(10_000 + n), Instant::now()).unwrap();
        }
        assert_eq!(
            table.insert(job(20_000), Instant::now()),
            Err(JobError::Overloaded)
        );
    }

    #[test]
    fn the_first_valid_result_of_two_attempts_wins_and_counts_once() {
        for backup_wins in [true, false] {
            let mut table = JobTable::new(3);
            table
                .insert(new_job(JobState::AwaitingSubtasks, vec![2]), Instant::now())
                .unwrap();
            submit(&mut table, 0).unwrap();
            let slow = assign(&mut table, 0, "slow");
            let backup = back_up(&mut table, slow, "fast");
            assert_eq!(table.in_flight().len(), 2);
            // One backup at most, and only for the attempt that is running.
            assert!(!table.begin_backup(JOB, 0, slow, assignment(0, "third")));

            let (winner, loser) = if backup_wins {
                (("fast", backup), ("slow", slow))
            } else {
                (("slow", slow), ("fast", backup))
            };
            let Verdict::Accepted { overtaken, .. } =
                table.accept_result(winner.0, 0, winner.1, result(0))
            else {
                panic!("the first result must be accepted");
            };
            assert_eq!(overtaken.unwrap().id, loser.1);
            assert!(matches!(
                table.accept_result(loser.0, 0, loser.1, result(0)),
                Verdict::Stale
            ));
            assert!(matches!(
                table.accept_result(winner.0, 0, winner.1, result(0)),
                Verdict::Duplicate
            ));
            assert!(table.in_flight().is_empty());
            let outcome = collect(&mut table, &[]).0.unwrap();
            assert_eq!(
                (outcome.executed_by.as_str(), outcome.attempts),
                (winner.0, 2)
            );
            assert_eq!(report(&mut table, true, &[]), Ok(JobState::Completed));
        }
    }

    #[test]
    fn if_one_of_two_attempts_fails_the_other_carries_on() {
        for backup_fails in [true, false] {
            let mut table = running(1);
            table.max_attempts = 3;
            let slow = assign(&mut table, 0, "slow");
            let backup = back_up(&mut table, slow, "fast");
            let (failed, left) = if backup_fails {
                (backup, ("slow", slow))
            } else {
                (slow, ("fast", backup))
            };
            assert!(matches!(
                table.fail_attempt(JOB, 0, failed, "worker_lost"),
                AfterFailure::Covered(_)
            ));
            assert!(table.pending_attempt(JOB, 0).is_none(), "no third attempt");
            assert!(matches!(
                table.fail_attempt(JOB, 0, failed, "worker_lost"),
                AfterFailure::NotCurrent
            ));
            if backup_fails {
                assert!(matches!(
                    table.accept_result(left.0, 0, left.1, result(0)),
                    Verdict::Accepted {
                        overtaken: None,
                        ..
                    }
                ));
            } else {
                // The last one fails as well: only now is another needed.
                assert!(matches!(
                    table.fail_attempt(JOB, 0, left.1, "timeout"),
                    AfterFailure::Retry(_)
                ));
                assert_eq!(
                    table.pending_attempt(JOB, 0).unwrap().tried,
                    ["slow", "fast"]
                );
            }
        }
    }

    #[test]
    fn a_corrupt_backup_result_does_not_complete_the_subtask() {
        let mut table = running(1);
        table.max_attempts = 3;
        let slow = assign(&mut table, 0, "slow");
        let backup = back_up(&mut table, slow, "fast");
        let mut bad = result(0);
        bad.output[0] ^= 1;
        assert!(matches!(
            table.accept_result("fast", 0, backup, bad),
            Verdict::AttemptFailed { .. }
        ));
        assert!(matches!(
            table.accept_result("slow", 0, backup, result(0)),
            Verdict::NotAssignee
        ));
        assert!(collect(&mut table, &[]).0.is_none());
    }

    #[test]
    fn stragglers_are_found_once_confirmed_and_sought_help_for_at_intervals() {
        let policy = StragglerPolicy::default();
        let start = Instant::now();
        let after = |ms| start + Duration::from_millis(ms);
        let mut table = running(2);
        table.max_attempts = 3;
        let slow = assign(&mut table, 0, "slow");
        assert!(
            table.stragglers(&policy, after(60_000)).is_empty(),
            "not confirmed"
        );
        table.confirm_assignment(JOB, 0, slow, start);

        assert!(table.stragglers(&policy, after(1_900)).is_empty());
        let found = table.stragglers(&policy, after(2_100));
        assert_eq!(found.len(), 1);
        assert_eq!(
            (found[0].worker_id.as_str(), found[0].is_new),
            ("slow", true)
        );
        assert!(table.stragglers(&policy, after(2_500)).is_empty());
        assert!(!table.stragglers(&policy, after(3_200))[0].is_new);

        // A sibling shows that this much work takes 3,000 ms here.
        let other = assign(&mut table, 1, "other");
        let mut done = result(1);
        done.execution_time_ms = 3_000.0;
        table.accept_result("other", 1, other, done);
        assert!(table.stragglers(&policy, after(5_000)).is_empty());
        assert_eq!(table.stragglers(&policy, after(6_100)).len(), 1);

        back_up(&mut table, slow, "fast");
        assert!(table.stragglers(&policy, after(60_000)).is_empty());
    }
}
