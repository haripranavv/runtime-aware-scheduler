//! Running a job this worker owns, with or without help.
//!
//! The origin keeps the input and the responsibility: it measures what the job
//! costs locally, asks the master for a plan, splits the job, computes its own
//! share, verifies what comes back and assembles the result. Whatever the master
//! or the remote workers fail to deliver is computed here, so losing them costs
//! time but never the result.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use scheduler_core::offload::payload_sha256;
use tonic::Status;
use uuid::Uuid;

use crate::WorkerState;
use crate::active_tasks::ActiveTaskGuard;
use crate::job_client::{COLLECT_WAIT, MasterLink, is_transient};
use crate::partition::{
    Aggregator, Part, execute, is_partitionable, partition, sample_input, verify_part,
};
use crate::worker::{
    AttemptReport, CollectRequest, JobDescriptor, JobKind, JobPlan, JobReport, JobState,
    SchedulingPolicy, SubtaskState, SubtaskSubmission,
};

/// Time spent on timing samples of a job, and the length of one sample.
const CALIBRATION_TIME: Duration = Duration::from_millis(150);
const CALIBRATION_SAMPLE: Duration = Duration::from_millis(5);
/// Below this, the time spent on sampling would exceed the job itself.
const NEGLIGIBLE_JOB_MS: f64 = 10.0;
/// How long to wait for a master that does not answer before computing
/// everything here.
const MASTER_GRACE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct JobSpec {
    pub kind: JobKind,
    pub rounds: u32,
    pub input: Vec<u8>,
    /// How the master is to schedule it, for benchmarks; `None` leaves it to it.
    pub policy: Option<SchedulingPolicy>,
}

impl JobSpec {
    pub fn sample(kind: JobKind, records: u64, rounds: u32) -> Self {
        Self {
            kind,
            rounds,
            input: sample_input(records),
            policy: None,
        }
    }

    pub fn records(&self) -> u64 {
        self.input.len() as u64 / scheduler_core::offload::RECORD_BYTES
    }
}

/// How a remote part reached the final result.
#[derive(Debug, Clone, PartialEq)]
pub enum PartSource {
    Remote {
        worker_id: String,
        execution_time_ms: f64,
        /// From estimated power; never a physical measurement.
        estimated_energy_joules: f64,
    },
    /// Computed by the origin, for the stated reason.
    Recovered(String),
}

/// Measured by the origin while it ran a job.
#[derive(Debug, Clone, Default)]
pub struct JobTimings {
    /// From describing the job until its plan arrived.
    pub plan_ms: f64,
    /// Computing the origin's own share.
    pub own_ms: f64,
    /// Computing parts that nobody else delivered.
    pub recovery_ms: f64,
    /// By part: handing its input to the master, and from the beginning of that
    /// until its outcome arrived.
    pub parts: BTreeMap<u32, (f64, f64)>,
}

fn ms_since(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

#[derive(Debug)]
pub struct JobOutcome {
    pub job_id: String,
    pub result: Vec<u8>,
    /// The master's plan, or `None` if it could not be asked.
    pub plan: Option<JobPlan>,
    /// Source of each remote part, by index.
    pub parts: BTreeMap<u32, PartSource>,
    pub elapsed: Duration,
    /// Whether the master recorded the job as completed.
    pub confirmed_by_master: bool,
    pub timings: JobTimings,
    /// What the master recorded about each attempt at a remote part.
    pub attempts: Vec<AttemptReport>,
}

/// A complete result and where its remote parts came from.
struct Assembled {
    result: Vec<u8>,
    parts: BTreeMap<u32, PartSource>,
    /// Ids of the parts computed by the origin.
    recovered: Vec<String>,
    /// The master stopped answering, or no longer knows the job.
    master_lost: bool,
    timings: JobTimings,
}

/// What became of the remote parts.
#[derive(Default)]
struct Received {
    sources: BTreeMap<u32, PartSource>,
    timings: BTreeMap<u32, (f64, f64)>,
    master_lost: bool,
}

/// How much longer to wait for a master that does not answer.
///
/// Only calls that fail and the pauses between them use it up. A transfer that
/// succeeds is free however long it takes, so a slow link is not mistaken for a
/// lost master.
struct Patience {
    left: Duration,
    pause: Duration,
}

impl Patience {
    fn new(limit: Duration) -> Self {
        Self {
            left: limit,
            pause: limit / 20,
        }
    }

    /// Make a call, for no longer than the remaining patience.
    async fn ask<T>(&mut self, call: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
        let started = Instant::now();
        let answer = tokio::time::timeout(self.left, call)
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("the master did not answer")));
        if answer.is_err() {
            self.left = self.left.saturating_sub(started.elapsed());
        }
        answer
    }

    /// Whether a call that failed with `status` is worth repeating. Pauses first
    /// if so.
    async fn permits_retry(&mut self, status: &Status) -> bool {
        if !is_transient(status) {
            return false;
        }
        let pause = self.pause.min(self.left);
        self.left -= pause;
        tokio::time::sleep(pause).await;
        !self.is_exhausted()
    }

    fn is_exhausted(&self) -> bool {
        self.left.is_zero()
    }
}

pub struct JobOwner {
    state: Arc<Mutex<WorkerState>>,
    master: MasterLink,
    master_grace: Duration,
}

impl JobOwner {
    pub fn new(state: Arc<Mutex<WorkerState>>, master: MasterLink) -> Self {
        Self {
            state,
            master,
            master_grace: MASTER_GRACE,
        }
    }

    /// Run `work` on a blocking thread, counted as an active task.
    async fn compute<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let guard = ActiveTaskGuard::acquire(&self.state, &mut self.state.lock().unwrap());
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            work()
        })
        .await
        .map_err(|e| format!("local execution failed: {e}"))?
    }

    /// Run a job to its complete, verified result.
    pub async fn run(&self, spec: JobSpec) -> Result<JobOutcome, String> {
        if spec.input.is_empty() || spec.rounds == 0 {
            return Err("a job needs at least one record and one round".into());
        }
        let started = Instant::now();
        let job_id = format!("job-{}", Uuid::new_v4().simple());
        let spec = Arc::new(spec);

        let sample = Arc::clone(&spec);
        let estimated_local_ms = self.compute(move || estimate_local_ms(&sample)).await?;
        println!(
            "[JOB] {job_id}: {} with {} records x {} rounds; estimated {estimated_local_ms:.0} ms locally",
            spec.kind.as_str_name(),
            spec.records(),
            spec.rounds
        );

        let asked = Instant::now();
        let plan = match self.request_plan(&job_id, &spec, estimated_local_ms).await {
            Ok(plan) => Some(plan),
            Err(status) => {
                eprintln!("[JOB] {job_id}: no plan from the master ({status}); running locally");
                None
            }
        };

        let plan_ms = ms_since(asked);

        // A plan that does not fit the job, or splits what cannot be split, is
        // not followed.
        let split = plan
            .as_ref()
            .filter(|p| p.state() != JobState::LocalOnly && is_partitionable(spec.kind))
            .and_then(|p| {
                partition(&job_id, &spec.input, p.local_records, &p.remote_records)
                    .inspect_err(|error| eprintln!("[JOB] {job_id}: plan ignored: {error}"))
                    .ok()
            });
        let (own_input, parts) = split.unwrap_or_else(|| (spec.input.clone(), Vec::new()));
        if let Some(plan) = &plan {
            println!(
                "[JOB] {job_id}: {} ({}); {} records here, {} in {} remote part(s)",
                if parts.is_empty() { "LOCAL" } else { "OFFLOAD" },
                plan.reason,
                own_input.len() / 8,
                (spec.input.len() - own_input.len()) / 8,
                parts.len()
            );
        }

        let assembled = self.assemble(&job_id, &spec, own_input, &parts).await;
        let elapsed = started.elapsed();
        let (confirmed_by_master, attempts) = match &plan {
            Some(_) => self.report(&job_id, &assembled, elapsed).await,
            None => (false, Vec::new()),
        };
        let Assembled {
            result,
            parts,
            timings,
            ..
        } = assembled?;
        Ok(JobOutcome {
            job_id,
            result,
            plan,
            parts,
            elapsed,
            confirmed_by_master,
            timings: JobTimings { plan_ms, ..timings },
            attempts,
        })
    }

    /// Compute the origin's share and gather, or replace, everything else.
    async fn assemble(
        &self,
        job_id: &str,
        spec: &JobSpec,
        own_input: Vec<u8>,
        parts: &[Part],
    ) -> Result<Assembled, String> {
        let mut aggregator = Aggregator::new(spec.records() as usize);
        let (kind, rounds) = (spec.kind, spec.rounds);
        let own_share = move || {
            let started = Instant::now();
            execute(kind, rounds, &own_input).map(|output| (output, ms_since(started)))
        };
        let (own_output, received) = tokio::join!(
            self.compute(own_share),
            self.run_remote_parts(job_id, spec, parts, &mut aggregator)
        );
        let (own_output, own_ms) = own_output?;
        aggregator.add_local(&own_output)?;

        let mut timings = JobTimings {
            own_ms,
            parts: received.timings,
            ..JobTimings::default()
        };
        let mut sources = received.sources;
        let mut recovered = Vec::new();
        for part in parts {
            let source = sources
                .entry(part.index)
                .or_insert_with(|| PartSource::Recovered("no result".into()));
            if let PartSource::Recovered(reason) = source {
                println!("[JOB] {}: computing here ({reason})", part.subtask_id);
                let input = part.input.clone();
                let started = Instant::now();
                let output = self.compute(move || execute(kind, rounds, &input)).await?;
                timings.recovery_ms += ms_since(started);
                aggregator.add_part(part, &output)?;
                recovered.push(part.subtask_id.clone());
            }
        }

        Ok(Assembled {
            result: aggregator.finish()?,
            parts: sources,
            recovered,
            master_lost: received.master_lost,
            timings,
        })
    }

    async fn request_plan(
        &self,
        job_id: &str,
        spec: &JobSpec,
        estimated_local_ms: f64,
    ) -> Result<JobPlan, Status> {
        let plan = self
            .master
            .client()
            .submit_job(JobDescriptor {
                worker_id: self.master.worker_id.clone(),
                session_token: self.master.token()?,
                job_id: job_id.to_string(),
                kind: spec.kind as i32,
                partitionable: is_partitionable(spec.kind),
                records: spec.records(),
                rounds: spec.rounds,
                estimated_local_ms,
                policy: spec.policy.map(|policy| policy as i32),
            })
            .await?;
        Ok(plan.into_inner())
    }

    /// Hand out the remote parts and aggregate what comes back.
    ///
    /// Parts marked as recovered, or missing, have not been aggregated.
    async fn run_remote_parts(
        &self,
        job_id: &str,
        spec: &JobSpec,
        parts: &[Part],
        aggregator: &mut Aggregator,
    ) -> Received {
        let mut received = Received::default();
        let mut handed_over = BTreeMap::new();
        let lost = |mut received: Received, status: &Status| {
            let reason = format!("the master was lost: {status}");
            eprintln!("[JOB] {job_id}: {reason}");
            for part in parts {
                received
                    .sources
                    .entry(part.index)
                    .or_insert_with(|| PartSource::Recovered(reason.clone()));
            }
            received.master_lost = true;
            received
        };

        // Shared by all parts: a master that is gone is waited for once, not once
        // for every part.
        let mut patience = Patience::new(self.master_grace);
        for part in parts {
            let started = Instant::now();
            if let Err(status) = self.submit_part(job_id, part, &mut patience).await {
                if patience.is_exhausted() {
                    return lost(received, &status);
                }
                let reason = format!("could not be submitted: {status}");
                let source = PartSource::Recovered(reason);
                received.sources.insert(part.index, source);
            }
            handed_over.insert(part.index, (started, ms_since(started)));
        }

        let mut acknowledged = Vec::new();
        let mut patience = Patience::new(self.master_grace);
        while received.sources.len() < parts.len() {
            let response = match patience.ask(self.collect(job_id, &acknowledged)).await {
                Ok(response) => response,
                Err(status) => {
                    if patience.permits_retry(&status).await {
                        continue;
                    }
                    // Unreachable for too long, or restarted without this job.
                    return lost(received, &status);
                }
            };
            patience = Patience::new(self.master_grace);

            if matches!(response.state(), JobState::Completed | JobState::Failed) {
                eprintln!("[JOB] {job_id}: the master ended the job early");
                break;
            }
            let Some(outcome) = response.outcome else {
                continue;
            };
            acknowledged.push(outcome.subtask_id.clone());

            // An outcome is repeated until its acknowledgement arrives.
            let part = parts
                .get(outcome.index as usize)
                .filter(|p| p.subtask_id == outcome.subtask_id);
            let Some(part) = part.filter(|p| !received.sources.contains_key(&p.index)) else {
                continue;
            };
            if let Some((started, submit_ms)) = handed_over.get(&part.index) {
                let timing = (*submit_ms, ms_since(*started));
                received.timings.insert(part.index, timing);
            }

            let source = if outcome.state() == SubtaskState::Completed {
                verify_part(
                    spec.kind,
                    spec.rounds,
                    part,
                    &outcome.output,
                    &outcome.output_sha256,
                )
                .and_then(|()| aggregator.add_part(part, &outcome.output))
                .map_or_else(
                    |error| {
                        eprintln!(
                            "[JOB] {}: result from {} rejected: {error}",
                            part.subtask_id, outcome.executed_by
                        );
                        PartSource::Recovered(format!("result rejected: {error}"))
                    },
                    |()| PartSource::Remote {
                        worker_id: outcome.executed_by.clone(),
                        execution_time_ms: outcome.execution_time_ms,
                        estimated_energy_joules: outcome.estimated_energy_joules,
                    },
                )
            } else {
                PartSource::Recovered(format!(
                    "failed after {} attempt(s): {}",
                    outcome.attempts, outcome.message
                ))
            };
            received.sources.insert(part.index, source);
        }
        received
    }

    async fn submit_part(
        &self,
        job_id: &str,
        part: &Part,
        patience: &mut Patience,
    ) -> Result<(), Status> {
        let input_sha256 = payload_sha256(&part.input);
        loop {
            let attempt = async {
                self.master
                    .client()
                    .submit_subtask(SubtaskSubmission {
                        worker_id: self.master.worker_id.clone(),
                        session_token: self.master.token()?,
                        job_id: job_id.to_string(),
                        subtask_id: part.subtask_id.clone(),
                        index: part.index,
                        input: part.input.clone(),
                        input_sha256: input_sha256.clone(),
                    })
                    .await
            };
            match patience.ask(attempt).await {
                Ok(_) => return Ok(()),
                Err(status) => {
                    if !patience.permits_retry(&status).await {
                        return Err(status);
                    }
                }
            }
        }
    }

    async fn collect(
        &self,
        job_id: &str,
        acknowledged: &[String],
    ) -> Result<crate::worker::CollectResponse, Status> {
        self.master
            .client()
            .collect_outcome(CollectRequest {
                worker_id: self.master.worker_id.clone(),
                session_token: self.master.token()?,
                job_id: job_id.to_string(),
                acknowledged_subtask_ids: acknowledged.to_vec(),
                max_wait_ms: COLLECT_WAIT.as_millis() as u32,
            })
            .await
            .map(tonic::Response::into_inner)
    }

    /// Tell the master how the job ended. Returns whether it agreed, and what it
    /// recorded about the attempts at remote parts.
    async fn report(
        &self,
        job_id: &str,
        assembled: &Result<Assembled, String>,
        elapsed: Duration,
    ) -> (bool, Vec<AttemptReport>) {
        let mut report = JobReport {
            worker_id: self.master.worker_id.clone(),
            job_id: job_id.to_string(),
            total_time_ms: elapsed.as_secs_f64() * 1000.0,
            ..JobReport::default()
        };
        let mut limit = self.master_grace;
        match assembled {
            Ok(assembled) => {
                if assembled.master_lost {
                    // It has been waited for already. The result is complete and
                    // is not held up again for a master that is still away.
                    limit /= 5;
                }
                report.success = true;
                report.result_sha256 = payload_sha256(&assembled.result);
                report.recovered_subtask_ids = assembled.recovered.clone();
            }
            Err(error) => report.message = error.clone(),
        }

        let mut patience = Patience::new(limit);
        loop {
            let attempt = async {
                self.master
                    .client()
                    .report_job(JobReport {
                        session_token: self.master.token()?,
                        ..report.clone()
                    })
                    .await
            };
            match patience.ask(attempt).await {
                Ok(ack) => {
                    let ack = ack.into_inner();
                    if !ack.accepted {
                        eprintln!(
                            "[JOB] {job_id}: the master refused the report: {}",
                            ack.message
                        );
                    }
                    return (ack.accepted, ack.attempts);
                }
                Err(status) => {
                    if !patience.permits_retry(&status).await {
                        eprintln!(
                            "[JOB] {job_id}: completion not recorded by the master: {status}"
                        );
                        return (false, Vec::new());
                    }
                }
            }
        }
    }
}

/// Extrapolate the duration of the whole job from timed samples of its rounds.
///
/// Interruptions and a CPU that has not reached its full clock speed can only
/// make a sample slower, so the fastest one is used. Overestimating the local
/// duration would make offloading look better than it is.
fn estimate_local_ms(spec: &JobSpec) -> Result<f64, String> {
    let record = spec.input.get(..8).ok_or("the job has no record")?;
    let total_rounds = spec.records() as f64 * f64::from(spec.rounds);
    let started = Instant::now();
    let mut rounds = 1_000_u32;
    let mut fastest = f64::INFINITY;
    loop {
        let sample = Instant::now();
        std::hint::black_box(execute(spec.kind, rounds, std::hint::black_box(record))?);
        let elapsed = sample.elapsed();
        fastest = fastest.min(elapsed.as_secs_f64() * 1000.0 / f64::from(rounds) * total_rounds);

        // A job this short is not worth measuring any better.
        if fastest < NEGLIGIBLE_JOB_MS || started.elapsed() >= CALIBRATION_TIME {
            return Ok(fastest.max(0.001));
        }
        if elapsed < CALIBRATION_SAMPLE {
            rounds = rounds.saturating_mul(2);
        }
    }
}

#[cfg(test)]
#[path = "job_owner_tests.rs"]
mod tests;
