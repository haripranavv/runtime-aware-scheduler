//! Executing subtasks of jobs owned by other workers.
//!
//! The master assigns a subtask with `AssignSubtask`, which only confirms it.
//! The computation runs in the background and its result is delivered through
//! `JobService.ReportSubtaskResult`, repeated until the master answers.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use scheduler_core::offload::payload_sha256;
use scheduler_core::{TaskKind, WorkerKind};
use tonic::Status;

use crate::WorkerState;
use crate::active_tasks::ActiveTaskGuard;
use crate::job_client::{MasterLink, is_transient};
use crate::partition::{execute, is_partitionable};
use crate::worker::{AssignmentAck, ResultDisposition, SubtaskAssignment, SubtaskResult};

/// Recent assignments remembered, so a repeated one is not executed again.
const REMEMBERED_ASSIGNMENTS: usize = 1024;
const DELIVERY_ATTEMPTS: u32 = 8;
const DELIVERY_RETRY_DELAY: Duration = Duration::from_millis(500);

#[derive(Clone)]
pub struct SubtaskExecutor {
    state: Arc<Mutex<WorkerState>>,
    master: MasterLink,
    seen: Arc<Mutex<VecDeque<String>>>,
}

impl SubtaskExecutor {
    pub fn new(state: Arc<Mutex<WorkerState>>, master: MasterLink) -> Self {
        Self {
            state,
            master,
            seen: Arc::default(),
        }
    }

    /// Accept or refuse an assignment. Accepted work continues after returning.
    pub fn assign(&self, assignment: SubtaskAssignment) -> Result<AssignmentAck, Status> {
        // Only the master this worker registered with was given its token.
        if assignment.worker_id != self.master.worker_id
            || self.master.session.current().as_ref() != Some(&assignment.session_token)
        {
            return Err(Status::unauthenticated(
                "the assignment does not carry this worker's current session",
            ));
        }
        if !is_partitionable(assignment.kind()) || assignment.rounds == 0 {
            return Err(Status::invalid_argument("unsupported subtask"));
        }
        if payload_sha256(&assignment.input) != assignment.input_sha256 {
            return Err(Status::data_loss("input checksum does not match"));
        }

        let accepted = |message: &str| AssignmentAck {
            accepted: true,
            message: message.into(),
        };
        let guard = {
            let mut state = self.state.lock().unwrap();
            if state.profile.worker_kind != WorkerKind::Real {
                return Err(Status::failed_precondition(
                    "a simulated worker computes nothing and cannot return a result",
                ));
            }

            let mut seen = self.seen.lock().unwrap();
            if seen.contains(&assignment.assignment_id) {
                return Ok(accepted("already accepted"));
            }
            if !state.available {
                return Err(Status::unavailable("Worker unavailable"));
            }
            if state.active_tasks >= state.profile.cpu_cores {
                return Err(Status::resource_exhausted("every core is in use"));
            }
            if seen.len() == REMEMBERED_ASSIGNMENTS {
                seen.pop_front();
            }
            seen.push_back(assignment.assignment_id.clone());
            ActiveTaskGuard::acquire(&self.state, &mut state)
        };

        println!(
            "[SUBTASK] {} accepted: {} bytes, {} rounds",
            assignment.subtask_id,
            assignment.input.len(),
            assignment.rounds
        );
        let executor = self.clone();
        tokio::spawn(async move { executor.run(assignment, guard).await });
        Ok(accepted(""))
    }

    async fn run(&self, assignment: SubtaskAssignment, guard: ActiveTaskGuard) {
        let mut result = SubtaskResult {
            worker_id: assignment.worker_id.clone(),
            assignment_id: assignment.assignment_id.clone(),
            job_id: assignment.job_id.clone(),
            subtask_id: assignment.subtask_id.clone(),
            ..SubtaskResult::default()
        };

        let computed = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let started = Instant::now();
            execute(assignment.kind(), assignment.rounds, &assignment.input)
                .map(|output| (output, started.elapsed().as_secs_f64() * 1000.0))
        })
        .await
        .unwrap_or_else(|panic| Err(format!("execution panicked: {panic}")));

        match computed {
            Ok((output, elapsed_ms)) => {
                result.success = true;
                result.output_sha256 = payload_sha256(&output);
                result.output = output;
                result.execution_time_ms = elapsed_ms;
                result.message = "Executed on real CPU [REAL]; energy is estimated".into();
            }
            Err(message) => result.message = message,
        }
        {
            let state = self.state.lock().unwrap();
            result.estimated_energy_joules =
                state.latest_telemetry.estimated_power_watts * result.execution_time_ms / 1000.0;
            state.metrics.record_execution(
                &result.worker_id,
                state.profile.worker_kind,
                TaskKind::CpuBound,
                result.execution_time_ms,
                result.estimated_energy_joules,
                result.success,
            );
        }
        self.deliver(result).await;
    }

    async fn deliver(&self, mut result: SubtaskResult) {
        let id = result.subtask_id.clone();
        for attempt in 1..=DELIVERY_ATTEMPTS {
            // Read each time: the worker may have registered again meanwhile.
            let answer = match self.master.token() {
                Ok(token) => {
                    result.session_token = token;
                    self.master
                        .client()
                        .report_subtask_result(result.clone())
                        .await
                }
                Err(status) => Err(status),
            };
            match answer {
                Ok(ack) => {
                    let disposition = ack.into_inner().disposition();
                    println!(
                        "[SUBTASK] {id} delivered after {:.1} ms of work: {}",
                        result.execution_time_ms,
                        disposition.as_str_name()
                    );
                    if disposition == ResultDisposition::Stale {
                        println!("[SUBTASK] {id} had been given to another worker meanwhile");
                    }
                    return;
                }
                Err(status) if is_transient(&status) => {
                    eprintln!("[SUBTASK] {id} delivery attempt {attempt} failed: {status}");
                    tokio::time::sleep(DELIVERY_RETRY_DELAY * attempt).await;
                }
                Err(status) => {
                    eprintln!("[SUBTASK] {id} result refused by the master: {status}");
                    return;
                }
            }
        }
        eprintln!("[SUBTASK] {id} result abandoned; the master could not be reached");
    }
}

#[cfg(test)]
#[path = "subtask_executor_tests.rs"]
mod tests;
