//! A scripted `JobService` for testing the worker's side of the protocol.

use std::sync::{Arc, Mutex};

use tokio::net::TcpListener;
use tonic::transport::{Endpoint, Server, server::TcpIncoming};
use tonic::{Request, Response, Status};

use crate::job_client::{MasterLink, SessionHandle};
use crate::partition::execute;
use crate::worker::job_service_server::{JobService, JobServiceServer};
use crate::worker::{
    CollectRequest, CollectResponse, JobDescriptor, JobKind, JobPlan, JobReport, JobReportAck,
    JobState, ResultDisposition, SubtaskOutcome, SubtaskResult, SubtaskResultAck, SubtaskState,
    SubtaskSubmission, SubtaskSubmissionAck,
};
use scheduler_core::offload::payload_sha256;

pub const WORKER: &str = "test-worker";
pub const TOKEN: &str = "session";

/// What the stub makes of each submitted part.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub enum Script {
    /// Compute it correctly, as a remote worker would.
    #[default]
    Compute,
    /// Compute it correctly but return every outcome twice.
    Repeat,
    Corrupt,
    /// A consistent checksum over the wrong numbers.
    WrongNumbers,
    Fail,
    /// Forget the job after accepting its parts, like a restarted master.
    Forget,
    /// Accept this many parts, then be unreachable for good.
    DieAfter(usize),
    /// Accept this many parts, then leave every call unanswered, as when the
    /// wireless link drops without closing the connection.
    HangAfter(usize),
    /// Be unreachable this many times before accepting each part.
    Unsteady(u32),
}

#[derive(Default)]
pub struct Log {
    pub described: Vec<JobDescriptor>,
    pub submitted: Vec<SubtaskSubmission>,
    pub reports: Vec<JobReport>,
    pub results: Vec<SubtaskResult>,
    /// Outcomes ready to be collected.
    queue: Vec<SubtaskOutcome>,
    /// Result deliveries still to be answered with `Unavailable`.
    pub refuse_deliveries: u32,
    /// Calls that found the master out of order.
    pub missed: u32,
}

#[derive(Clone, Default)]
pub struct StubMaster {
    pub script: Script,
    /// Local and remote record counts to plan, or local-only if empty.
    pub split: (u64, Vec<u64>),
    pub log: Arc<Mutex<Log>>,
}

impl StubMaster {
    /// Play the scripted outage, if there is one at this point.
    async fn outage(&self) -> Result<(), Status> {
        let hangs = {
            let mut log = self.log.lock().unwrap();
            let down = match self.script {
                Script::DieAfter(parts) | Script::HangAfter(parts) => log.submitted.len() >= parts,
                Script::Unsteady(times) => {
                    log.missed < times * (log.submitted.len() as u32 + 1)
                        && log.submitted.len() < self.split.1.len()
                }
                _ => false,
            };
            if !down {
                return Ok(());
            }
            log.missed += 1;
            matches!(self.script, Script::HangAfter(_))
        };
        if hangs {
            std::future::pending::<()>().await;
        }
        Err(Status::unavailable("scripted outage"))
    }

    /// Serve on loopback and return a registered worker's link to it.
    pub async fn serve(&self) -> MasterLink {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(
            Server::builder()
                .add_service(JobServiceServer::new(self.clone()))
                .serve_with_incoming(TcpIncoming::from(listener)),
        );
        link_to(uri)
    }
}

pub fn link_to(uri: String) -> MasterLink {
    let session = SessionHandle::default();
    session.set(Some(TOKEN.into()));
    MasterLink {
        worker_id: WORKER.into(),
        session,
        channel: Endpoint::from_shared(uri).unwrap().connect_lazy(),
    }
}

#[tonic::async_trait]
impl JobService for StubMaster {
    async fn submit_job(
        &self,
        request: Request<JobDescriptor>,
    ) -> Result<Response<JobPlan>, Status> {
        let job = request.into_inner();
        let (local_records, remote_records) = self.split.clone();
        let plan = JobPlan {
            job_id: job.job_id.clone(),
            state: if remote_records.is_empty() {
                JobState::LocalOnly
            } else {
                JobState::AwaitingSubtasks
            } as i32,
            reason: "scripted".into(),
            local_records,
            remote_records,
            ..JobPlan::default()
        };
        self.log.lock().unwrap().described.push(job);
        Ok(Response::new(plan))
    }

    async fn submit_subtask(
        &self,
        request: Request<SubtaskSubmission>,
    ) -> Result<Response<SubtaskSubmissionAck>, Status> {
        self.outage().await?;
        let part = request.into_inner();
        let mut log = self.log.lock().unwrap();
        let rounds = log.described.last().unwrap().rounds;

        let mut output = execute(JobKind::IteratedHash, rounds, &part.input).unwrap();
        if self.script == Script::WrongNumbers {
            output[0] ^= 1;
        }
        let output_sha256 = payload_sha256(&output);
        if self.script == Script::Corrupt {
            output[0] ^= 1;
        }
        let outcome = SubtaskOutcome {
            subtask_id: part.subtask_id.clone(),
            index: part.index,
            state: if self.script == Script::Fail {
                SubtaskState::Failed
            } else {
                SubtaskState::Completed
            } as i32,
            executed_by: format!("remote-{}", part.index),
            output,
            output_sha256,
            ..SubtaskOutcome::default()
        };
        if self.script == Script::Repeat {
            log.queue.push(outcome.clone());
        }
        log.queue.push(outcome);
        log.submitted.push(part);
        Ok(Response::new(SubtaskSubmissionAck {
            state: SubtaskState::Pending as i32,
        }))
    }

    async fn collect_outcome(
        &self,
        _: Request<CollectRequest>,
    ) -> Result<Response<CollectResponse>, Status> {
        self.outage().await?;
        if self.script == Script::Forget {
            return Err(Status::not_found("the master has no record of this job"));
        }
        let mut log = self.log.lock().unwrap();
        let outcome = (!log.queue.is_empty()).then(|| log.queue.remove(0));
        Ok(Response::new(CollectResponse {
            state: JobState::Running as i32,
            outcome,
            outstanding: 0,
        }))
    }

    async fn report_job(
        &self,
        request: Request<JobReport>,
    ) -> Result<Response<JobReportAck>, Status> {
        self.outage().await?;
        if self.script == Script::Forget {
            return Err(Status::not_found("the master has no record of this job"));
        }
        self.log.lock().unwrap().reports.push(request.into_inner());
        Ok(Response::new(JobReportAck {
            accepted: true,
            state: JobState::Completed as i32,
            ..JobReportAck::default()
        }))
    }

    async fn report_subtask_result(
        &self,
        request: Request<SubtaskResult>,
    ) -> Result<Response<SubtaskResultAck>, Status> {
        let mut log = self.log.lock().unwrap();
        if log.refuse_deliveries > 0 {
            log.refuse_deliveries -= 1;
            return Err(Status::unavailable("scripted outage"));
        }
        log.results.push(request.into_inner());
        Ok(Response::new(SubtaskResultAck {
            disposition: ResultDisposition::Accepted as i32,
        }))
    }
}
