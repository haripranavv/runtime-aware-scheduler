//! gRPC surface of the offloading coordinator.
//!
//! Every call is authenticated against the caller's live registration before it
//! reaches any job. As everywhere in this system, the session token identifies a
//! worker over plaintext gRPC; it is not strong network authentication.

use std::net::IpAddr;
use std::sync::Arc;

use tonic::{Request, Response, Status};

use crate::jobs::JobError;
use crate::metrics::ControllerMetrics;
use crate::offload::OffloadCoordinator;
use crate::registry::{RegisteredWorker, WorkerRegistry};
use crate::worker::job_service_server::JobService;
use crate::worker::{
    CollectRequest, CollectResponse, JobDescriptor, JobPlan, JobReport, JobReportAck,
    SubtaskResult, SubtaskResultAck, SubtaskSubmission, SubtaskSubmissionAck,
};

pub struct JobApi {
    registry: Arc<WorkerRegistry>,
    metrics: Arc<ControllerMetrics>,
    coordinator: Arc<OffloadCoordinator>,
}

impl JobApi {
    pub fn new(
        registry: Arc<WorkerRegistry>,
        metrics: Arc<ControllerMetrics>,
        coordinator: Arc<OffloadCoordinator>,
    ) -> Self {
        Self {
            registry,
            metrics,
            coordinator,
        }
    }

    /// `Unauthenticated` tells the worker that its session is the problem, not
    /// the job: it can retry once it has registered again.
    async fn authenticate(
        &self,
        source: Option<IpAddr>,
        worker_id: &str,
        session_token: &str,
    ) -> Result<RegisteredWorker, Status> {
        self.registry
            .authenticate(worker_id, session_token, source)
            .await
            .map_err(|rejection| {
                self.metrics.record_job_call_refused(rejection.as_str());
                Status::unauthenticated(format!(
                    "Call refused for {worker_id}: {}",
                    rejection.as_str()
                ))
            })
    }
}

fn source_of<T>(request: &Request<T>) -> Option<IpAddr> {
    request.remote_addr().map(|addr| addr.ip())
}

impl From<JobError> for Status {
    fn from(error: JobError) -> Self {
        match error {
            JobError::Unknown => Status::not_found("the master has no record of this job"),
            JobError::NotOwner => {
                Status::permission_denied("this job or assignment belongs to another worker")
            }
            JobError::Invalid(message) => Status::invalid_argument(message),
            JobError::Conflict(message) => Status::failed_precondition(message),
            JobError::Overloaded => Status::resource_exhausted("too many active jobs"),
        }
    }
}

#[tonic::async_trait]
impl JobService for JobApi {
    async fn submit_job(
        &self,
        request: Request<JobDescriptor>,
    ) -> Result<Response<JobPlan>, Status> {
        let source = source_of(&request);
        let descriptor = request.into_inner();
        let origin = self
            .authenticate(source, &descriptor.worker_id, &descriptor.session_token)
            .await?;
        Ok(Response::new(
            self.coordinator.submit_job(origin, descriptor).await?,
        ))
    }

    async fn submit_subtask(
        &self,
        request: Request<SubtaskSubmission>,
    ) -> Result<Response<SubtaskSubmissionAck>, Status> {
        let source = source_of(&request);
        let submission = request.into_inner();
        let origin = self
            .authenticate(source, &submission.worker_id, &submission.session_token)
            .await?;
        let state = self
            .coordinator
            .submit_subtask(&origin.profile.worker_id, submission)?;
        Ok(Response::new(SubtaskSubmissionAck {
            state: state as i32,
        }))
    }

    async fn collect_outcome(
        &self,
        request: Request<CollectRequest>,
    ) -> Result<Response<CollectResponse>, Status> {
        let source = source_of(&request);
        let collect = request.into_inner();
        let origin = self
            .authenticate(source, &collect.worker_id, &collect.session_token)
            .await?;
        Ok(Response::new(
            self.coordinator
                .collect(&origin.profile.worker_id, collect)
                .await?,
        ))
    }

    async fn report_job(
        &self,
        request: Request<JobReport>,
    ) -> Result<Response<JobReportAck>, Status> {
        let source = source_of(&request);
        let report = request.into_inner();
        let origin = self
            .authenticate(source, &report.worker_id, &report.session_token)
            .await?;

        match self
            .coordinator
            .report_job(&origin.profile.worker_id, &report)
        {
            Ok(state) => Ok(Response::new(JobReportAck {
                accepted: true,
                state: state as i32,
                message: String::new(),
                attempts: self.coordinator.ended_attempts(&report.job_id),
            })),
            Err(JobError::Conflict(message)) => {
                eprintln!("[JOB] {}: report refused: {message}", report.job_id);
                Ok(Response::new(JobReportAck {
                    accepted: false,
                    message,
                    ..JobReportAck::default()
                }))
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn report_subtask_result(
        &self,
        request: Request<SubtaskResult>,
    ) -> Result<Response<SubtaskResultAck>, Status> {
        let source = source_of(&request);
        let result = request.into_inner();
        let worker = self
            .authenticate(source, &result.worker_id, &result.session_token)
            .await?;
        let disposition = self
            .coordinator
            .report_result(&worker.profile.worker_id, result)?;
        Ok(Response::new(SubtaskResultAck {
            disposition: disposition as i32,
        }))
    }
}
