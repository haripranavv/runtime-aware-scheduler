//! The coordinator behind its real gRPC surface, over loopback, with stub
//! workers whose behaviour each test chooses.

use super::*;

use chrono::DateTime;
use scheduler_core::NodeProfile;
use scheduler_core::offload::{payload_sha256, subtask_id};
use tokio::net::TcpListener;
use tonic::transport::{Channel, Server, server::TcpIncoming};
use tonic::{Code, Request, Response, Status};

use crate::adaptive::AdaptiveConfig;
use crate::job_service::JobApi;
use crate::registry::{ProfileProvenance, WorkerEndpoint};
use crate::worker::job_service_client::JobServiceClient;
use crate::worker::job_service_server::JobServiceServer;
use crate::worker::worker_service_server::{WorkerService, WorkerServiceServer};
use crate::worker::{
    AssignmentAck, JobReportAck, RegisterWorkerRequest, RegisterWorkerResponse, SubtaskOutcome,
    TaskRequest, TaskResponse, TelemetryRequest, TelemetryResponse, TelemetrySnapshot,
    WorkerStatusRequest, WorkerStatusResponse,
};

const ORIGIN: &str = "origin";
const CORES: u32 = 8;

/// What a stub worker does with an assignment.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Behaviour {
    Complete,
    /// Accept and never deliver, like a worker that hung or was cut off.
    Silent,
    Refuse,
    ReportFailure,
    CorruptOutput,
}

#[derive(Clone)]
struct StubWorker {
    master: String,
    behaviour: Behaviour,
    latency_ms: f64,
    bandwidth_mbps: f64,
    received: Arc<Mutex<Vec<SubtaskAssignment>>>,
    cores: u32,
    /// How long it takes to complete a subtask.
    work: Duration,
    load: Arc<Mutex<Load>>,
    /// CPU utilization, latency and bandwidth reported instead of the usual.
    conditions: Arc<Mutex<Option<(f64, f64, f64)>>>,
    /// Execution time reported for each record; by default 1 ms for everything.
    ms_per_record: Option<f64>,
    /// How many of the next telemetry requests it answers too late.
    stalls: Arc<Mutex<u32>>,
    /// Age it states for its telemetry, and how long it takes to answer.
    telemetry: Arc<Mutex<(Option<u64>, Duration)>>,
}

/// Tasks on a stub worker, which like a real one takes one per core.
#[derive(Default)]
struct Load {
    active: u32,
    peak: u32,
    /// Assignments offered while no core was free.
    refused: u32,
    /// Refuse this many assignments although a core seems free, as when another
    /// task arrives first.
    surprises: u32,
}

/// Stands in for the computation; easy to check on the origin's side.
fn transform(input: &[u8]) -> Vec<u8> {
    input.iter().map(|b| b ^ 0x5A).collect()
}

fn result_for(assignment: &SubtaskAssignment) -> SubtaskResult {
    let output = transform(&assignment.input);
    SubtaskResult {
        worker_id: assignment.worker_id.clone(),
        session_token: assignment.session_token.clone(),
        assignment_id: assignment.assignment_id.clone(),
        job_id: assignment.job_id.clone(),
        subtask_id: assignment.subtask_id.clone(),
        success: true,
        output_sha256: payload_sha256(&output),
        output,
        execution_time_ms: 1.0,
        estimated_energy_joules: 0.1,
        message: String::new(),
    }
}

impl StubWorker {
    fn received(&self) -> Vec<SubtaskAssignment> {
        self.received.lock().unwrap().clone()
    }

    async fn first_assignment(&self) -> SubtaskAssignment {
        eventually("an assignment", || self.received().into_iter().next()).await
    }
}

#[tonic::async_trait]
impl WorkerService for StubWorker {
    async fn get_telemetry(
        &self,
        request: Request<WorkerStatusRequest>,
    ) -> Result<Response<TelemetrySnapshot>, Status> {
        let stalled = {
            let mut stalls = self.stalls.lock().unwrap();
            let stalled = *stalls > 0;
            *stalls = stalls.saturating_sub(1);
            stalled
        };
        if stalled {
            tokio::time::sleep(PROBE_TIMEOUT * 2).await;
        }
        let (sample_age_ms, delay) = *self.telemetry.lock().unwrap();
        tokio::time::sleep(delay).await;
        let usual = (0.1, self.latency_ms, self.bandwidth_mbps);
        let (cpu, latency_ms, bandwidth_mbps) = self.conditions.lock().unwrap().unwrap_or(usual);
        Ok(Response::new(TelemetrySnapshot {
            worker_id: request.into_inner().worker_id,
            available: true,
            cpu_utilization: cpu,
            memory_utilization: 0.2,
            gpu_utilization: 0.0,
            network_latency_ms: latency_ms,
            network_bandwidth_mbps: bandwidth_mbps,
            queue_length: 0,
            estimated_power_watts: 60.0,
            memory_bandwidth_utilization: 0.1,
            sample_age_ms,
        }))
    }

    async fn assign_subtask(
        &self,
        request: Request<SubtaskAssignment>,
    ) -> Result<Response<AssignmentAck>, Status> {
        let assignment = request.into_inner();
        if self.behaviour == Behaviour::Complete {
            let mut load = self.load.lock().unwrap();
            if load.active >= self.cores || load.surprises > 0 {
                load.surprises = load.surprises.saturating_sub(1);
                load.refused += 1;
                return Err(Status::resource_exhausted("every core is in use"));
            }
            load.active += 1;
            load.peak = load.peak.max(load.active);
        }
        self.received.lock().unwrap().push(assignment.clone());

        let mut result = result_for(&assignment);
        if let Some(ms) = self.ms_per_record {
            result.execution_time_ms = ms * assignment.input.len() as f64 / RECORD_BYTES as f64;
        }
        match self.behaviour {
            Behaviour::Refuse => {
                return Ok(Response::new(AssignmentAck {
                    accepted: false,
                    message: "busy".into(),
                }));
            }
            Behaviour::Silent | Behaviour::Complete => {}
            Behaviour::ReportFailure => {
                result.success = false;
                result.message = "out of memory".into();
            }
            Behaviour::CorruptOutput => result.output[0] ^= 1,
        }
        if self.behaviour != Behaviour::Silent {
            let mut master = JobServiceClient::connect(self.master.clone())
                .await
                .unwrap();
            let (load, work) = (Arc::clone(&self.load), self.work);
            let holds_core = self.behaviour == Behaviour::Complete;
            tokio::spawn(async move {
                tokio::time::sleep(work).await;
                if holds_core {
                    load.lock().unwrap().active -= 1;
                }
                master.report_subtask_result(result).await
            });
        }
        Ok(Response::new(AssignmentAck {
            accepted: true,
            message: String::new(),
        }))
    }

    async fn execute_task(
        &self,
        _: Request<TaskRequest>,
    ) -> Result<Response<TaskResponse>, Status> {
        Err(Status::unimplemented("not used"))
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
        request: Request<WorkerStatusRequest>,
    ) -> Result<Response<WorkerStatusResponse>, Status> {
        Ok(Response::new(WorkerStatusResponse {
            worker_id: request.into_inner().worker_id,
            available: true,
            active_tasks: self.load.lock().unwrap().active,
            status: "ONLINE".into(),
        }))
    }
}

async fn eventually<T>(what: &str, check: impl Fn() -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(value) = check() {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

struct Master {
    uri: String,
    registry: Arc<WorkerRegistry>,
    metrics: Arc<ControllerMetrics>,
    coordinator: Arc<OffloadCoordinator>,
    client: JobServiceClient<Channel>,
}

impl Master {
    async fn start() -> Self {
        Self::start_with(OffloadConfig::default()).await
    }

    async fn start_with(config: OffloadConfig) -> Self {
        Self::start_adaptive(config, AdaptiveConfig::default()).await
    }

    async fn start_adaptive(config: OffloadConfig, adaptive: AdaptiveConfig) -> Self {
        let registry = Arc::new(WorkerRegistry::new(15, 5));
        let metrics = Arc::new(ControllerMetrics::new().unwrap());
        let coordinator = Arc::new(OffloadCoordinator::new(
            Arc::clone(&registry),
            Arc::new(ChannelPool::with_defaults()),
            Arc::clone(&metrics),
            PersistenceClient::with_channel(None, Arc::clone(&metrics)),
            SchedulerSetup {
                predictor: None,
                model_identity: None,
                objectives: SchedulingObjectives {
                    execution_time_weight: 0.8,
                    energy_weight: 0.1,
                    network_weight: 0.1,
                },
            },
            config,
            Arc::new(AdaptiveScheduler::new(adaptive, Arc::clone(&metrics))),
        ));
        tokio::spawn(Arc::clone(&coordinator).run_sweeper());

        let api = JobApi::new(
            Arc::clone(&registry),
            Arc::clone(&metrics),
            Arc::clone(&coordinator),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(
            Server::builder()
                .add_service(JobServiceServer::new(api))
                .serve_with_incoming(TcpIncoming::from(listener)),
        );
        let client = JobServiceClient::connect(uri.clone()).await.unwrap();
        Self {
            uri,
            registry,
            metrics,
            coordinator,
            client,
        }
    }

    async fn register(&self, id: &str, kind: WorkerKind, port: u16) -> String {
        self.register_at(id, kind, port, Utc::now()).await
    }

    async fn register_at(
        &self,
        id: &str,
        kind: WorkerKind,
        port: u16,
        now: DateTime<Utc>,
    ) -> String {
        self.register_with(id, kind, port, now, CORES).await
    }

    async fn register_with(
        &self,
        id: &str,
        kind: WorkerKind,
        port: u16,
        now: DateTime<Utc>,
        cpu_cores: u32,
    ) -> String {
        self.registry
            .register(
                NodeProfile {
                    worker_id: id.into(),
                    worker_kind: kind,
                    cpu_cores,
                    memory_mb: 16_384,
                    memory_bandwidth_gbps: 40.0,
                    has_gpu: false,
                    gpu_memory_mb: 0,
                    gpu_compute_units: 0,
                    idle_power_watts: 35.0,
                    max_power_watts: 120.0,
                    base_latency_ms: 2.0,
                    base_bandwidth_mbps: 1000.0,
                },
                WorkerEndpoint {
                    host: "127.0.0.1".into(),
                    grpc_port: port,
                    metrics_port: 0,
                },
                ProfileProvenance::default(),
                "test".into(),
                None,
                now,
            )
            .await
            .session_token
            .to_string()
    }

    fn stub(&self, behaviour: Behaviour) -> StubWorker {
        StubWorker {
            master: self.uri.clone(),
            behaviour,
            latency_ms: 1.0,
            bandwidth_mbps: 1000.0,
            received: Arc::default(),
            cores: CORES,
            work: Duration::ZERO,
            load: Arc::default(),
            conditions: Arc::default(),
            ms_per_record: None,
            stalls: Arc::default(),
            telemetry: Arc::new(Mutex::new((Some(0), Duration::ZERO))),
        }
    }

    async fn serve(&self, stub: &StubWorker) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(
            Server::builder()
                .add_service(WorkerServiceServer::new(stub.clone()))
                .serve_with_incoming(TcpIncoming::from(listener)),
        );
        port
    }

    async fn worker(&self, id: &str, behaviour: Behaviour) -> StubWorker {
        let stub = self.stub(behaviour);
        let port = self.serve(&stub).await;
        self.register(id, WorkerKind::Real, port).await;
        stub
    }

    /// A working worker with `cores` cores that needs `work` for each subtask.
    async fn worker_with(&self, id: &str, cores: u32, work: Duration) -> StubWorker {
        let stub = StubWorker {
            cores,
            work,
            ..self.stub(Behaviour::Complete)
        };
        let port = self.serve(&stub).await;
        self.register_with(id, WorkerKind::Real, port, Utc::now(), cores)
            .await;
        stub
    }

    async fn origin(&self) -> Origin {
        self.origin_with(CORES).await
    }

    async fn origin_with(&self, cores: u32) -> Origin {
        let port = self.serve(&self.stub(Behaviour::Refuse)).await;
        Origin {
            token: self
                .register_with(ORIGIN, WorkerKind::Real, port, Utc::now(), cores)
                .await,
            client: self.client.clone(),
        }
    }

    fn metric(&self, sample: &str) -> f64 {
        let name = format!("scheduler_controller_{sample} ");
        self.metrics
            .gather_prometheus_text()
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix(&name)?.parse().ok())
            .unwrap_or(0.0)
    }

    fn states(&self, job_id: &str) -> (JobState, Vec<SubtaskState>) {
        self.coordinator.table().states(job_id).unwrap()
    }
}

struct Origin {
    token: String,
    client: JobServiceClient<Channel>,
}

impl Origin {
    fn describe(&self, job_id: &str) -> JobDescriptor {
        JobDescriptor {
            worker_id: ORIGIN.into(),
            session_token: self.token.clone(),
            job_id: job_id.into(),
            kind: JobKind::IteratedHash as i32,
            partitionable: true,
            records: 300,
            rounds: 1_000_000,
            estimated_local_ms: 3_000.0,
            policy: None,
        }
    }

    async fn plan(&mut self, descriptor: JobDescriptor) -> JobPlan {
        self.client
            .submit_job(descriptor)
            .await
            .expect("the job should be planned")
            .into_inner()
    }

    /// Submit the inputs for every remote part and return them.
    async fn submit_parts(&mut self, plan: &JobPlan) -> Vec<Vec<u8>> {
        let mut inputs = Vec::new();
        for (index, records) in (0_u32..).zip(&plan.remote_records) {
            let input = vec![index as u8 + 1; (records * RECORD_BYTES) as usize];
            self.client
                .submit_subtask(SubtaskSubmission {
                    worker_id: ORIGIN.into(),
                    session_token: self.token.clone(),
                    job_id: plan.job_id.clone(),
                    subtask_id: subtask_id(&plan.job_id, index),
                    index,
                    input_sha256: payload_sha256(&input),
                    input: input.clone(),
                })
                .await
                .expect("a planned part should be accepted");
            inputs.push(input);
        }
        inputs
    }

    async fn start(&mut self, job_id: &str) -> (JobPlan, Vec<Vec<u8>>) {
        let plan = self.plan(self.describe(job_id)).await;
        assert_eq!(plan.state(), JobState::AwaitingSubtasks, "{plan:?}");
        let inputs = self.submit_parts(&plan).await;
        (plan, inputs)
    }

    async fn collect(
        &mut self,
        job_id: &str,
        acknowledged: &[String],
    ) -> Result<CollectResponse, Status> {
        self.client
            .collect_outcome(CollectRequest {
                worker_id: ORIGIN.into(),
                session_token: self.token.clone(),
                job_id: job_id.into(),
                acknowledged_subtask_ids: acknowledged.to_vec(),
                max_wait_ms: 5_000,
            })
            .await
            .map(Response::into_inner)
    }

    async fn collect_all(&mut self, plan: &JobPlan) -> Vec<SubtaskOutcome> {
        let mut outcomes: Vec<SubtaskOutcome> = Vec::new();
        while outcomes.len() < plan.remote_records.len() {
            let seen: Vec<_> = outcomes.iter().map(|o| o.subtask_id.clone()).collect();
            let response = self.collect(&plan.job_id, &seen).await.unwrap();
            outcomes.push(response.outcome.expect("an outcome within five seconds"));
        }
        outcomes.sort_by_key(|o| o.index);
        outcomes
    }

    async fn report(&mut self, job_id: &str, recovered: &[String]) -> JobReportAck {
        self.client
            .report_job(JobReport {
                worker_id: ORIGIN.into(),
                session_token: self.token.clone(),
                job_id: job_id.into(),
                success: true,
                recovered_subtask_ids: recovered.to_vec(),
                ..JobReport::default()
            })
            .await
            .unwrap()
            .into_inner()
    }
}

#[tokio::test]
async fn job_is_spread_over_several_workers_and_results_return_to_its_origin() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let a = master.worker("a", Behaviour::Complete).await;
    let b = master.worker("b", Behaviour::Complete).await;

    let (plan, inputs) = origin.start("job").await;
    assert_eq!(plan.remote_records.len(), 2);
    assert!(plan.local_records > 0, "the origin keeps a part");
    assert_eq!(
        plan.local_records + plan.remote_records.iter().sum::<u64>(),
        300
    );
    assert!(plan.expected_benefit > 0.0);

    let outcomes = origin.collect_all(&plan).await;
    for (outcome, input) in outcomes.iter().zip(&inputs) {
        assert_eq!(outcome.state(), SubtaskState::Completed);
        assert_eq!(outcome.output, transform(input));
    }
    assert_eq!((a.received().len(), b.received().len()), (1, 1));
    for assignment in a.received().iter().chain(&b.received()) {
        assert_eq!(assignment.job_id, "job");
        assert!(assignment.subtask_id.starts_with("job/"));
    }

    assert_eq!(master.states("job").0, JobState::Aggregating);
    let ack = origin.report("job", &[]).await;
    assert!(ack.accepted);
    assert_eq!(ack.state(), JobState::Completed);
    // A repeated report is confirmed but counted once.
    assert!(origin.report("job", &[]).await.accepted);
    assert_eq!(
        master.metric(r#"jobs_finished_total{status="completed"}"#),
        1.0
    );
    assert_eq!(master.metric("jobs_active"), 0.0);
}

#[tokio::test]
async fn network_cost_above_the_benefit_keeps_the_job_local() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let slow = StubWorker {
        latency_ms: 1_200.0,
        bandwidth_mbps: 0.01,
        ..master.stub(Behaviour::Complete)
    };
    let port = master.serve(&slow).await;
    master.register("slow", WorkerKind::Real, port).await;

    let plan = origin.plan(origin.describe("slow-link")).await;
    assert_eq!(plan.state(), JobState::LocalOnly);
    assert_eq!(plan.reason, "insufficient_benefit");
    assert_eq!(plan.local_records, 300);
    assert!(plan.remote_records.is_empty());
    assert!(plan.expected_benefit < 0.0, "{plan:?}");

    // The same job over a good link is offloaded, so the network decided it.
    master.worker("fast", Behaviour::Complete).await;
    let plan = origin.plan(origin.describe("fast-link")).await;
    assert_eq!(plan.state(), JobState::AwaitingSubtasks);
    assert!(slow.received().is_empty());

    assert!(origin.report("slow-link", &[]).await.accepted);
}

#[tokio::test]
async fn jobs_that_cannot_be_offloaded_stay_local() {
    let master = Master::start().await;
    let mut origin = master.origin().await;

    let plan = origin.plan(origin.describe("alone")).await;
    assert_eq!(plan.reason, "no_eligible_remote_worker");

    // A simulated worker computes nothing and must never receive a subtask.
    let simulated = master.stub(Behaviour::Complete);
    let port = master.serve(&simulated).await;
    master.register("sim", WorkerKind::Simulated, port).await;
    let plan = origin.plan(origin.describe("simulated")).await;
    assert_eq!(plan.reason, "no_eligible_remote_worker");
    assert!(simulated.received().is_empty());

    // A registered worker that no longer answers.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = closed.local_addr().unwrap().port();
    drop(closed);
    master.register("dead", WorkerKind::Real, port).await;
    let plan = origin.plan(origin.describe("unreachable")).await;
    assert_eq!(plan.state(), JobState::LocalOnly);

    master.worker("real", Behaviour::Complete).await;
    let mut chain = origin.describe("chain");
    chain.kind = JobKind::HashChain as i32;
    chain.partitionable = false;
    assert_eq!(origin.plan(chain.clone()).await.reason, "not_partitionable");
    // Claiming otherwise does not make it so.
    chain.job_id = "chain-2".into();
    chain.partitionable = true;
    let refused = origin.client.submit_job(chain).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn failed_attempts_move_to_another_worker() {
    for (bad, reason) in [
        (Behaviour::Refuse, "assignment_failed"),
        (Behaviour::ReportFailure, "execution_failed"),
        (Behaviour::CorruptOutput, "invalid_result"),
    ] {
        let master = Master::start().await;
        let mut origin = master.origin().await;
        let faulty = master.worker("a-faulty", bad).await;
        master.worker("b-good", Behaviour::Complete).await;

        let (plan, inputs) = origin.start("job").await;
        let outcomes = origin.collect_all(&plan).await;
        for (outcome, input) in outcomes.iter().zip(&inputs) {
            assert_eq!(outcome.state(), SubtaskState::Completed, "{bad:?}");
            assert_eq!(outcome.executed_by, "b-good");
            assert_eq!(outcome.output, transform(input));
        }
        assert!(!faulty.received().is_empty());
        let failures = master.metric(&format!(
            r#"subtask_attempt_failures_total{{reason="{reason}",worker_id="a-faulty"}}"#
        ));
        assert!(failures >= 1.0, "{bad:?} was not recorded as {reason}");
        assert!(origin.report("job", &[]).await.accepted);
    }
}

#[tokio::test]
async fn subtask_without_a_working_worker_is_returned_to_the_origin() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let only = master.worker("only", Behaviour::ReportFailure).await;

    let (plan, _) = origin.start("job").await;
    let outcomes = origin.collect_all(&plan).await;
    assert_eq!(outcomes[0].state(), SubtaskState::Failed);
    assert_eq!(only.received().len(), 1, "it is not tried there again");

    let refused = origin.report("job", &[]).await;
    assert!(!refused.accepted, "a failed part must not count as done");
    assert_eq!(master.states("job").0, JobState::Aggregating);

    assert!(origin.report("job", &[subtask_id("job", 0)]).await.accepted);
    assert_eq!(
        master.states("job"),
        (JobState::Completed, vec![SubtaskState::RecoveredByOrigin])
    );
}

#[tokio::test]
async fn repeated_delivery_is_acknowledged_but_not_counted_twice() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let worker = master.worker("w", Behaviour::Silent).await;
    let (plan, inputs) = origin.start("job").await;

    let result = result_for(&worker.first_assignment().await);
    let mut dispositions = Vec::new();
    for _ in 0..3 {
        let ack = origin
            .client
            .report_subtask_result(result.clone())
            .await
            .unwrap();
        dispositions.push(ack.into_inner().disposition());
    }
    assert_eq!(
        dispositions,
        [
            ResultDisposition::Accepted,
            ResultDisposition::Duplicate,
            ResultDisposition::Duplicate
        ]
    );

    let outcomes = origin.collect_all(&plan).await;
    assert_eq!(outcomes[0].output, transform(&inputs[0]));
    let after = origin
        .collect("job", &[subtask_id("job", 0)])
        .await
        .unwrap();
    assert!(after.outcome.is_none(), "there is no second outcome");
    assert_eq!(after.outstanding, 0);
}

#[tokio::test]
async fn results_from_anyone_but_the_assignee_are_refused() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let worker = master.worker("w", Behaviour::Silent).await;
    let intruder_token = master.register("intruder", WorkerKind::Simulated, 1).await;
    origin.start("job").await;
    let genuine = result_for(&worker.first_assignment().await);

    // Registered, with its own valid token, but not the assignee.
    let mut intruder = genuine.clone();
    intruder.worker_id = "intruder".into();
    intruder.session_token = intruder_token;
    // The assignee's name without its token, and a worker nobody registered.
    let mut forged = genuine.clone();
    forged.session_token = Uuid::new_v4().to_string();
    let mut stranger = genuine.clone();
    stranger.worker_id = "stranger".into();
    // The assignee itself, for an assignment it was never given.
    let mut invented = genuine.clone();
    invented.assignment_id = Uuid::new_v4().to_string();

    for (result, code) in [
        (intruder, Code::PermissionDenied),
        (forged, Code::Unauthenticated),
        (stranger, Code::Unauthenticated),
        (invented, Code::PermissionDenied),
    ] {
        let refused = origin
            .client
            .report_subtask_result(result)
            .await
            .unwrap_err();
        assert_eq!(refused.code(), code);
    }
    assert!(
        !master.states("job").1.contains(&SubtaskState::Completed),
        "no refused result may complete the subtask"
    );
    assert_eq!(
        master.metric(r#"subtask_results_total{result="unauthorized",worker_id="intruder"}"#),
        1.0
    );

    let ack = origin.client.report_subtask_result(genuine).await.unwrap();
    assert_eq!(
        ack.into_inner().disposition(),
        ResultDisposition::Accepted,
        "the assignee is unaffected by the refused attempts"
    );
}

#[tokio::test]
async fn only_the_origin_can_collect_or_finish_its_job() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    master.worker("w", Behaviour::Complete).await;
    let (plan, _) = origin.start("job").await;

    let mut other = Origin {
        token: String::new(),
        client: master.client.clone(),
    };
    assert_eq!(
        other.collect("job", &[]).await.unwrap_err().code(),
        Code::Unauthenticated
    );
    let token = master.register("other", WorkerKind::Real, 1).await;
    let refused = master
        .client
        .clone()
        .report_job(JobReport {
            worker_id: "other".into(),
            session_token: token,
            job_id: "job".into(),
            success: true,
            ..JobReport::default()
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    origin.collect_all(&plan).await;
    assert!(origin.report("job", &[]).await.accepted);
}

#[tokio::test]
async fn work_of_a_disconnected_worker_is_reassigned_and_its_late_result_discarded() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    // Only the worker that will vanish exists while the job is assigned.
    let lost = master.worker("lost", Behaviour::Silent).await;
    let (plan, inputs) = origin.start("job").await;
    let old = lost.first_assignment().await;
    master.worker("spare", Behaviour::Complete).await;

    // Its last heartbeat is long past, as when its laptop left the network.
    let lapsed = Utc::now() - ChronoDuration::seconds(60);
    master
        .registry
        .heartbeat("lost", &old.session_token, true, 1, lapsed)
        .await
        .unwrap();

    let outcomes = origin.collect_all(&plan).await;
    assert_eq!(outcomes[0].executed_by, "spare");
    assert_eq!(outcomes[0].attempts, 2);
    assert_eq!(outcomes[0].output, transform(&inputs[0]));
    assert_eq!(
        master.metric(r#"subtask_attempt_failures_total{reason="worker_lost",worker_id="lost"}"#),
        1.0
    );

    let late = origin
        .client
        .report_subtask_result(result_for(&old))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(late.disposition(), ResultDisposition::Stale);
}

#[tokio::test]
async fn worker_that_registers_again_loses_its_previous_assignment() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let restarted = master.worker("w", Behaviour::Silent).await;
    let (plan, _) = origin.start("job").await;
    restarted.first_assignment().await;

    let port = master.serve(&restarted).await;
    master.register("w", WorkerKind::Real, port).await;

    let outcomes = origin.collect_all(&plan).await;
    assert_eq!(outcomes[0].state(), SubtaskState::Failed);
}

#[tokio::test]
async fn unanswered_assignment_times_out() {
    let mut config = OffloadConfig {
        subtask_timeout: Duration::from_millis(50),
        ..OffloadConfig::default()
    };
    config.policy.coordination_overhead_ms = 1.0;
    let master = Master::start_with(config).await;
    let mut origin = master.origin().await;
    master.worker("hung", Behaviour::Silent).await;

    let mut descriptor = origin.describe("job");
    // Short enough to wait for the deadline, long enough to be offloaded even if
    // a busy machine makes the observed round trips slow.
    descriptor.estimated_local_ms = 1_000.0;
    let plan = origin.plan(descriptor).await;
    assert_eq!(plan.state(), JobState::AwaitingSubtasks, "{plan:?}");
    origin.submit_parts(&plan).await;

    let outcomes = origin.collect_all(&plan).await;
    assert_eq!(outcomes[0].state(), SubtaskState::Failed);
    assert_eq!(
        master.metric(r#"subtask_attempt_failures_total{reason="timeout",worker_id="hung"}"#),
        1.0
    );
}

#[tokio::test]
async fn repeated_submission_returns_the_same_plan() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let worker = master.worker("w", Behaviour::Silent).await;

    let (plan, _) = origin.start("job").await;
    assert_eq!(origin.plan(origin.describe("job")).await, plan);
    origin.submit_parts(&plan).await;
    worker.first_assignment().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(worker.received().len(), 1, "the part is assigned once");
}

#[tokio::test]
async fn restarted_master_knows_nothing_of_earlier_jobs() {
    let before = Master::start().await;
    let mut origin = before.origin().await;
    let worker = before.worker("w", Behaviour::Silent).await;
    origin.start("job").await;
    let assignment = worker.first_assignment().await;

    // A new process: empty registry, empty job table.
    let after = Master::start().await;
    let mut origin = Origin {
        client: after.client.clone(),
        ..origin
    };
    assert_eq!(
        origin.collect("job", &[]).await.unwrap_err().code(),
        Code::Unauthenticated,
        "the old session is unknown"
    );

    let mut origin = after.origin().await;
    assert_eq!(
        origin.collect("job", &[]).await.unwrap_err().code(),
        Code::NotFound
    );
    let mut result = result_for(&assignment);
    result.session_token = after.register("w", WorkerKind::Real, 1).await;
    assert_eq!(
        origin
            .client
            .report_subtask_result(result)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn malformed_jobs_are_refused() {
    let master = Master::start().await;
    let origin = master.origin().await;
    type Change = fn(&mut JobDescriptor);
    let changes: [Change; 8] = [
        |d| d.job_id = String::new(),
        |d| d.job_id = "a/b".into(),
        |d| d.records = 0,
        |d| d.records = MAX_JOB_RECORDS + 1,
        |d| d.rounds = 0,
        |d| d.kind = 99,
        |d| d.estimated_local_ms = f64::NAN,
        |d| d.estimated_local_ms = -1.0,
    ];
    for change in changes {
        let mut descriptor = origin.describe("job");
        change(&mut descriptor);
        let refused = master
            .client
            .clone()
            .submit_job(descriptor)
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument);
    }

    // A simulated worker executes nothing, so it cannot own a job either.
    let mut descriptor = origin.describe("job");
    descriptor.worker_id = "sim".into();
    descriptor.session_token = master.register("sim", WorkerKind::Simulated, 1).await;
    let refused = master.client.clone().submit_job(descriptor).await;
    assert_eq!(refused.unwrap_err().code(), Code::InvalidArgument);
}

/// Ids and total records of the subtasks a worker was sent.
fn share_of(worker: &StubWorker) -> (HashSet<String>, u64) {
    let received = worker.received();
    let ids: HashSet<_> = received.iter().map(|a| a.subtask_id.clone()).collect();
    assert_eq!(ids.len(), received.len(), "a part was assigned twice");
    let bytes: u64 = received.iter().map(|a| a.input.len() as u64).sum();
    (ids, bytes / RECORD_BYTES)
}

/// A job large enough that every worker's share is cut into several parts.
fn large_job(origin: &Origin) -> JobDescriptor {
    JobDescriptor {
        records: 1_800_000,
        rounds: 1_000,
        estimated_local_ms: 30_000.0,
        ..origin.describe("job")
    }
}

/// A 1-core worker next to a 4-core one. Parts used to be dealt out evenly, so
/// the small worker was offered far more than its planned share.
#[tokio::test]
async fn workers_of_different_size_receive_exactly_their_planned_share() {
    let master = Master::start().await;
    let mut origin = master.origin_with(1).await;
    let work = Duration::from_millis(300);
    let small = master.worker_with("a-small", 1, work).await;
    let big = master.worker_with("b-big", 4, work).await;

    let plan = origin.plan(large_job(&origin)).await;
    let allocation = master.coordinator.table().allocation("job");
    let planned = |id: &str| -> (usize, u64) {
        let parts = allocation.iter().filter(|(worker, _)| worker == id);
        parts.fold((0, 0), |(n, sum), (_, records)| (n + 1, sum + records))
    };
    // Both have more parts than cores, so both have to take them in turn.
    assert!(planned("a-small").0 >= 2, "{allocation:?}");
    assert!(planned("b-big").0 >= 5, "{allocation:?}");
    assert!(planned("b-big").1 > planned("a-small").1 * 3);

    let inputs = origin.submit_parts(&plan).await;
    let outcomes = origin.collect_all(&plan).await;
    for ((outcome, input), (worker, _)) in outcomes.iter().zip(&inputs).zip(&allocation) {
        assert_eq!(outcome.state(), SubtaskState::Completed);
        assert_eq!(outcome.executed_by, *worker);
        assert_eq!(outcome.attempts, 1);
        assert!(outcome.output == transform(input), "wrong output");
    }

    let (small_ids, small_records) = share_of(&small);
    let (big_ids, big_records) = share_of(&big);
    assert_eq!((small_ids.len(), small_records), planned("a-small"));
    assert_eq!((big_ids.len(), big_records), planned("b-big"));
    assert!(small_ids.is_disjoint(&big_ids));
    assert_eq!(plan.local_records + small_records + big_records, 1_800_000);
    for (worker, cores) in [(&small, 1), (&big, 4)] {
        let load = worker.load.lock().unwrap();
        assert_eq!(load.refused, 0, "offered work without a free core");
        assert!(load.peak <= cores);
    }
    assert!(origin.report("job", &[]).await.accepted);
}

/// One late answer, as from a busy worker or over a congested link, does not make
/// a live worker lose its part. A worker that stays silent does lose it.
#[tokio::test]
async fn a_planned_worker_may_miss_one_probe_but_not_more() {
    for (stalls, executed_by) in [(1, "a"), (u32::MAX, "b")] {
        let master = Master::start().await;
        let mut origin = master.origin().await;
        let a = master.worker("a", Behaviour::Complete).await;
        master.worker("b", Behaviour::Complete).await;

        let plan = origin.plan(origin.describe("job")).await;
        let allocation = master.coordinator.table().allocation("job");
        let index = allocation.iter().position(|(w, _)| w == "a").unwrap();
        *a.stalls.lock().unwrap() = stalls;

        origin.submit_parts(&plan).await;
        let outcomes = origin.collect_all(&plan).await;
        assert_eq!(outcomes[index].executed_by, executed_by);
        assert_eq!(outcomes[index].attempts, 1);
    }
}

/// The big worker disappears. The 1-core worker takes over one part at a time.
#[tokio::test]
async fn parts_of_a_lost_worker_wait_for_a_free_core_elsewhere() {
    let master = Master::start().await;
    let mut origin = master.origin_with(1).await;
    let small = master
        .worker_with("a-small", 1, Duration::from_millis(20))
        .await;
    let lost = master.stub(Behaviour::Silent);
    let port = master.serve(&lost).await;
    let token = master
        .register_with("b-lost", WorkerKind::Real, port, Utc::now(), 4)
        .await;

    let plan = origin.plan(large_job(&origin)).await;
    let inputs = origin.submit_parts(&plan).await;
    lost.first_assignment().await;
    let lapsed = Utc::now() - ChronoDuration::seconds(60);
    master
        .registry
        .heartbeat("b-lost", &token, true, 4, lapsed)
        .await
        .unwrap();

    let outcomes = origin.collect_all(&plan).await;
    for (outcome, input) in outcomes.iter().zip(&inputs) {
        assert_eq!(outcome.executed_by, "a-small");
        assert!(outcome.output == transform(input), "wrong output");
    }
    assert_eq!(share_of(&small).0.len(), plan.remote_records.len());
    let load = small.load.lock().unwrap();
    assert_eq!((load.refused, load.peak), (0, 1));
}

fn patient_for(limit: Duration) -> OffloadConfig {
    OffloadConfig {
        subtask_timeout: limit,
        ..OffloadConfig::default()
    }
}

#[tokio::test]
async fn a_worker_busy_with_other_work_is_waited_for_but_not_forever() {
    // Busy only for a moment: the plan stands.
    let master = Master::start_with(patient_for(Duration::from_secs(5))).await;
    let mut origin = master.origin_with(1).await;
    let a = master.worker_with("a", 1, Duration::ZERO).await;
    let b = master.worker_with("b", 1, Duration::ZERO).await;
    a.load.lock().unwrap().active = 1;
    let mut descriptor = origin.describe("job");
    descriptor.estimated_local_ms = 100_000.0;
    let plan = origin.plan(descriptor.clone()).await;
    assert_eq!(plan.remote_records.len(), 2);
    origin.submit_parts(&plan).await;
    eventually("b's part", || b.received().first().cloned()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        a.received().is_empty(),
        "nothing is offered to a full worker"
    );
    a.load.lock().unwrap().active = 0;
    origin.collect_all(&plan).await;
    assert_eq!((a.received().len(), b.received().len()), (1, 1));

    // Busy for good: another worker takes the part.
    let master = Master::start_with(patient_for(Duration::from_millis(200))).await;
    let mut origin = master.origin_with(1).await;
    let a = master.worker_with("a", 1, Duration::ZERO).await;
    let b = master.worker_with("b", 1, Duration::ZERO).await;
    a.load.lock().unwrap().active = 1;
    let plan = origin.plan(descriptor_for(&origin, descriptor)).await;
    origin.submit_parts(&plan).await;
    let outcomes = origin.collect_all(&plan).await;
    assert!(outcomes.iter().all(|o| o.executed_by == "b"));
    assert_eq!((a.received().len(), b.received().len()), (0, 2));

    // Nobody else either: the origin gets the part back.
    b.load.lock().unwrap().active = 1;
    let mut again = origin.describe("second");
    again.estimated_local_ms = 100_000.0;
    let plan = origin.plan(again).await;
    origin.submit_parts(&plan).await;
    let outcomes = origin.collect_all(&plan).await;
    assert!(outcomes.iter().all(|o| o.state() == SubtaskState::Failed));
    assert_eq!(a.load.lock().unwrap().refused, 0);
    assert_eq!(b.load.lock().unwrap().refused, 0);
}

fn descriptor_for(origin: &Origin, descriptor: JobDescriptor) -> JobDescriptor {
    JobDescriptor {
        session_token: origin.token.clone(),
        ..descriptor
    }
}

/// The core was taken between the check and the offer.
#[tokio::test]
async fn an_unexpectedly_busy_worker_keeps_its_part() {
    let master = Master::start_with(patient_for(Duration::from_secs(1))).await;
    let mut origin = master.origin_with(1).await;
    let worker = master.worker_with("w", 1, Duration::ZERO).await;
    worker.load.lock().unwrap().surprises = 2;

    let (plan, _) = origin.start("job").await;
    let outcomes = origin.collect_all(&plan).await;
    assert_eq!(outcomes[0].state(), SubtaskState::Completed);
    assert_eq!(outcomes[0].attempts, 1, "being busy is not a failure");
    assert_eq!(
        master.metric(r#"subtask_attempt_failures_total{reason="worker_busy",worker_id="w"}"#),
        2.0
    );
}

/// A worker that claims to have a free core but never takes anything.
#[tokio::test]
async fn a_worker_that_always_refuses_is_given_up() {
    let master = Master::start_with(patient_for(Duration::from_millis(200))).await;
    let mut origin = master.origin_with(1).await;
    let worker = master.worker_with("w", 1, Duration::ZERO).await;
    worker.load.lock().unwrap().surprises = u32::MAX;

    let (plan, _) = origin.start("job").await;
    let outcomes = origin.collect_all(&plan).await;
    assert_eq!(outcomes[0].state(), SubtaskState::Failed);
    let refused = worker.load.lock().unwrap().refused;
    assert!(refused <= 15, "offered {refused} times");
}

// ---------------------------------------------------------------------------
// Phase 3: adaptation
// ---------------------------------------------------------------------------

/// Plan a job over "a" and "b", let conditions change, then submit the parts.
/// Returns the outcome of the part planned for "a".
async fn after_change(
    change: impl FnOnce(&StubWorker, &StubWorker),
    adaptive: AdaptiveConfig,
) -> (Master, SubtaskOutcome) {
    let master = Master::start_adaptive(OffloadConfig::default(), adaptive).await;
    let mut origin = master.origin().await;
    let a = master.worker("a", Behaviour::Complete).await;
    let b = master.worker("b", Behaviour::Complete).await;
    let plan = origin.plan(origin.describe("job")).await;
    let allocation = master.coordinator.table().allocation("job");
    let index = allocation.iter().position(|(w, _)| w == "a").unwrap();
    change(&a, &b);
    let inputs = origin.submit_parts(&plan).await;
    let outcome = origin.collect_all(&plan).await.swap_remove(index);
    if outcome.state() == SubtaskState::Completed {
        assert_eq!(outcome.output, transform(&inputs[index]));
    }
    (master, outcome)
}

const DEAD_SLOW_LINK: (f64, f64, f64) = (0.1, 20_000.0, 1.0);

#[tokio::test]
async fn a_part_leaves_its_planned_worker_only_when_conditions_changed_much() {
    let review = |outcome: &str| format!(r#"placement_reviews_total{{outcome="{outcome}"}}"#);
    let on = AdaptiveConfig::default();
    let set = |w: &StubWorker, to| *w.conditions.lock().unwrap() = Some(to);

    // A little more load and latency: the plan stands.
    let (master, outcome) = after_change(|a, _| set(a, (0.2, 5.0, 900.0)), on).await;
    assert_eq!(outcome.executed_by, "a");
    assert_eq!(master.metric(&review("moved")), 0.0);

    // Overloaded, or its link collapsed: the other worker takes over.
    for change in [(0.99, 1.0, 1000.0), DEAD_SLOW_LINK] {
        let (master, outcome) = after_change(|a, _| set(a, change), on).await;
        assert_eq!(outcome.executed_by, "b", "{change:?}");
        assert_eq!(outcome.attempts, 1, "moving is not a failure");
        assert_eq!(master.metric(&review("moved")), 1.0);
    }

    // No link is usable any more: the origin is faster by itself.
    let everywhere = |a: &StubWorker, b: &StubWorker| {
        set(a, DEAD_SLOW_LINK);
        set(b, DEAD_SLOW_LINK);
    };
    let (master, outcome) = after_change(everywhere, on).await;
    assert_eq!(outcome.state(), SubtaskState::Failed);
    assert_eq!(outcome.message, "no_longer_beneficial");
    assert_eq!(master.metric(&review("returned")), 2.0);

    // Switched off, the plan stands whatever happens.
    let off = AdaptiveConfig {
        enabled: false,
        ..on
    };
    let (_, outcome) = after_change(|a, _| set(a, DEAD_SLOW_LINK), off).await;
    assert_eq!(outcome.executed_by, "a");
}

#[tokio::test]
async fn jobs_are_offloaded_only_to_workers_with_fresh_telemetry() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let w = master.worker("w", Behaviour::Complete).await;
    for (id, age) in [("stale", Some(6_000)), ("unknown", None)] {
        w.telemetry.lock().unwrap().0 = age;
        let plan = origin.plan(origin.describe(id)).await;
        assert_eq!(plan.state(), JobState::LocalOnly, "{id}");
        assert!(w.received().is_empty());
    }
    w.telemetry.lock().unwrap().0 = Some(0);
    let (plan, _) = origin.start("recovered").await;
    assert_eq!(origin.collect_all(&plan).await[0].executed_by, "w");
}

/// While the alternatives are being asked, the planned worker's sample expires.
#[tokio::test]
async fn telemetry_that_expires_during_a_review_is_not_used() {
    let change = |a: &StubWorker, b: &StubWorker| {
        *a.conditions.lock().unwrap() = Some(DEAD_SLOW_LINK);
        a.telemetry.lock().unwrap().0 = Some(4_500);
        b.telemetry.lock().unwrap().1 = Duration::from_millis(600);
    };
    let (master, outcome) = after_change(change, AdaptiveConfig::default()).await;
    assert_eq!(outcome.executed_by, "b");
    // Nothing was concluded from it: "b" was chosen after "a" was given up.
    for outcome in ["moved", "kept", "returned"] {
        let reviews = format!(r#"placement_reviews_total{{outcome="{outcome}"}}"#);
        assert_eq!(master.metric(&reviews), 0.0, "{outcome}");
    }
}

#[tokio::test]
async fn a_straggler_is_overtaken_by_a_backup_and_its_result_discarded() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let slow = master.worker("slow", Behaviour::Silent).await;
    let fast = master.worker("fast", Behaviour::Complete).await;
    let (plan, inputs) = origin.start("job").await;
    let started = Instant::now();
    let outcomes = origin.collect_all(&plan).await;

    // Far sooner than the deadline of more than 10 s.
    assert!(started.elapsed() < Duration::from_secs(8));
    assert!(outcomes.iter().all(|o| o.executed_by == "fast"));
    for (outcome, input) in outcomes.iter().zip(&inputs) {
        assert_eq!(outcome.output, transform(input));
    }
    assert_eq!(fast.received().len(), 2);
    assert_eq!(master.metric(r#"stragglers_total{worker_id="slow"}"#), 1.0);
    assert_eq!(master.metric(r#"backups_total{result="backup_won"}"#), 1.0);

    let late = result_for(&slow.first_assignment().await);
    let ack = origin.client.report_subtask_result(late).await.unwrap();
    assert_eq!(ack.into_inner().disposition(), ResultDisposition::Stale);
    assert!(origin.report("job", &[]).await.accepted);
}

#[tokio::test]
async fn a_straggler_without_an_alternative_is_left_to_finish() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    let only = master.worker("only", Behaviour::Silent).await;
    let (plan, _) = origin.start("job").await;
    let assignment = only.first_assignment().await;
    let straggling = r#"backups_total{result="no_suitable_worker"}"#;
    eventually("a straggler", || {
        (master.metric(straggling) == 1.0).then_some(())
    })
    .await;

    let ack = origin
        .client
        .report_subtask_result(result_for(&assignment))
        .await
        .unwrap();
    assert_eq!(ack.into_inner().disposition(), ResultDisposition::Accepted);
    let outcomes = origin.collect_all(&plan).await;
    assert_eq!((outcomes[0].attempts, only.received().len()), (1, 1));
}

/// Both report the same hardware and load, but one takes six times as long.
#[tokio::test]
async fn measured_durations_shift_work_to_the_faster_worker() {
    let master = Master::start().await;
    let mut origin = master.origin().await;
    // The origin needs 10 ms for each record.
    for (id, ms_per_record) in [("a-slow", 30.0), ("b-fast", 5.0)] {
        let stub = StubWorker {
            ms_per_record: Some(ms_per_record),
            ..master.stub(Behaviour::Complete)
        };
        let port = master.serve(&stub).await;
        master.register(id, WorkerKind::Real, port).await;
    }

    let mut ratios = Vec::new();
    for round in 0..5 {
        let job = format!("job-{round}");
        let plan = origin.plan(origin.describe(&job)).await;
        let allocation = master.coordinator.table().allocation(&job);
        let share = |id: &str| -> f64 {
            let records = allocation.iter().filter(|(w, _)| w == id).map(|(_, n)| *n);
            records.sum::<u64>() as f64
        };
        ratios.push(share("b-fast") / share("a-slow").max(1.0));
        origin.submit_parts(&plan).await;
        origin.collect_all(&plan).await;
        assert!(origin.report(&job, &[]).await.accepted);
    }
    assert!(
        (0.7..1.4).contains(&ratios[0]),
        "nothing known yet: {ratios:?}"
    );
    assert!(ratios[4] > 2.0, "{ratios:?}");
    assert!(ratios[4] > ratios[1], "{ratios:?}");
}

/// Compares the duration of a job with a worker that stalls, with and without
/// adaptation. Durations are measured, but the workers are scripted: they wait
/// instead of computing, on loopback.
#[tokio::test]
#[ignore = "Evaluation, prints a comparison"]
async fn evaluate_straggler_mitigation() {
    let run = |enabled: bool, stalling: bool| async move {
        let adaptive = AdaptiveConfig {
            enabled,
            ..AdaptiveConfig::default()
        };
        let master = Master::start_adaptive(OffloadConfig::default(), adaptive).await;
        let mut origin = master.origin().await;
        for id in ["a", "b", "c"] {
            let stub = StubWorker {
                work: Duration::from_millis(if stalling && id == "a" { 30_000 } else { 750 }),
                ..master.stub(Behaviour::Complete)
            };
            let port = master.serve(&stub).await;
            master.register(id, WorkerKind::Real, port).await;
        }
        let started = Instant::now();
        let (plan, _) = origin.start("job").await;
        let mut seen = Vec::new();
        while seen.len() < plan.remote_records.len() {
            let response = origin.collect("job", &seen).await.unwrap();
            seen.extend(response.outcome.map(|o| o.subtask_id));
        }
        started.elapsed().as_millis()
    };
    for stalling in [false, true] {
        let mut measured = [Vec::new(), Vec::new()];
        for _ in 0..3 {
            let (off, on) = tokio::join!(run(false, stalling), run(true, stalling));
            measured[0].push(off);
            measured[1].push(on);
        }
        println!(
            "EVALUATION stalling={stalling}: off={:?} ms, on={:?} ms",
            measured[0], measured[1]
        );
    }
}

// Phase 4: policies compared in a benchmark.

fn comparing() -> OffloadConfig {
    OffloadConfig {
        allow_policy_choice: true,
        ..OffloadConfig::default()
    }
}

fn with_policy(origin: &Origin, job_id: &str, policy: SchedulingPolicy) -> JobDescriptor {
    JobDescriptor {
        policy: Some(policy as i32),
        ..origin.describe(job_id)
    }
}

/// Run a job to its end and return its plan and the attempts it took.
async fn complete(descriptor: JobDescriptor, origin: &mut Origin) -> (JobPlan, Vec<AttemptReport>) {
    let plan = origin.plan(descriptor).await;
    origin.submit_parts(&plan).await;
    let outcomes = origin.collect_all(&plan).await;
    assert!(
        outcomes
            .iter()
            .all(|o| o.state() == SubtaskState::Completed)
    );
    let ack = origin.report(&plan.job_id, &[]).await;
    assert!(ack.accepted, "{}", ack.message);
    (plan, ack.attempts)
}

#[tokio::test]
async fn a_policy_can_be_chosen_only_if_the_master_allows_it() {
    let refusal = |mut origin: Origin, policy: i32| async move {
        let descriptor = JobDescriptor {
            policy: Some(policy),
            ..origin.describe("job")
        };
        origin.client.submit_job(descriptor).await.unwrap_err()
    };
    let round_robin = SchedulingPolicy::RoundRobin as i32;

    let master = Master::start().await;
    let refused = refusal(master.origin().await, round_robin).await;
    assert_eq!(refused.code(), Code::InvalidArgument);
    // Without a choice nothing changes.
    let mut origin = master.origin().await;
    assert_eq!(origin.plan(origin.describe("usual")).await.policy, None);

    let master = Master::start_with(comparing()).await;
    for unknown in [0, 99] {
        let refused = refusal(master.origin().await, unknown).await;
        assert_eq!(refused.code(), Code::InvalidArgument);
    }

    // Results without adaptation must not be recorded as adaptive.
    let switched_off = AdaptiveConfig {
        enabled: false,
        ..AdaptiveConfig::default()
    };
    let master = Master::start_adaptive(comparing(), switched_off).await;
    let adaptive = SchedulingPolicy::Adaptive as i32;
    let refused = refusal(master.origin().await, adaptive).await;
    assert_eq!(refused.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn each_policy_splits_the_job_its_own_way() {
    let master = Master::start_with(comparing()).await;
    let mut origin = master.origin().await;
    // One busy worker and one that is idle.
    let busy = master.worker("busy", Behaviour::Complete).await;
    let _idle = master.worker("idle", Behaviour::Complete).await;
    *busy.conditions.lock().unwrap() = Some((0.9, 1.0, 1000.0));

    let mut shares = HashMap::new();
    for policy in [
        SchedulingPolicy::Adaptive,
        SchedulingPolicy::AdaptiveCold,
        SchedulingPolicy::Static,
        SchedulingPolicy::LocalOnly,
        SchedulingPolicy::RoundRobin,
        SchedulingPolicy::LeastLoaded,
    ] {
        let job_id = policy.as_str_name();
        let (plan, attempts) = complete(with_policy(&origin, job_id, policy), &mut origin).await;
        assert_eq!(plan.policy, Some(policy as i32));
        let remote: u64 = plan.remote_records.iter().sum();
        assert_eq!(plan.local_records + remote, 300, "{job_id}");
        assert!(plan.planning_ms >= plan.decision_ms, "{job_id}");
        assert_eq!(attempts.len(), plan.remote_records.len());
        assert!(attempts.iter().all(|a| a.outcome == "completed"));

        let mut share = HashMap::from([("busy".to_string(), 0), ("idle".to_string(), 0)]);
        for (worker, records) in master.coordinator.table().allocation(job_id) {
            *share.get_mut(&worker).unwrap() += records;
        }
        shares.insert(job_id, (plan.local_records, share["busy"], share["idle"]));
    }
    let of = |policy: SchedulingPolicy| shares[policy.as_str_name()];

    assert_eq!(of(SchedulingPolicy::LocalOnly), (300, 0, 0));
    // Equal shares, up to one of the 64 chunks, however busy a worker is.
    let (local, busy, idle) = of(SchedulingPolicy::RoundRobin);
    assert!([local, busy, idle].iter().all(|n| (95..=105).contains(n)));
    // The busy worker is above everyone's final load; the others share equally.
    let (local, busy, idle) = of(SchedulingPolicy::LeastLoaded);
    assert_eq!(busy, 0);
    assert!(local.abs_diff(idle) <= 5, "{local} {idle}");
    // The cost-based split gives a busy worker less, but not by counting chunks.
    let (_, busy, idle) = of(SchedulingPolicy::Static);
    assert!(busy < idle);
}

#[tokio::test]
async fn round_robin_begins_with_another_participant_each_time() {
    let master = Master::start_with(comparing()).await;
    let mut origin = master.origin().await;
    let _a = master.worker("a", Behaviour::Complete).await;
    let _b = master.worker("b", Behaviour::Complete).await;
    let mut local = Vec::new();
    for job in 0..3 {
        let descriptor = JobDescriptor {
            records: 6_400,
            ..with_policy(&origin, &format!("job-{job}"), SchedulingPolicy::RoundRobin)
        };
        local.push(complete(descriptor, &mut origin).await.0.local_records);
    }
    assert_eq!(local, [2_200, 2_100, 2_100]);
}

#[tokio::test]
async fn only_jobs_of_the_adaptive_policy_teach_the_scheduler() {
    let master = Master::start_with(comparing()).await;
    let mut origin = master.origin().await;
    // Takes ten times as long as the scheduler expects.
    let slow = StubWorker {
        ms_per_record: Some(100.0),
        ..master.stub(Behaviour::Complete)
    };
    let port = master.serve(&slow).await;
    master.register("slow", WorkerKind::Real, port).await;

    let remote = |plan: &JobPlan| plan.remote_records.iter().sum::<u64>();
    let (first, _) = complete(
        with_policy(&origin, "before", SchedulingPolicy::AdaptiveCold),
        &mut origin,
    )
    .await;
    assert!(remote(&first) > 0);
    for (index, policy) in [
        SchedulingPolicy::Static,
        SchedulingPolicy::RoundRobin,
        SchedulingPolicy::LeastLoaded,
        SchedulingPolicy::AdaptiveCold,
    ]
    .into_iter()
    .enumerate()
    {
        complete(
            with_policy(&origin, &format!("other-{index}"), policy),
            &mut origin,
        )
        .await;
    }
    let (unaffected, _) = complete(
        with_policy(&origin, "first", SchedulingPolicy::Adaptive),
        &mut origin,
    )
    .await;
    assert!(remote(&unaffected).abs_diff(remote(&first)) <= 15);

    // Its own result counts.
    let taught = with_policy(&origin, "second", SchedulingPolicy::Adaptive);
    let taught = origin.plan(taught).await;
    assert!(remote(&taught) < remote(&first) * 2 / 3, "{taught:?}");
    // A cold start knows nothing of it.
    let cold = with_policy(&origin, "cold", SchedulingPolicy::AdaptiveCold);
    let cold = origin.plan(cold).await;
    assert!(remote(&cold).abs_diff(remote(&first)) <= 15);
}

#[tokio::test]
async fn failures_are_recovered_from_under_a_baseline_and_reported() {
    let master = Master::start_with(comparing()).await;
    let mut origin = master.origin().await;
    let _bad = master.worker("a-bad", Behaviour::ReportFailure).await;
    let _good = master.worker("b-good", Behaviour::Complete).await;

    let descriptor = with_policy(&origin, "job", SchedulingPolicy::RoundRobin);
    let (_, attempts) = complete(descriptor, &mut origin).await;
    let ended: HashSet<_> = attempts
        .iter()
        .map(|a| (a.worker_id.as_str(), a.outcome.as_str(), a.index))
        .collect();
    assert_eq!(
        ended,
        HashSet::from([
            ("a-bad", "execution_failed", 0),
            ("b-good", "completed", 0),
            ("b-good", "completed", 1),
        ])
    );
    for attempt in attempts {
        assert_eq!(
            attempt.execution_ms.is_some(),
            attempt.outcome == "completed"
        );
        assert!(attempt.turnaround_ms > 0.0);
        assert_eq!(attempt.expected_ms, 0.0, "a baseline expects nothing");
    }
}
