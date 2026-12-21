pub mod worker {
    tonic::include_proto!("runtime.worker.v1");
}

mod simulator;

use std::{
    env,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use scheduler_core::{
    NodeProfile, NodeTelemetry, TaskKind, WorkerKind, Workload, scheduler::estimate_execution_time,
};
use simulator::SimulatedWorker;

use tonic::transport::Server;
use tonic::{Request, Response, Status};

use worker::worker_service_server::{WorkerService, WorkerServiceServer};

use worker::{
    RegisterWorkerRequest, RegisterWorkerResponse, TaskRequest, TaskResponse, TelemetryRequest,
    TelemetryResponse, TelemetrySnapshot, WorkerStatusRequest, WorkerStatusResponse,
};

struct WorkerState {
    profile: NodeProfile,
    simulator: SimulatedWorker,
    latest_telemetry: NodeTelemetry,
    available: bool,
    active_tasks: u32,
}

#[derive(Clone)]
struct WorkerGrpcService {
    state: Arc<Mutex<WorkerState>>,
}

#[tonic::async_trait]
impl WorkerService for WorkerGrpcService {
    async fn register_worker(
        &self,
        request: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        let request = request.into_inner();

        let state = self.state.lock().unwrap();

        let accepted = request.worker_id == state.profile.worker_id;

        Ok(Response::new(RegisterWorkerResponse {
            accepted,
            message: if accepted {
                "Worker registered successfully".into()
            } else {
                "Worker ID mismatch".into()
            },
        }))
    }

    async fn report_telemetry(
        &self,
        request: Request<TelemetryRequest>,
    ) -> Result<Response<TelemetryResponse>, Status> {
        let t = request.into_inner();

        let mut state = self.state.lock().unwrap();

        if t.worker_id != state.profile.worker_id {
            return Err(Status::not_found("Unknown worker"));
        }

        state.latest_telemetry = NodeTelemetry {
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

        Ok(Response::new(TelemetryResponse {
            accepted: true,
            message: "Telemetry updated".into(),
        }))
    }

    async fn execute_task(
        &self,
        request: Request<TaskRequest>,
    ) -> Result<Response<TaskResponse>, Status> {
        let task = request.into_inner();

        let (execution_time_ms, estimated_power_watts) = {
            let mut state = self.state.lock().unwrap();

            if !state.available {
                return Err(Status::unavailable("Worker unavailable"));
            }

            if task.requires_gpu && !state.profile.has_gpu {
                return Err(Status::failed_precondition("GPU required but unavailable"));
            }

            if task.memory_required_mb > state.profile.memory_mb {
                return Err(Status::resource_exhausted("Insufficient worker memory"));
            }

            let task_kind = match task.task_type.as_str() {
                "CpuBound" => TaskKind::CpuBound,
                "MemoryBound" => TaskKind::MemoryBound,
                "NetworkBound" => TaskKind::NetworkBound,
                "GpuBound" => TaskKind::GpuBound,
                _ => return Err(Status::invalid_argument("Unknown task type")),
            };

            let workload = Workload {
                task_id: task.task_id.clone(),
                task_kind,
                workload_size: task.workload_size,
                memory_required_mb: task.memory_required_mb,
                memory_traffic_bytes: task.memory_traffic_bytes,
                input_size_bytes: 0,
                requires_gpu: task.requires_gpu,
            };

            workload.validate().map_err(Status::invalid_argument)?;

            let execution_time_ms =
                estimate_execution_time(&state.profile, &state.latest_telemetry, &workload);

            let estimated_power_watts = state.latest_telemetry.estimated_power_watts;

            state.active_tasks += 1;

            (execution_time_ms, estimated_power_watts)
        };

        tokio::time::sleep(Duration::from_secs_f64(
            (execution_time_ms / 1000.0).max(0.001),
        ))
        .await;

        let estimated_energy_joules = estimated_power_watts * execution_time_ms / 1000.0;

        {
            let mut state = self.state.lock().unwrap();

            state.active_tasks = state.active_tasks.saturating_sub(1);

            let next_sample = state.simulator.sample();
            state.latest_telemetry = next_sample;
        }

        Ok(Response::new(TaskResponse {
            task_id: task.task_id,
            success: true,
            execution_time_ms,
            estimated_energy_joules,
            message: "Task executed successfully".into(),
        }))
    }

    async fn get_worker_status(
        &self,
        request: Request<WorkerStatusRequest>,
    ) -> Result<Response<WorkerStatusResponse>, Status> {
        let request = request.into_inner();

        let state = self.state.lock().unwrap();

        if request.worker_id != state.profile.worker_id {
            return Err(Status::not_found("Unknown worker"));
        }

        Ok(Response::new(WorkerStatusResponse {
            worker_id: state.profile.worker_id.clone(),
            available: state.available,
            active_tasks: state.active_tasks,
            status: if state.available {
                "ONLINE".into()
            } else {
                "OFFLINE".into()
            },
        }))
    }

    async fn get_telemetry(
        &self,
        request: Request<WorkerStatusRequest>,
    ) -> Result<Response<TelemetrySnapshot>, Status> {
        let request = request.into_inner();

        let state = self.state.lock().unwrap();

        if request.worker_id != state.profile.worker_id {
            return Err(Status::not_found("Unknown worker"));
        }

        let t = &state.latest_telemetry;

        Ok(Response::new(TelemetrySnapshot {
            worker_id: t.worker_id.clone(),
            available: t.available,
            cpu_utilization: t.cpu_utilization,
            memory_utilization: t.memory_utilization,
            memory_bandwidth_utilization: t.memory_bandwidth_utilization,
            gpu_utilization: t.gpu_utilization,
            network_latency_ms: t.network_latency_ms,
            network_bandwidth_mbps: t.network_bandwidth_mbps,
            queue_length: t.queue_length,
            estimated_power_watts: t.estimated_power_watts,
        }))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let worker_id = env::var("WORKER_ID").unwrap_or_else(|_| "sim-cpu-01".into());

    let port: u16 = env::var("WORKER_PORT")
        .unwrap_or_else(|_| "50051".into())
        .parse()?;

    let cpu_cores: u32 = env::var("WORKER_CPU_CORES")
        .unwrap_or_else(|_| "8".into())
        .parse()?;

    let memory_mb: u64 = env::var("WORKER_MEMORY_MB")
        .unwrap_or_else(|_| "16384".into())
        .parse()?;

    let has_gpu = env::var("WORKER_HAS_GPU")
        .unwrap_or_else(|_| "false".into())
        .parse::<bool>()?;

    let gpu_memory_mb: u64 = env::var("WORKER_GPU_MEMORY_MB")
        .unwrap_or_else(|_| "0".into())
        .parse()?;

    let profile = NodeProfile {
        worker_id: worker_id.clone(),
        worker_kind: WorkerKind::Simulated,
        cpu_cores,
        memory_mb,
        memory_bandwidth_gbps: 40.0,
        has_gpu,
        gpu_memory_mb,
        gpu_compute_units: if has_gpu { 40 } else { 0 },
        idle_power_watts: 35.0,
        max_power_watts: 120.0,
        base_latency_ms: 2.0,
        base_bandwidth_mbps: 1000.0,
    };

    profile.validate()?;

    let mut simulator = SimulatedWorker::new(profile.clone())?;
    let initial_telemetry = simulator.sample();

    let state = Arc::new(Mutex::new(WorkerState {
        profile,
        simulator,
        latest_telemetry: initial_telemetry,
        available: true,
        active_tasks: 0,
    }));

    // Periodically refresh worker telemetry.
    let telemetry_state = Arc::clone(&state);

    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));

        loop {
            interval.tick().await;

            if let Ok(mut state) = telemetry_state.lock() {
                let sample = state.simulator.sample();
                state.latest_telemetry = sample;
            }
        }
    });

    let service = WorkerGrpcService { state };

    let address: SocketAddr = format!("127.0.0.1:{port}").parse()?;

    println!("WORKER AGENT");
    println!("============");
    println!("Worker ID: {worker_id}");
    println!("CPU cores: {cpu_cores}");
    println!("Memory: {memory_mb} MB");
    println!("GPU: {has_gpu}");
    println!("Listening on: {address}");

    Server::builder()
        .add_service(WorkerServiceServer::new(service))
        .serve(address)
        .await?;

    Ok(())
}
