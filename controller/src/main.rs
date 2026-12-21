pub mod worker {
    tonic::include_proto!("runtime.worker.v1");
}

use scheduler_core::{
    NodeProfile, NodeTelemetry, SchedulingObjectives, WorkerKind, Workload,
    scheduler::{WorkerCandidate, rank_workers},
};

use tokio::sync::mpsc;
use tonic::transport::Channel;

use worker::worker_service_client::WorkerServiceClient;
use worker::{TaskRequest, TaskResponse, TelemetrySnapshot, WorkerStatusRequest};

async fn collect_telemetry(
    worker_id: &str,
    port: u16,
) -> Result<TelemetrySnapshot, Box<dyn std::error::Error>> {
    let endpoint = format!("http://127.0.0.1:{port}");
    let channel = Channel::from_shared(endpoint)?.connect().await?;
    let mut client = WorkerServiceClient::new(channel);

    let telemetry = client
        .get_telemetry(WorkerStatusRequest {
            worker_id: worker_id.to_string(),
        })
        .await?
        .into_inner();

    Ok(telemetry)
}

async fn collect_candidates(
    worker_specs: &[(&str, u16, u32, u64, bool, u64)],
) -> Result<Vec<WorkerCandidate>, Box<dyn std::error::Error>> {
    let mut candidates = Vec::new();

    for &(worker_id, port, cpu_cores, memory_mb, has_gpu, gpu_memory_mb) in worker_specs {
        match collect_telemetry(worker_id, port).await {
            Ok(t) => {
                let profile = NodeProfile {
                    worker_id: worker_id.to_string(),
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
                    base_bandwidth_mbps: 1_000.0,
                };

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

                candidates.push(WorkerCandidate { profile, telemetry });
                println!("Collected telemetry: {worker_id}");
            }
            Err(error) => {
                eprintln!("Could not collect {worker_id}: {error}");
            }
        }
    }

    if candidates.is_empty() {
        return Err("No workers available".into());
    }

    Ok(candidates)
}

async fn dispatch_task(
    worker_id: &str,
    port: u16,
    task: Workload,
) -> Result<TaskResponse, Box<dyn std::error::Error>> {
    let endpoint = format!("http://127.0.0.1:{port}");
    let channel = Channel::from_shared(endpoint)?.connect().await?;
    let mut client = WorkerServiceClient::new(channel);

    let response = client
        .execute_task(TaskRequest {
            task_id: task.task_id,
            task_type: format!("{:?}", task.task_kind),
            workload_size: task.workload_size,
            memory_required_mb: task.memory_required_mb,
            requires_gpu: task.requires_gpu,
            memory_traffic_bytes: task.memory_traffic_bytes,
        })
        .await?
        .into_inner();

    println!("Task dispatched to worker: {worker_id}");

    Ok(response)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let worker_specs = [
        ("sim-cpu-01", 50051, 8_u32, 16_384_u64, false, 0_u64),
        ("sim-cpu-02", 50052, 16_u32, 32_768_u64, false, 0_u64),
        ("sim-gpu-01", 50053, 12_u32, 32_768_u64, true, 8_192_u64),
    ];

    let worker_ports = [
        ("sim-cpu-01", 50051),
        ("sim-cpu-02", 50052),
        ("sim-gpu-01", 50053),
    ];

    println!("RUNTIME-AWARE MULTI-OBJECTIVE SCHEDULER");
    println!("======================================");
    println!("Dynamic scheduling mode: ACTIVE");

    let (task_tx, mut task_rx) = mpsc::channel::<Workload>(32);

    // Simulated incoming workload producer.
    tokio::spawn(async move {
        let mut sequence: u64 = 1;

        loop {
            let (
                task_kind,
                workload_size,
                memory_required_mb,
                memory_traffic_bytes,
                input_size_bytes,
                requires_gpu,
            ) = match sequence % 4 {
                0 => (
                    scheduler_core::TaskKind::GpuBound,
                    2_000_000,
                    2048,
                    100_000_000,
                    4_000_000,
                    true,
                ),
                1 => (
                    scheduler_core::TaskKind::CpuBound,
                    1_000_000,
                    512,
                    1_000_000,
                    1_000_000,
                    false,
                ),
                2 => (
                    scheduler_core::TaskKind::MemoryBound,
                    3_000_000,
                    4096,
                    500_000_000,
                    2_000_000,
                    false,
                ),
                _ => (
                    scheduler_core::TaskKind::NetworkBound,
                    1_500_000,
                    1024,
                    2_000_000,
                    8_000_000,
                    false,
                ),
            };

            let workload = Workload {
                task_id: format!("dynamic-task-{sequence:04}"),
                task_kind,
                workload_size,
                memory_required_mb,
                memory_traffic_bytes,
                input_size_bytes,
                requires_gpu,
            };

            println!("\n[PRODUCER] New task arrived: {}", workload.task_id);

            if task_tx.send(workload).await.is_err() {
                break;
            }

            sequence += 1;

            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        }
    });

    let objectives = SchedulingObjectives {
        execution_time_weight: 0.8,
        energy_weight: 0.1,
        network_weight: 0.1,
    };

    // Continuous scheduling loop.
    while let Some(workload) = task_rx.recv().await {
        println!("\n======================================");
        println!("SCHEDULING TASK: {}", workload.task_id);
        println!("Task type: {:?}", workload.task_kind);
        println!("======================================");

        let candidates = match collect_candidates(&worker_specs).await {
            Ok(candidates) => candidates,
            Err(error) => {
                eprintln!("Telemetry collection failed: {error}");
                continue;
            }
        };

        let rankings =
            rank_workers(&candidates, &workload, objectives).map_err(std::io::Error::other)?;

        if rankings.is_empty() {
            println!("No feasible worker for this task.");
            continue;
        }

        println!("\nWORKER RANKINGS");

        for estimate in &rankings {
            println!(
                "{} | Time: {:.2} ms | Energy: {:.2} J | Network: {:.2} ms | Score: {:.4}",
                estimate.worker_id,
                estimate.execution_time_ms,
                estimate.energy_joules,
                estimate.network_overhead_ms,
                estimate.total_score
            );
        }

        let selected = &rankings[0];
        let selected_worker_id = selected.worker_id.clone();

        let selected_port = worker_ports
            .iter()
            .find(|(id, _)| *id == selected_worker_id)
            .map(|(_, port)| *port)
            .ok_or("Selected worker port not found")?;

        println!("\nSELECTED WORKER: {selected_worker_id}");

        match dispatch_task(&selected_worker_id, selected_port, workload).await {
            Ok(response) => {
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
                eprintln!("Task dispatch failed: {error}");
            }
        }
    }

    Ok(())
}
