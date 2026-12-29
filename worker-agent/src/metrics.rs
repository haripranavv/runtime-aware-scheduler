use std::net::SocketAddr;
use std::sync::Arc;

use prometheus::{
    CounterVec, Encoder, GaugeVec, HistogramOpts, HistogramVec, Opts, Registry, TextEncoder,
};
use scheduler_core::{NodeTelemetry, TaskKind, WorkerKind};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

pub fn worker_kind_label(kind: WorkerKind) -> &'static str {
    match kind {
        WorkerKind::Simulated => "simulated",
        WorkerKind::Real => "real",
    }
}

pub fn task_kind_label(kind: TaskKind) -> &'static str {
    match kind {
        TaskKind::CpuBound => "cpu_bound",
        TaskKind::MemoryBound => "memory_bound",
        TaskKind::NetworkBound => "network_bound",
        TaskKind::GpuBound => "gpu_bound",
    }
}

pub struct WorkerMetrics {
    registry: Registry,
    available: GaugeVec,
    cpu_utilization: GaugeVec,
    memory_utilization: GaugeVec,
    active_tasks: GaugeVec,
    queue_length: GaugeVec,
    executions_total: CounterVec,
    real_execution_duration_seconds: HistogramVec,
    estimated_energy_joules: HistogramVec,
}

impl WorkerMetrics {
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        let available = GaugeVec::new(
            Opts::new(
                "scheduler_worker_available",
                "Worker availability status (1 = available, 0 = unavailable)",
            ),
            &["worker_id", "worker_kind"],
        )?;
        let cpu_utilization = GaugeVec::new(
            Opts::new(
                "scheduler_worker_cpu_utilization",
                "Current worker CPU utilization ratio [0, 1]",
            ),
            &["worker_id", "worker_kind"],
        )?;
        let memory_utilization = GaugeVec::new(
            Opts::new(
                "scheduler_worker_memory_utilization",
                "Current worker memory utilization ratio [0, 1]",
            ),
            &["worker_id", "worker_kind"],
        )?;
        let active_tasks = GaugeVec::new(
            Opts::new(
                "scheduler_worker_active_tasks",
                "Number of tasks currently executing on this worker",
            ),
            &["worker_id", "worker_kind"],
        )?;
        let queue_length = GaugeVec::new(
            Opts::new(
                "scheduler_worker_queue_length",
                "Current worker queue length reported in telemetry",
            ),
            &["worker_id", "worker_kind"],
        )?;
        let executions_total = CounterVec::new(
            Opts::new(
                "scheduler_worker_executions_total",
                "Total number of task executions on this worker (simulated vs real)",
            ),
            &["worker_id", "worker_kind", "task_kind", "status"],
        )?;
        let real_execution_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "scheduler_worker_real_execution_duration_seconds",
                "Actual measured wall-clock execution duration in seconds for real workers",
            )
            .buckets(vec![
                0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0, 15.0,
            ]),
            &["worker_id", "task_kind"],
        )?;
        let estimated_energy_joules = HistogramVec::new(
            HistogramOpts::new(
                "scheduler_worker_estimated_energy_joules",
                "Power-telemetry-derived estimated energy consumption in Joules",
            )
            .buckets(vec![0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 50.0, 100.0, 500.0]),
            &["worker_id", "worker_kind", "task_kind"],
        )?;

        registry.register(Box::new(available.clone()))?;
        registry.register(Box::new(cpu_utilization.clone()))?;
        registry.register(Box::new(memory_utilization.clone()))?;
        registry.register(Box::new(active_tasks.clone()))?;
        registry.register(Box::new(queue_length.clone()))?;
        registry.register(Box::new(executions_total.clone()))?;
        registry.register(Box::new(real_execution_duration_seconds.clone()))?;
        registry.register(Box::new(estimated_energy_joules.clone()))?;

        Ok(Self {
            registry,
            available,
            cpu_utilization,
            memory_utilization,
            active_tasks,
            queue_length,
            executions_total,
            real_execution_duration_seconds,
            estimated_energy_joules,
        })
    }

    pub fn update_telemetry(
        &self,
        worker_kind: WorkerKind,
        telemetry: &NodeTelemetry,
        active_tasks_count: u32,
    ) {
        let kind_lbl = worker_kind_label(worker_kind);
        let id_lbl = telemetry.worker_id.as_str();

        self.available
            .with_label_values(&[id_lbl, kind_lbl])
            .set(if telemetry.available { 1.0 } else { 0.0 });
        self.cpu_utilization
            .with_label_values(&[id_lbl, kind_lbl])
            .set(telemetry.cpu_utilization);
        self.memory_utilization
            .with_label_values(&[id_lbl, kind_lbl])
            .set(telemetry.memory_utilization);
        self.active_tasks
            .with_label_values(&[id_lbl, kind_lbl])
            .set(f64::from(active_tasks_count));
        self.queue_length
            .with_label_values(&[id_lbl, kind_lbl])
            .set(f64::from(telemetry.queue_length));
    }

    /// There is no fresh telemetry, so the utilization gauges are left alone.
    pub fn mark_unavailable(&self, worker_kind: WorkerKind, worker_id: &str, active_tasks: u32) {
        let labels = [worker_id, worker_kind_label(worker_kind)];
        self.available.with_label_values(&labels).set(0.0);
        self.active_tasks
            .with_label_values(&labels)
            .set(f64::from(active_tasks));
    }

    pub fn record_execution(
        &self,
        worker_id: &str,
        worker_kind: WorkerKind,
        task_kind: TaskKind,
        execution_time_ms: f64,
        estimated_energy_joules: f64,
        success: bool,
    ) {
        let kind_lbl = worker_kind_label(worker_kind);
        let task_lbl = task_kind_label(task_kind);
        let status_lbl = if success { "success" } else { "failed" };

        self.executions_total
            .with_label_values(&[worker_id, kind_lbl, task_lbl, status_lbl])
            .inc();

        if success && worker_kind == WorkerKind::Real {
            self.real_execution_duration_seconds
                .with_label_values(&[worker_id, task_lbl])
                .observe((execution_time_ms / 1000.0).max(0.0));
        }

        if success {
            self.estimated_energy_joules
                .with_label_values(&[worker_id, kind_lbl, task_lbl])
                .observe(estimated_energy_joules.max(0.0));
        }
    }

    pub fn gather_prometheus_text(&self) -> Result<String, String> {
        let metric_families = self.registry.gather();
        let encoder = TextEncoder::new();
        let mut buffer = Vec::new();
        encoder
            .encode(&metric_families, &mut buffer)
            .map_err(|e| format!("Failed to encode Prometheus metrics: {e}"))?;
        String::from_utf8(buffer).map_err(|e| format!("Invalid UTF-8 in Prometheus output: {e}"))
    }
}

pub async fn serve_metrics(metrics: Arc<WorkerMetrics>, addr: SocketAddr) {
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => {
            println!("Worker Prometheus metrics listening on http://{addr}/metrics");
            l
        }
        Err(err) => {
            eprintln!("Failed to bind worker metrics server on {addr}: {err}");
            return;
        }
    };

    loop {
        let (mut socket, _) = match listener.accept().await {
            Ok(conn) => conn,
            Err(err) => {
                eprintln!("Worker metrics accept error: {err}");
                continue;
            }
        };

        let metrics = Arc::clone(&metrics);
        tokio::spawn(async move {
            let mut buf = [0_u8; 1024];
            let n = match socket.read(&mut buf).await {
                Ok(n) if n > 0 => n,
                _ => return,
            };
            let request = String::from_utf8_lossy(&buf[..n]);
            let first_line = request.lines().next().unwrap_or("");

            let (status, content_type, body) = if first_line.starts_with("GET /metrics") {
                match metrics.gather_prometheus_text() {
                    Ok(text) => ("200 OK", "text/plain; version=0.0.4; charset=utf-8", text),
                    Err(err) => (
                        "500 Internal Server Error",
                        "text/plain; charset=utf-8",
                        err,
                    ),
                }
            } else if first_line.starts_with("GET /health") {
                ("200 OK", "text/plain; charset=utf-8", "OK\n".to_string())
            } else {
                (
                    "404 Not Found",
                    "text/plain; charset=utf-8",
                    "Not Found\n".to_string(),
                )
            };

            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    #[test]
    fn worker_metrics_register_and_distinguish_real_vs_simulated() {
        let metrics = WorkerMetrics::new().expect("WorkerMetrics should initialize");
        let telemetry = NodeTelemetry {
            worker_id: "real-win-01".into(),
            available: true,
            cpu_utilization: 0.35,
            memory_utilization: 0.50,
            memory_bandwidth_utilization: 0.2,
            gpu_utilization: 0.0,
            network_latency_ms: 2.0,
            network_bandwidth_mbps: 900.0,
            queue_length: 1,
            estimated_power_watts: 70.0,
        };

        metrics.update_telemetry(WorkerKind::Real, &telemetry, 1);
        metrics.record_execution(
            "real-win-01",
            WorkerKind::Real,
            TaskKind::CpuBound,
            25.0,
            1.75,
            true,
        );
        metrics.record_execution(
            "sim-cpu-01",
            WorkerKind::Simulated,
            TaskKind::CpuBound,
            100.0,
            5.0,
            true,
        );

        let text = metrics.gather_prometheus_text().unwrap();
        assert!(text.contains("scheduler_worker_available"));
        assert!(text.contains("scheduler_worker_cpu_utilization"));
        assert!(text.contains("scheduler_worker_memory_utilization"));
        assert!(text.contains("scheduler_worker_active_tasks"));
        assert!(text.contains("scheduler_worker_queue_length"));
        assert!(text.contains("scheduler_worker_executions_total"));
        assert!(text.contains("scheduler_worker_real_execution_duration_seconds"));
        assert!(text.contains("scheduler_worker_estimated_energy_joules"));
        assert!(text.contains("worker_kind=\"real\""));
        assert!(text.contains("worker_kind=\"simulated\""));
        assert!(!text.contains("task_id="));
    }

    #[tokio::test]
    async fn worker_metrics_http_endpoint_serves_prometheus_text() {
        let metrics = Arc::new(WorkerMetrics::new().unwrap());
        metrics.record_execution(
            "real-win-01",
            WorkerKind::Real,
            TaskKind::CpuBound,
            15.0,
            1.0,
            true,
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let server_metrics = Arc::clone(&metrics);
        tokio::spawn(async move {
            serve_metrics(server_metrics, addr).await;
        });

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();

        let mut buf = String::new();
        stream.read_to_string(&mut buf).await.unwrap();

        assert!(buf.starts_with("HTTP/1.1 200 OK"));
        assert!(buf.contains("scheduler_worker_executions_total"));
    }
}
