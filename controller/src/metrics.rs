use std::net::SocketAddr;
use std::sync::Arc;

use prometheus::{
    CounterVec, Encoder, GaugeVec, HistogramOpts, HistogramVec, IntGauge, IntGaugeVec, Opts,
    Registry, TextEncoder,
};
use scheduler_core::{
    TaskKind,
    scheduler::{FallbackReason, PredictionSource, WorkerEstimate},
};

use crate::registry::{ProfileProvenance, ValueSource};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

pub const DEFAULT_CONTROLLER_METRICS_PORT: u16 = 9090;

pub fn task_kind_label(kind: TaskKind) -> &'static str {
    match kind {
        TaskKind::CpuBound => "cpu_bound",
        TaskKind::MemoryBound => "memory_bound",
        TaskKind::NetworkBound => "network_bound",
        TaskKind::GpuBound => "gpu_bound",
    }
}

pub fn prediction_source_label(source: PredictionSource) -> &'static str {
    match source {
        PredictionSource::Model => "onnx",
        PredictionSource::Heuristic => "heuristic",
        PredictionSource::HeuristicFallback => "heuristic_fallback",
    }
}

pub struct ControllerMetrics {
    registry: Registry,
    tasks_received_total: CounterVec,
    tasks_completed_total: CounterVec,
    scheduling_decisions_total: CounterVec,
    scheduling_decision_duration_seconds: HistogramVec,
    onnx_prediction_failures_total: CounterVec,
    heuristic_fallbacks_total: CounterVec,
    predicted_execution_duration_seconds: HistogramVec,
    predicted_energy_joules: HistogramVec,
    predicted_network_overhead_seconds: HistogramVec,
    persistence_dropped_events_total: CounterVec,
    persistence_write_failures_total: CounterVec,

    // Phase 1: dynamic worker registration and availability.
    worker_registrations_total: CounterVec,
    worker_registration_rejections_total: CounterVec,
    worker_heartbeats_total: CounterVec,
    worker_lease_expirations_total: CounterVec,
    worker_telemetry_submissions_total: CounterVec,
    registered_workers: IntGauge,
    live_workers: IntGauge,
    worker_profile_provenance: GaugeVec,

    // Tasks that were not dispatched. Kept apart from tasks_completed_total,
    // whose "failed" status covers dispatched executions only.
    tasks_deferred_total: CounterVec,
    deferred_tasks_resumed_total: CounterVec,
    deferred_tasks_pending: IntGaugeVec,
    tasks_rejected_total: CounterVec,

    // Phase 2: distributed offloading.
    jobs_planned_total: CounterVec,
    jobs_finished_total: CounterVec,
    jobs_active: IntGauge,
    subtask_assignments_total: CounterVec,
    subtask_attempt_failures_total: CounterVec,
    subtask_results_total: CounterVec,
    job_calls_refused_total: CounterVec,

    // Phase 3: adaptive scheduling.
    selections_total: CounterVec,
    prediction_ratio: HistogramVec,
    worker_effective_latency_ms: GaugeVec,
    worker_effective_bandwidth_mbps: GaugeVec,
    stragglers_total: CounterVec,
    backups_total: CounterVec,
    placement_reviews_total: CounterVec,
}

impl ControllerMetrics {
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        let tasks_received_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_tasks_received_total",
                "Total number of tasks received by the controller scheduler",
            ),
            &["task_kind"],
        )?;
        let tasks_completed_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_tasks_completed_total",
                "Total number of dispatched tasks completed or failed after worker response",
            ),
            &["task_kind", "worker_id", "status"],
        )?;
        let scheduling_decisions_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_scheduling_decisions_total",
                "Total number of scheduling decisions made by worker, task kind, and prediction source",
            ),
            &["worker_id", "task_kind", "prediction_source"],
        )?;
        let scheduling_decision_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "scheduler_controller_scheduling_decision_duration_seconds",
                "Scheduling decision latency in seconds",
            )
            .buckets(vec![
                0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0,
            ]),
            &["prediction_source"],
        )?;
        let onnx_prediction_failures_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_onnx_prediction_failures_total",
                "Total number of ONNX prediction failures or unavailable events",
            ),
            &["reason"],
        )?;
        let heuristic_fallbacks_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_heuristic_fallbacks_total",
                "Total number of scheduling rankings that fell back to heuristic estimation",
            ),
            &["reason"],
        )?;
        let predicted_execution_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "scheduler_controller_predicted_execution_duration_seconds",
                "Predicted execution duration in seconds for the selected worker",
            )
            .buckets(vec![
                0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 15.0, 60.0,
            ]),
            &["worker_id", "task_kind"],
        )?;
        let predicted_energy_joules = HistogramVec::new(
            HistogramOpts::new(
                "scheduler_controller_predicted_energy_joules",
                "Predicted energy consumption in Joules for the selected worker",
            )
            .buckets(vec![0.1, 0.5, 1.0, 5.0, 10.0, 50.0, 100.0, 500.0, 1000.0]),
            &["worker_id", "task_kind"],
        )?;
        let predicted_network_overhead_seconds = HistogramVec::new(
            HistogramOpts::new(
                "scheduler_controller_predicted_network_overhead_seconds",
                "Predicted network overhead in seconds for the selected worker",
            )
            .buckets(vec![
                0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0,
            ]),
            &["worker_id", "task_kind"],
        )?;
        let persistence_dropped_events_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_persistence_dropped_events_total",
                "Total number of persistence events dropped before PostgreSQL write",
            ),
            &["event_type", "reason"],
        )?;
        let persistence_write_failures_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_persistence_write_failures_total",
                "Total number of PostgreSQL persistence write failures",
            ),
            &["event_type"],
        )?;

        let worker_registrations_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_worker_registrations_total",
                "Total worker registrations accepted by the master control plane",
            ),
            &["worker_id", "outcome"],
        )?;
        let worker_registration_rejections_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_worker_registration_rejections_total",
                "Total worker registrations refused by the master control plane",
            ),
            &["reason"],
        )?;
        let worker_heartbeats_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_worker_heartbeats_total",
                "Total heartbeats received by the master, by validation result",
            ),
            &["worker_id", "result"],
        )?;
        let worker_lease_expirations_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_worker_lease_expirations_total",
                "Total worker heartbeat leases that lapsed without renewal",
            ),
            &["worker_id"],
        )?;
        let worker_telemetry_submissions_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_worker_telemetry_submissions_total",
                "Total telemetry samples pushed to the master, by validation result",
            ),
            &["worker_id", "result"],
        )?;
        let registered_workers = IntGauge::with_opts(Opts::new(
            "scheduler_controller_registered_workers",
            "Workers currently known to the master, including those whose lease lapsed",
        ))?;
        let live_workers = IntGauge::with_opts(Opts::new(
            "scheduler_controller_live_workers",
            "Workers currently holding a valid heartbeat lease",
        ))?;
        let worker_profile_provenance = GaugeVec::new(
            Opts::new(
                "scheduler_controller_worker_profile_provenance",
                "Provenance of each registered worker profile value group: 1 for the reported source, 0 otherwise. Distinguishes measured values from estimates and operator configuration",
            ),
            &["worker_id", "field", "source"],
        )?;

        let tasks_deferred_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_tasks_deferred_total",
                "Total tasks held back undispatched, by the reason first encountered; retries are not counted again",
            ),
            &["task_kind", "reason"],
        )?;
        let deferred_tasks_resumed_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_deferred_tasks_resumed_total",
                "Total deferred tasks later dispatched to a worker",
            ),
            &["task_kind"],
        )?;
        let deferred_tasks_pending = IntGaugeVec::new(
            Opts::new(
                "scheduler_controller_deferred_tasks_pending",
                "Deferred tasks currently waiting for a suitable worker",
            ),
            &["task_kind"],
        )?;
        let tasks_rejected_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_tasks_rejected_total",
                "Total malformed tasks refused without dispatch because no worker could ever run them",
            ),
            &["task_kind"],
        )?;

        let jobs_planned_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_jobs_planned_total",
                "Total jobs submitted by origin workers, by offloading decision and reason",
            ),
            &["decision", "reason"],
        )?;
        let jobs_finished_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_jobs_finished_total",
                "Total jobs that ended, as completed or failed",
            ),
            &["status"],
        )?;
        let jobs_active = IntGauge::with_opts(Opts::new(
            "scheduler_controller_jobs_active",
            "Jobs that have not completed or failed yet",
        ))?;
        let subtask_assignments_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_subtask_assignments_total",
                "Total subtask attempts assigned to each worker",
            ),
            &["worker_id"],
        )?;
        let subtask_attempt_failures_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_subtask_attempt_failures_total",
                "Total subtask attempts that ended without an accepted result",
            ),
            &["worker_id", "reason"],
        )?;
        let subtask_results_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_subtask_results_total",
                "Total subtask results delivered to the master, by verification result",
            ),
            &["worker_id", "result"],
        )?;
        let job_calls_refused_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_job_calls_refused_total",
                "Total JobService calls refused because the caller could not be authenticated",
            ),
            &["reason"],
        )?;

        let selections_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_selections_total",
                "Workers selected for tasks, by why the selected one was selected",
            ),
            &["reason"],
        )?;
        let prediction_ratio = HistogramVec::new(
            HistogramOpts::new(
                "scheduler_controller_prediction_ratio",
                "Reported execution time divided by the estimated one, before (predicted) and after (adjusted) feedback",
            )
            .buckets(vec![0.01, 0.1, 0.25, 0.5, 0.8, 1.25, 2.0, 4.0, 10.0, 100.0]),
            &["work", "estimate"],
        )?;
        let worker_effective_latency_ms = GaugeVec::new(
            Opts::new(
                "scheduler_controller_worker_effective_latency_ms",
                "One-way latency assumed for a worker: reported, or half the observed round trip if longer",
            ),
            &["worker_id"],
        )?;
        let worker_effective_bandwidth_mbps = GaugeVec::new(
            Opts::new(
                "scheduler_controller_worker_effective_bandwidth_mbps",
                "Bandwidth assumed for a worker: reported, or the observed throughput if lower",
            ),
            &["worker_id"],
        )?;
        let stragglers_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_stragglers_total",
                "Subtask attempts that took conspicuously long",
            ),
            &["worker_id"],
        )?;
        let backups_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_backups_total",
                "Backup attempts for stragglers, by what became of them",
            ),
            &["result"],
        )?;
        let placement_reviews_total = CounterVec::new(
            Opts::new(
                "scheduler_controller_placement_reviews_total",
                "Planned placements reviewed because conditions had deteriorated, by outcome",
            ),
            &["outcome"],
        )?;

        registry.register(Box::new(selections_total.clone()))?;
        registry.register(Box::new(prediction_ratio.clone()))?;
        registry.register(Box::new(worker_effective_latency_ms.clone()))?;
        registry.register(Box::new(worker_effective_bandwidth_mbps.clone()))?;
        registry.register(Box::new(stragglers_total.clone()))?;
        registry.register(Box::new(backups_total.clone()))?;
        registry.register(Box::new(placement_reviews_total.clone()))?;
        registry.register(Box::new(jobs_planned_total.clone()))?;
        registry.register(Box::new(jobs_finished_total.clone()))?;
        registry.register(Box::new(jobs_active.clone()))?;
        registry.register(Box::new(subtask_assignments_total.clone()))?;
        registry.register(Box::new(subtask_attempt_failures_total.clone()))?;
        registry.register(Box::new(subtask_results_total.clone()))?;
        registry.register(Box::new(job_calls_refused_total.clone()))?;
        registry.register(Box::new(tasks_received_total.clone()))?;
        registry.register(Box::new(tasks_completed_total.clone()))?;
        registry.register(Box::new(scheduling_decisions_total.clone()))?;
        registry.register(Box::new(scheduling_decision_duration_seconds.clone()))?;
        registry.register(Box::new(onnx_prediction_failures_total.clone()))?;
        registry.register(Box::new(heuristic_fallbacks_total.clone()))?;
        registry.register(Box::new(predicted_execution_duration_seconds.clone()))?;
        registry.register(Box::new(predicted_energy_joules.clone()))?;
        registry.register(Box::new(predicted_network_overhead_seconds.clone()))?;
        registry.register(Box::new(persistence_dropped_events_total.clone()))?;
        registry.register(Box::new(persistence_write_failures_total.clone()))?;
        registry.register(Box::new(worker_registrations_total.clone()))?;
        registry.register(Box::new(worker_registration_rejections_total.clone()))?;
        registry.register(Box::new(worker_heartbeats_total.clone()))?;
        registry.register(Box::new(worker_lease_expirations_total.clone()))?;
        registry.register(Box::new(worker_telemetry_submissions_total.clone()))?;
        registry.register(Box::new(registered_workers.clone()))?;
        registry.register(Box::new(live_workers.clone()))?;
        registry.register(Box::new(worker_profile_provenance.clone()))?;
        registry.register(Box::new(tasks_deferred_total.clone()))?;
        registry.register(Box::new(deferred_tasks_resumed_total.clone()))?;
        registry.register(Box::new(deferred_tasks_pending.clone()))?;
        registry.register(Box::new(tasks_rejected_total.clone()))?;

        Ok(Self {
            registry,
            tasks_received_total,
            tasks_completed_total,
            scheduling_decisions_total,
            scheduling_decision_duration_seconds,
            onnx_prediction_failures_total,
            heuristic_fallbacks_total,
            predicted_execution_duration_seconds,
            predicted_energy_joules,
            predicted_network_overhead_seconds,
            persistence_dropped_events_total,
            persistence_write_failures_total,
            worker_registrations_total,
            worker_registration_rejections_total,
            worker_heartbeats_total,
            worker_lease_expirations_total,
            worker_telemetry_submissions_total,
            registered_workers,
            live_workers,
            worker_profile_provenance,
            tasks_deferred_total,
            deferred_tasks_resumed_total,
            deferred_tasks_pending,
            tasks_rejected_total,
            jobs_planned_total,
            jobs_finished_total,
            jobs_active,
            subtask_assignments_total,
            subtask_attempt_failures_total,
            subtask_results_total,
            job_calls_refused_total,
            selections_total,
            prediction_ratio,
            worker_effective_latency_ms,
            worker_effective_bandwidth_mbps,
            stragglers_total,
            backups_total,
            placement_reviews_total,
        })
    }

    pub fn record_selection(&self, reason: &str) {
        self.selections_total.with_label_values(&[reason]).inc();
    }

    /// Compare a reported duration with an estimate. `work` is `task` or
    /// `subtask`; `estimate` is `predicted` or `adjusted`.
    pub fn record_prediction_ratio(
        &self,
        work: &str,
        estimate: &str,
        estimated_ms: f64,
        actual_ms: f64,
    ) {
        let ratio = actual_ms / estimated_ms;
        if estimated_ms > 0.0 && ratio.is_finite() {
            self.prediction_ratio
                .with_label_values(&[work, estimate])
                .observe(ratio);
        }
    }

    pub fn set_effective_link(&self, worker_id: &str, latency_ms: f64, bandwidth_mbps: f64) {
        self.worker_effective_latency_ms
            .with_label_values(&[worker_id])
            .set(latency_ms);
        self.worker_effective_bandwidth_mbps
            .with_label_values(&[worker_id])
            .set(bandwidth_mbps);
    }

    pub fn record_straggler(&self, worker_id: &str) {
        self.stragglers_total.with_label_values(&[worker_id]).inc();
    }

    pub fn record_backup(&self, result: &str) {
        self.backups_total.with_label_values(&[result]).inc();
    }

    pub fn record_placement_review(&self, outcome: &str) {
        self.placement_reviews_total
            .with_label_values(&[outcome])
            .inc();
    }

    pub fn record_job_planned(&self, offloaded: bool, reason: &str) {
        let decision = if offloaded { "offload" } else { "local" };
        self.jobs_planned_total
            .with_label_values(&[decision, reason])
            .inc();
    }

    pub fn record_job_finished(&self, success: bool) {
        let status = if success { "completed" } else { "failed" };
        self.jobs_finished_total.with_label_values(&[status]).inc();
    }

    pub fn set_active_jobs(&self, active: usize) {
        self.jobs_active.set(active as i64);
    }

    pub fn record_subtask_assigned(&self, worker_id: &str) {
        self.subtask_assignments_total
            .with_label_values(&[worker_id])
            .inc();
    }

    pub fn record_subtask_attempt_failed(&self, worker_id: &str, reason: &str) {
        self.subtask_attempt_failures_total
            .with_label_values(&[worker_id, reason])
            .inc();
    }

    pub fn record_subtask_result(&self, worker_id: &str, result: &str) {
        self.subtask_results_total
            .with_label_values(&[worker_id, result])
            .inc();
    }

    pub fn record_job_call_refused(&self, reason: &str) {
        self.job_calls_refused_total
            .with_label_values(&[reason])
            .inc();
    }

    pub fn record_task_deferred(&self, task_kind: TaskKind, reason: &str) {
        self.tasks_deferred_total
            .with_label_values(&[task_kind_label(task_kind), reason])
            .inc();
    }

    pub fn record_deferred_task_resumed(&self, task_kind: TaskKind) {
        self.deferred_tasks_resumed_total
            .with_label_values(&[task_kind_label(task_kind)])
            .inc();
    }

    pub fn set_deferred_pending(&self, task_kind: TaskKind, pending: usize) {
        self.deferred_tasks_pending
            .with_label_values(&[task_kind_label(task_kind)])
            .set(pending as i64);
    }

    pub fn record_task_rejected(&self, task_kind: TaskKind) {
        self.tasks_rejected_total
            .with_label_values(&[task_kind_label(task_kind)])
            .inc();
    }

    pub fn record_worker_registration(&self, worker_id: &str, outcome: &str) {
        self.worker_registrations_total
            .with_label_values(&[worker_id, outcome])
            .inc();
    }

    pub fn record_registration_rejected(&self, reason: &str) {
        self.worker_registration_rejections_total
            .with_label_values(&[reason])
            .inc();
    }

    pub fn record_heartbeat(&self, worker_id: &str, result: &str) {
        self.worker_heartbeats_total
            .with_label_values(&[worker_id, result])
            .inc();
    }

    pub fn record_lease_expiration(&self, worker_id: &str) {
        self.worker_lease_expirations_total
            .with_label_values(&[worker_id])
            .inc();
    }

    pub fn record_telemetry_submission(&self, worker_id: &str, result: &str) {
        self.worker_telemetry_submissions_total
            .with_label_values(&[worker_id, result])
            .inc();
    }

    pub fn set_registry_counts(&self, registered: usize, live: usize) {
        self.registered_workers.set(registered as i64);
        self.live_workers.set(live as i64);
    }

    /// Publish how each profile value group was obtained.
    ///
    /// Every source is written for each field so a re-registration that changes
    /// a value's provenance does not leave the previous one reading 1.
    pub fn set_profile_provenance(&self, worker_id: &str, provenance: &ProfileProvenance) {
        const SOURCES: [ValueSource; 4] = [
            ValueSource::Unspecified,
            ValueSource::Measured,
            ValueSource::Estimated,
            ValueSource::Configured,
        ];

        for (field, reported) in provenance.fields() {
            for source in SOURCES {
                let value = if source == reported { 1.0 } else { 0.0 };
                self.worker_profile_provenance
                    .with_label_values(&[worker_id, field, source.as_str()])
                    .set(value);
            }
        }
    }

    pub fn record_task_received(&self, task_kind: TaskKind) {
        self.tasks_received_total
            .with_label_values(&[task_kind_label(task_kind)])
            .inc();
    }

    pub fn record_scheduling_decision(
        &self,
        task_kind: TaskKind,
        selected: &WorkerEstimate,
        source: PredictionSource,
        fallback_reason: Option<FallbackReason>,
        decision_duration_seconds: f64,
    ) {
        let kind_lbl = task_kind_label(task_kind);
        let source_lbl = prediction_source_label(source);

        self.scheduling_decisions_total
            .with_label_values(&[selected.worker_id.as_str(), kind_lbl, source_lbl])
            .inc();
        self.scheduling_decision_duration_seconds
            .with_label_values(&[source_lbl])
            .observe(decision_duration_seconds.max(0.0));

        if let Some(reason) = fallback_reason {
            let reason_lbl = reason.as_str();
            self.onnx_prediction_failures_total
                .with_label_values(&[reason_lbl])
                .inc();
            self.heuristic_fallbacks_total
                .with_label_values(&[reason_lbl])
                .inc();
        }

        self.predicted_execution_duration_seconds
            .with_label_values(&[selected.worker_id.as_str(), kind_lbl])
            .observe((selected.execution_time_ms / 1000.0).max(0.0));
        self.predicted_energy_joules
            .with_label_values(&[selected.worker_id.as_str(), kind_lbl])
            .observe(selected.energy_joules.max(0.0));
        self.predicted_network_overhead_seconds
            .with_label_values(&[selected.worker_id.as_str(), kind_lbl])
            .observe((selected.network_overhead_ms / 1000.0).max(0.0));
    }

    pub fn record_task_completed(&self, task_kind: TaskKind, worker_id: &str, success: bool) {
        let status = if success { "success" } else { "failed" };
        self.tasks_completed_total
            .with_label_values(&[task_kind_label(task_kind), worker_id, status])
            .inc();
    }

    pub fn record_persistence_dropped(&self, event_type: &str, reason: &str) {
        self.persistence_dropped_events_total
            .with_label_values(&[event_type, reason])
            .inc();
    }

    pub fn record_persistence_write_failure(&self, event_type: &str) {
        self.persistence_write_failures_total
            .with_label_values(&[event_type])
            .inc();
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

pub async fn serve_metrics(metrics: Arc<ControllerMetrics>, addr: SocketAddr) {
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => {
            println!("Controller Prometheus metrics listening on http://{addr}/metrics");
            l
        }
        Err(err) => {
            eprintln!("Failed to bind controller metrics server on {addr}: {err}");
            return;
        }
    };

    loop {
        let (mut socket, _) = match listener.accept().await {
            Ok(conn) => conn,
            Err(err) => {
                eprintln!("Controller metrics accept error: {err}");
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
    fn controller_metrics_register_and_record_all_events() {
        let metrics = ControllerMetrics::new().expect("Metrics registry should initialize");
        metrics.record_task_received(TaskKind::CpuBound);

        let est = WorkerEstimate {
            worker_id: "real-win-01".into(),
            execution_time_ms: 42.5,
            energy_joules: 3.2,
            network_overhead_ms: 1.5,
            normalized_time: 0.0,
            normalized_energy: 0.0,
            normalized_network: 0.0,
            total_score: 0.0,
        };

        metrics.record_scheduling_decision(
            TaskKind::CpuBound,
            &est,
            PredictionSource::HeuristicFallback,
            Some(FallbackReason::InferenceError),
            0.002,
        );
        metrics.record_task_completed(TaskKind::CpuBound, "real-win-01", true);
        metrics.record_task_completed(TaskKind::GpuBound, "sim-gpu-01", false);

        let text = metrics
            .gather_prometheus_text()
            .expect("Prometheus text exposition should succeed");

        assert!(text.contains("scheduler_controller_tasks_received_total"));
        assert!(text.contains("scheduler_controller_tasks_completed_total"));
        assert!(text.contains("scheduler_controller_scheduling_decisions_total"));
        assert!(text.contains("scheduler_controller_scheduling_decision_duration_seconds"));
        assert!(text.contains("scheduler_controller_onnx_prediction_failures_total"));
        assert!(text.contains("scheduler_controller_heuristic_fallbacks_total"));
        assert!(text.contains("scheduler_controller_predicted_execution_duration_seconds"));
        assert!(text.contains("scheduler_controller_predicted_energy_joules"));
        assert!(text.contains("scheduler_controller_predicted_network_overhead_seconds"));
        assert!(!text.contains("task_id="));
    }

    #[test]
    fn controller_metrics_expose_registration_and_availability() {
        let metrics = ControllerMetrics::new().expect("Metrics registry should initialize");

        metrics.record_worker_registration("real-win-01", "new");
        metrics.record_worker_registration("real-win-02", "reregistered_endpoint_changed");
        metrics.record_registration_rejected("invalid_profile");
        metrics.record_heartbeat("real-win-01", "accepted");
        metrics.record_heartbeat("ghost", "unknown_worker");
        metrics.record_lease_expiration("real-win-02");
        metrics.record_telemetry_submission("real-win-01", "accepted");
        metrics.record_telemetry_submission("real-win-01", "invalid_token");
        metrics.set_registry_counts(2, 1);
        metrics.set_profile_provenance(
            "real-win-01",
            &ProfileProvenance {
                cpu_cores: ValueSource::Measured,
                memory_mb: ValueSource::Measured,
                memory_bandwidth_gbps: ValueSource::Estimated,
                power_watts: ValueSource::Estimated,
                gpu: ValueSource::Configured,
                network_baseline: ValueSource::Estimated,
            },
        );

        let text = metrics
            .gather_prometheus_text()
            .expect("Prometheus text exposition should succeed");

        assert!(text.contains("scheduler_controller_worker_registrations_total"));
        assert!(text.contains("scheduler_controller_worker_registration_rejections_total"));
        assert!(text.contains("scheduler_controller_worker_heartbeats_total"));
        assert!(text.contains("scheduler_controller_worker_lease_expirations_total"));
        assert!(text.contains("scheduler_controller_worker_telemetry_submissions_total"));
        assert!(text.contains("scheduler_controller_registered_workers 2"));
        assert!(text.contains("scheduler_controller_live_workers 1"));
        assert!(text.contains(r#"result="unknown_worker""#));
        assert!(text.contains(r#"result="invalid_token""#));

        // Provenance must assert the reported source and deny the others.
        assert!(text.contains(
            r#"scheduler_controller_worker_profile_provenance{field="cpu_cores",source="measured",worker_id="real-win-01"} 1"#
        ));
        assert!(text.contains(
            r#"scheduler_controller_worker_profile_provenance{field="power_watts",source="measured",worker_id="real-win-01"} 0"#
        ));
        assert!(text.contains(
            r#"scheduler_controller_worker_profile_provenance{field="power_watts",source="estimated",worker_id="real-win-01"} 1"#
        ));
    }

    #[test]
    fn provenance_is_rewritten_when_a_worker_reregisters() {
        let metrics = ControllerMetrics::new().unwrap();

        let mut provenance = ProfileProvenance {
            cpu_cores: ValueSource::Estimated,
            ..ProfileProvenance::default()
        };
        metrics.set_profile_provenance("w1", &provenance);

        provenance.cpu_cores = ValueSource::Measured;
        metrics.set_profile_provenance("w1", &provenance);

        let text = metrics.gather_prometheus_text().unwrap();
        assert!(text.contains(
            r#"scheduler_controller_worker_profile_provenance{field="cpu_cores",source="measured",worker_id="w1"} 1"#
        ));
        assert!(
            text.contains(
                r#"scheduler_controller_worker_profile_provenance{field="cpu_cores",source="estimated",worker_id="w1"} 0"#
            ),
            "a superseded provenance value must be cleared, not left reading 1"
        );
    }

    #[tokio::test]
    async fn controller_metrics_http_endpoint_serves_prometheus_text() {
        let metrics = Arc::new(ControllerMetrics::new().unwrap());
        metrics.record_task_received(TaskKind::NetworkBound);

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
        assert!(buf.contains("scheduler_controller_tasks_received_total"));
    }
}
