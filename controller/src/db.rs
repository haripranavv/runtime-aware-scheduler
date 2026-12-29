use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use scheduler_core::{
    NodeProfile, SchedulingObjectives, TaskKind, WorkerKind, Workload,
    scheduler::{FallbackReason, PredictionSource, WorkerCandidate, WorkerEstimate},
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use uuid::Uuid;

use crate::metrics::ControllerMetrics;

pub const PERSISTENCE_QUEUE_CAPACITY: usize = 512;

pub fn worker_kind_str(kind: WorkerKind) -> &'static str {
    match kind {
        WorkerKind::Simulated => "simulated",
        WorkerKind::Real => "real",
    }
}

pub fn task_kind_str(kind: TaskKind) -> &'static str {
    match kind {
        TaskKind::CpuBound => "cpu_bound",
        TaskKind::MemoryBound => "memory_bound",
        TaskKind::NetworkBound => "network_bound",
        TaskKind::GpuBound => "gpu_bound",
    }
}

pub fn prediction_source_str(source: PredictionSource) -> &'static str {
    match source {
        PredictionSource::Model => "onnx",
        PredictionSource::Heuristic => "heuristic",
        PredictionSource::HeuristicFallback => "heuristic_fallback",
    }
}

#[derive(Debug, Clone)]
pub struct DecisionRecordEvent {
    pub decision_uuid: Uuid,
    pub workload: Workload,
    pub submitted_at: DateTime<Utc>,
    pub decided_at: DateTime<Utc>,
    pub candidates: Vec<WorkerCandidate>,
    /// Estimates of the model or the heuristic, the selected worker first.
    pub predicted: Vec<WorkerEstimate>,
    /// The same after adaptation, in the same order, with the resulting scores.
    pub rankings: Vec<WorkerEstimate>,
    /// Why the first worker was selected.
    pub selection_reason: &'static str,
    pub prediction_source: PredictionSource,
    pub fallback_reason: Option<FallbackReason>,
    pub model_artifact_path: Option<String>,
    pub model_sha256: Option<String>,
    pub objectives: SchedulingObjectives,
    pub decision_latency_ms: f64,
}

#[derive(Debug, Clone)]
pub struct ExecutionCompletedEvent {
    pub requested_decision_uuid: Uuid,
    pub workload: Workload,
    pub submitted_at: DateTime<Utc>,
    pub worker_profile: NodeProfile,
    pub success: bool,
    pub reported_execution_time_ms: Option<f64>,
    pub estimated_energy_joules: Option<f64>,
    pub result_message: String,
    pub completed_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub enum PersistenceEvent {
    DecisionRecorded(Box<DecisionRecordEvent>),
    ExecutionCompleted(Box<ExecutionCompletedEvent>),
}

impl PersistenceEvent {
    fn event_type(&self) -> &'static str {
        match self {
            Self::DecisionRecorded(_) => "decision",
            Self::ExecutionCompleted(_) => "execution",
        }
    }
}

#[derive(Clone)]
pub struct PersistenceClient {
    sender: Option<mpsc::Sender<PersistenceEvent>>,
    metrics: Arc<ControllerMetrics>,
}

impl PersistenceClient {
    pub async fn from_env(metrics: Arc<ControllerMetrics>) -> Self {
        let database_url = match std::env::var("DATABASE_URL") {
            Ok(url) if !url.trim().is_empty() => url,
            _ => {
                eprintln!(
                    "DATABASE_URL is not set; PostgreSQL persistence is disabled (scheduling remains active)."
                );
                return Self {
                    sender: None,
                    metrics,
                };
            }
        };

        let pool = match PgPoolOptions::new()
            .max_connections(5)
            .acquire_timeout(Duration::from_secs(2))
            .connect(&database_url)
            .await
        {
            Ok(pool) => pool,
            Err(err) => {
                eprintln!(
                    "Failed to connect to PostgreSQL ({err}); continuing without persistence."
                );
                return Self {
                    sender: None,
                    metrics,
                };
            }
        };

        if let Err(err) = sqlx::migrate!("../migrations").run(&pool).await {
            eprintln!("PostgreSQL migration failed ({err}); continuing without persistence.");
            return Self {
                sender: None,
                metrics,
            };
        }

        println!("PostgreSQL persistence initialized and migrations verified.");
        Self::with_pool(pool, metrics)
    }

    pub fn with_pool(pool: PgPool, metrics: Arc<ControllerMetrics>) -> Self {
        let (tx, rx) = mpsc::channel::<PersistenceEvent>(PERSISTENCE_QUEUE_CAPACITY);
        let writer_metrics = Arc::clone(&metrics);
        tokio::spawn(async move {
            run_persistence_writer(pool, rx, writer_metrics).await;
        });

        Self {
            sender: Some(tx),
            metrics,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_channel(
        tx: Option<mpsc::Sender<PersistenceEvent>>,
        metrics: Arc<ControllerMetrics>,
    ) -> Self {
        Self {
            sender: tx,
            metrics,
        }
    }

    pub fn try_enqueue_decision(&self, event: DecisionRecordEvent) {
        let task_id = event.workload.task_id.clone();
        let decision_uuid = event.decision_uuid;
        let wrapped = PersistenceEvent::DecisionRecorded(Box::new(event));
        self.try_enqueue(wrapped, &task_id, decision_uuid);
    }

    pub fn try_enqueue_execution(&self, event: ExecutionCompletedEvent) {
        let task_id = event.workload.task_id.clone();
        let decision_uuid = event.requested_decision_uuid;
        let wrapped = PersistenceEvent::ExecutionCompleted(Box::new(event));
        self.try_enqueue(wrapped, &task_id, decision_uuid);
    }

    fn try_enqueue(&self, event: PersistenceEvent, task_id: &str, decision_uuid: Uuid) {
        let event_type = event.event_type();
        let Some(sender) = &self.sender else {
            self.metrics
                .record_persistence_dropped(event_type, "db_unavailable");
            return;
        };

        if let Err(err) = sender.try_send(event) {
            let reason = match err {
                TrySendError::Full(_) => "queue_full",
                TrySendError::Closed(_) => "db_unavailable",
            };
            self.metrics.record_persistence_dropped(event_type, reason);
            eprintln!(
                "Persistence event dropped: type={event_type} reason={reason} task_id={task_id} decision_uuid={decision_uuid}"
            );
        }
    }
}

async fn run_persistence_writer(
    pool: PgPool,
    mut rx: mpsc::Receiver<PersistenceEvent>,
    metrics: Arc<ControllerMetrics>,
) {
    while let Some(event) = rx.recv().await {
        match event {
            PersistenceEvent::DecisionRecorded(ev) => {
                if let Err(err) = persist_decision(&pool, &ev).await {
                    metrics.record_persistence_write_failure("decision");
                    eprintln!(
                        "PostgreSQL write failed for DecisionRecorded (task_id={}, decision_uuid={}): {err}",
                        ev.workload.task_id, ev.decision_uuid
                    );
                }
            }
            PersistenceEvent::ExecutionCompleted(ev) => {
                if let Err(err) = persist_execution(&pool, &ev).await {
                    metrics.record_persistence_write_failure("execution");
                    eprintln!(
                        "PostgreSQL write failed for ExecutionCompleted (task_id={}, requested_decision_uuid={}, worker_id={}): {err}",
                        ev.workload.task_id,
                        ev.requested_decision_uuid,
                        ev.worker_profile.worker_id
                    );
                }
            }
        }
    }
}

async fn upsert_worker<'e, E>(
    executor: E,
    profile: &NodeProfile,
    seen_at: DateTime<Utc>,
) -> Result<(), sqlx::Error>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    sqlx::query(
        r#"
        INSERT INTO workers (
            worker_id, worker_kind, cpu_cores, memory_mb, memory_bandwidth_gbps,
            has_gpu, gpu_memory_mb, gpu_compute_units, idle_power_watts, max_power_watts,
            base_latency_ms, base_bandwidth_mbps, first_seen_at, last_seen_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $13)
        ON CONFLICT (worker_id) DO UPDATE SET
            worker_kind = EXCLUDED.worker_kind,
            cpu_cores = EXCLUDED.cpu_cores,
            memory_mb = EXCLUDED.memory_mb,
            memory_bandwidth_gbps = EXCLUDED.memory_bandwidth_gbps,
            has_gpu = EXCLUDED.has_gpu,
            gpu_memory_mb = EXCLUDED.gpu_memory_mb,
            gpu_compute_units = EXCLUDED.gpu_compute_units,
            idle_power_watts = EXCLUDED.idle_power_watts,
            max_power_watts = EXCLUDED.max_power_watts,
            base_latency_ms = EXCLUDED.base_latency_ms,
            base_bandwidth_mbps = EXCLUDED.base_bandwidth_mbps,
            last_seen_at = EXCLUDED.last_seen_at
        "#,
    )
    .bind(&profile.worker_id)
    .bind(worker_kind_str(profile.worker_kind))
    .bind(profile.cpu_cores as i32)
    .bind(profile.memory_mb as i64)
    .bind(profile.memory_bandwidth_gbps)
    .bind(profile.has_gpu)
    .bind(profile.gpu_memory_mb as i64)
    .bind(profile.gpu_compute_units as i32)
    .bind(profile.idle_power_watts)
    .bind(profile.max_power_watts)
    .bind(profile.base_latency_ms)
    .bind(profile.base_bandwidth_mbps)
    .bind(seen_at)
    .execute(executor)
    .await?;

    Ok(())
}

async fn insert_task_if_missing<'e, E>(
    executor: E,
    workload: &Workload,
    submitted_at: DateTime<Utc>,
) -> Result<(), sqlx::Error>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    sqlx::query(
        r#"
        INSERT INTO tasks (
            task_id, task_kind, workload_size, memory_required_mb,
            memory_traffic_bytes, input_size_bytes, requires_gpu, submitted_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (task_id) DO NOTHING
        "#,
    )
    .bind(&workload.task_id)
    .bind(task_kind_str(workload.task_kind))
    .bind(workload.workload_size as i64)
    .bind(workload.memory_required_mb as i64)
    .bind(workload.memory_traffic_bytes as i64)
    .bind(workload.input_size_bytes as i64)
    .bind(workload.requires_gpu)
    .bind(submitted_at)
    .execute(executor)
    .await?;

    Ok(())
}

pub async fn persist_decision(
    pool: &PgPool,
    event: &DecisionRecordEvent,
) -> Result<(), sqlx::Error> {
    let selected = event.rankings.first().ok_or_else(|| {
        sqlx::Error::Protocol("Cannot persist decision with empty rankings".into())
    })?;
    let predicted_for = |worker_id: &str| {
        let mut predicted = event.predicted.iter();
        predicted
            .find(|p| p.worker_id == worker_id)
            .ok_or_else(|| sqlx::Error::Protocol(format!("No prediction for {worker_id}")))
    };
    let predicted = predicted_for(&selected.worker_id)?;

    let mut tx = pool.begin().await?;

    for candidate in &event.candidates {
        upsert_worker(&mut *tx, &candidate.profile, event.decided_at).await?;
    }

    insert_task_if_missing(&mut *tx, &event.workload, event.submitted_at).await?;

    sqlx::query(
        r#"
        INSERT INTO scheduling_decisions (
            decision_uuid, task_id, selected_worker_id, prediction_source, fallback_reason,
            model_artifact_path, model_sha256,
            predicted_execution_time_ms, predicted_energy_joules, predicted_network_overhead_ms,
            total_score, weight_execution_time, weight_energy, weight_network,
            decision_latency_ms, decided_at, selection_reason
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
        "#,
    )
    .bind(event.decision_uuid)
    .bind(&event.workload.task_id)
    .bind(&selected.worker_id)
    .bind(prediction_source_str(event.prediction_source))
    .bind(event.fallback_reason.map(|r| r.as_str()))
    .bind(event.model_artifact_path.as_deref())
    .bind(event.model_sha256.as_deref())
    .bind(predicted.execution_time_ms)
    .bind(predicted.energy_joules)
    .bind(predicted.network_overhead_ms)
    .bind(selected.total_score)
    .bind(event.objectives.execution_time_weight)
    .bind(event.objectives.energy_weight)
    .bind(event.objectives.network_weight)
    .bind(event.decision_latency_ms)
    .bind(event.decided_at)
    .bind(event.selection_reason)
    .execute(&mut *tx)
    .await?;

    for (idx, estimate) in event.rankings.iter().enumerate() {
        let predicted = predicted_for(&estimate.worker_id)?;
        sqlx::query(
            r#"
            INSERT INTO worker_estimates (
                decision_uuid, worker_id, rank_position, selected,
                predicted_execution_time_ms, predicted_energy_joules, predicted_network_overhead_ms,
                normalized_time, normalized_energy, normalized_network, total_score,
                adjusted_execution_time_ms, adjusted_energy_joules, adjusted_network_overhead_ms
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
            "#,
        )
        .bind(event.decision_uuid)
        .bind(&estimate.worker_id)
        .bind(idx as i32)
        .bind(idx == 0)
        .bind(predicted.execution_time_ms)
        .bind(predicted.energy_joules)
        .bind(predicted.network_overhead_ms)
        .bind(estimate.normalized_time)
        .bind(estimate.normalized_energy)
        .bind(estimate.normalized_network)
        .bind(estimate.total_score)
        .bind(estimate.execution_time_ms)
        .bind(estimate.energy_joules)
        .bind(estimate.network_overhead_ms)
        .execute(&mut *tx)
        .await?;
    }

    for candidate in &event.candidates {
        let t = &candidate.telemetry;
        sqlx::query(
            r#"
            INSERT INTO telemetry_snapshots (
                decision_uuid, worker_id, available,
                cpu_utilization, memory_utilization, memory_bandwidth_utilization, gpu_utilization,
                network_latency_ms, network_bandwidth_mbps, queue_length,
                estimated_power_watts, captured_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(event.decision_uuid)
        .bind(&t.worker_id)
        .bind(t.available)
        .bind(t.cpu_utilization)
        .bind(t.memory_utilization)
        .bind(t.memory_bandwidth_utilization)
        .bind(t.gpu_utilization)
        .bind(t.network_latency_ms)
        .bind(t.network_bandwidth_mbps)
        .bind(t.queue_length as i32)
        .bind(t.estimated_power_watts)
        .bind(event.decided_at)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(())
}

pub fn split_execution_duration(
    worker_kind: WorkerKind,
    reported_execution_time_ms: Option<f64>,
) -> (Option<f64>, Option<f64>) {
    match worker_kind {
        WorkerKind::Real => (reported_execution_time_ms, None),
        WorkerKind::Simulated => (None, reported_execution_time_ms),
    }
}

pub async fn persist_execution(
    pool: &PgPool,
    event: &ExecutionCompletedEvent,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;

    upsert_worker(&mut *tx, &event.worker_profile, event.completed_at).await?;
    insert_task_if_missing(&mut *tx, &event.workload, event.submitted_at).await?;

    let decision_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM scheduling_decisions WHERE decision_uuid = $1)",
    )
    .bind(event.requested_decision_uuid)
    .fetch_one(&mut *tx)
    .await?;

    let (decision_uuid, reconciliation_status) = if decision_exists {
        (Some(event.requested_decision_uuid), "linked")
    } else {
        eprintln!(
            "Reconciliation warning: missing scheduling_decision for requested_decision_uuid={} (task_id={})",
            event.requested_decision_uuid, event.workload.task_id
        );
        (None, "missing_decision")
    };

    let (actual_execution_time_ms, simulated_execution_time_ms) = split_execution_duration(
        event.worker_profile.worker_kind,
        event.reported_execution_time_ms,
    );

    sqlx::query(
        r#"
        INSERT INTO execution_records (
            task_id, requested_decision_uuid, decision_uuid, reconciliation_status,
            worker_id, worker_kind, success,
            actual_execution_time_ms, simulated_execution_time_ms,
            estimated_energy_joules, physically_measured_energy_joules,
            result_message, completed_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        "#,
    )
    .bind(&event.workload.task_id)
    .bind(event.requested_decision_uuid)
    .bind(decision_uuid)
    .bind(reconciliation_status)
    .bind(&event.worker_profile.worker_id)
    .bind(worker_kind_str(event.worker_profile.worker_kind))
    .bind(event.success)
    .bind(actual_execution_time_ms)
    .bind(simulated_execution_time_ms)
    .bind(event.estimated_energy_joules)
    .bind(None::<f64>)
    .bind(&event.result_message)
    .bind(event.completed_at)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use scheduler_core::NodeTelemetry;

    fn sample_profile(id: &str, kind: WorkerKind) -> NodeProfile {
        NodeProfile {
            worker_id: id.into(),
            worker_kind: kind,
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

    fn sample_workload(id: &str) -> Workload {
        Workload {
            task_id: id.into(),
            task_kind: TaskKind::CpuBound,
            workload_size: 1_000_000,
            memory_required_mb: 512,
            memory_traffic_bytes: 1_000_000,
            input_size_bytes: 4096,
            requires_gpu: false,
        }
    }

    /// SQLx refuses to run against a database whose recorded checksum differs, so
    /// a checksum that varies between checkouts silently disables persistence.
    #[test]
    fn migration_checksums_do_not_depend_on_the_checkout() {
        use sha2::{Digest, Sha384};

        // An applied migration is immutable: add a new file and a new entry here
        // instead of editing an existing one.
        const EXPECTED: [(i64, &str); 3] = [
            (
                1,
                "195ac4e006eb464906516f66936ad6efcac65f5a00658ad4192e17679b1d95ef329ca01d5beda6ba4bd38bbad1c90ca2",
            ),
            (
                2,
                "e4631ec6e0af138407827afa16900af404ddf021fe16575e42cfadfa1279e3cd45b855d54ed4e32525f7616bb0a373e6",
            ),
            (
                3,
                "366aecdb70cfa0885034b19ef28319149122e62a734556ff881e84c3f1a41e66010a349a9fb9d2cd4fb3123928fe6133",
            ),
        ];

        let migrator = sqlx::migrate!("../migrations");
        let actual: Vec<(i64, String)> = migrator
            .iter()
            .map(|m| {
                assert!(
                    !m.sql.contains('\r'),
                    "migration {} was checked out with CRLF line endings",
                    m.version
                );
                let hex = m.checksum.iter().map(|b| format!("{b:02x}")).collect();
                (m.version, hex)
            })
            .collect();
        assert_eq!(actual, EXPECTED.map(|(v, sum)| (v, sum.to_string())));

        // What the rule prevents: CRLF would yield a different checksum.
        let first = migrator.iter().next().unwrap();
        let crlf = Sha384::digest(first.sql.replace('\n', "\r\n").as_bytes());
        assert_ne!(crlf.as_slice(), first.checksum.as_ref());

        assert!(
            include_str!("../../.gitattributes")
                .lines()
                .any(|line| line.trim() == "migrations/*.sql text eol=lf"),
            ".gitattributes must pin migration line endings"
        );
    }

    #[test]
    fn execution_duration_separation_respects_worker_kind() {
        assert_eq!(
            split_execution_duration(WorkerKind::Real, Some(42.5)),
            (Some(42.5), None)
        );
        assert_eq!(
            split_execution_duration(WorkerKind::Simulated, Some(100.0)),
            (None, Some(100.0))
        );
        assert_eq!(
            split_execution_duration(WorkerKind::Real, None),
            (None, None)
        );
    }

    #[test]
    fn disabled_client_records_db_unavailable_drops_without_panicking() {
        let metrics = Arc::new(ControllerMetrics::new().unwrap());
        let client = PersistenceClient::with_channel(None, Arc::clone(&metrics));

        client.try_enqueue_execution(ExecutionCompletedEvent {
            requested_decision_uuid: Uuid::new_v4(),
            workload: sample_workload("task-drop-1"),
            submitted_at: Utc::now(),
            worker_profile: sample_profile("real-win-01", WorkerKind::Real),
            success: true,
            reported_execution_time_ms: Some(15.0),
            estimated_energy_joules: Some(1.0),
            result_message: "ok".into(),
            completed_at: Utc::now(),
        });

        let text = metrics.gather_prometheus_text().unwrap();
        assert!(text.contains("scheduler_controller_persistence_dropped_events_total"));
        assert!(text.contains("reason=\"db_unavailable\""));
    }

    #[test]
    fn queue_full_drops_without_blocking_and_records_metric() {
        let metrics = Arc::new(ControllerMetrics::new().unwrap());
        let (tx, _rx) = mpsc::channel::<PersistenceEvent>(1);
        let client = PersistenceClient::with_channel(Some(tx), Arc::clone(&metrics));

        let make_exec = |id: &str| ExecutionCompletedEvent {
            requested_decision_uuid: Uuid::new_v4(),
            workload: sample_workload(id),
            submitted_at: Utc::now(),
            worker_profile: sample_profile("sim-cpu-01", WorkerKind::Simulated),
            success: true,
            reported_execution_time_ms: Some(20.0),
            estimated_energy_joules: Some(2.0),
            result_message: "ok".into(),
            completed_at: Utc::now(),
        };

        client.try_enqueue_execution(make_exec("task-1"));
        client.try_enqueue_execution(make_exec("task-2"));

        let text = metrics.gather_prometheus_text().unwrap();
        assert!(text.contains("scheduler_controller_persistence_dropped_events_total"));
        assert!(text.contains("reason=\"queue_full\""));
    }

    #[tokio::test]
    #[ignore = "Requires running PostgreSQL instance via DATABASE_URL"]
    async fn live_postgres_migrations_decision_execution_and_reconciliation() {
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("Connect to PostgreSQL");
        sqlx::migrate!("../migrations")
            .run(&pool)
            .await
            .expect("Run migrations");

        let decision_uuid = Uuid::new_v4();
        let task_id = format!("pg-test-{}", decision_uuid);
        let workload = sample_workload(&task_id);
        let profile = sample_profile("real-win-01", WorkerKind::Real);
        let telemetry = NodeTelemetry {
            worker_id: "real-win-01".into(),
            available: true,
            cpu_utilization: 0.2,
            memory_utilization: 0.3,
            memory_bandwidth_utilization: 0.1,
            gpu_utilization: 0.0,
            network_latency_ms: 2.0,
            network_bandwidth_mbps: 1000.0,
            queue_length: 0,
            estimated_power_watts: 60.0,
        };

        let predicted = WorkerEstimate {
            worker_id: "real-win-01".into(),
            execution_time_ms: 25.0,
            energy_joules: 1.5,
            network_overhead_ms: 2.1,
            normalized_time: 0.0,
            normalized_energy: 0.0,
            normalized_network: 0.0,
            total_score: 0.0,
        };
        let adjusted = WorkerEstimate {
            execution_time_ms: 20.0,
            energy_joules: 1.2,
            network_overhead_ms: 7.5,
            ..predicted.clone()
        };
        let decision = DecisionRecordEvent {
            decision_uuid,
            workload: workload.clone(),
            submitted_at: Utc::now(),
            decided_at: Utc::now(),
            candidates: vec![WorkerCandidate {
                profile: profile.clone(),
                telemetry,
            }],
            predicted: vec![predicted],
            rankings: vec![adjusted],
            selection_reason: "kept_incumbent",
            prediction_source: PredictionSource::Model,
            fallback_reason: None,
            model_artifact_path: Some("models/artifacts/scheduler_mlp.onnx".into()),
            model_sha256: Some("testsha256".into()),
            objectives: SchedulingObjectives {
                execution_time_weight: 0.8,
                energy_weight: 0.1,
                network_weight: 0.1,
            },
            decision_latency_ms: 1.2,
        };

        persist_decision(&pool, &decision).await.unwrap();

        // Prediction and adjustment are kept apart, for one worker as for all.
        let stored: (f64, f64, f64, f64, String) = sqlx::query_as(
            r#"
            SELECT d.predicted_execution_time_ms, e.predicted_execution_time_ms,
                   e.adjusted_execution_time_ms, e.adjusted_network_overhead_ms,
                   d.selection_reason
            FROM scheduling_decisions d JOIN worker_estimates e USING (decision_uuid)
            WHERE d.decision_uuid = $1
            "#,
        )
        .bind(decision_uuid)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, (25.0, 25.0, 20.0, 7.5, "kept_incumbent".into()));

        // Every source a decision can have must be accepted by the schema.
        for (source, reason) in [
            (PredictionSource::Heuristic, None),
            (
                PredictionSource::HeuristicFallback,
                Some(FallbackReason::ModelUnavailable),
            ),
        ] {
            let decision_uuid = Uuid::new_v4();
            let decision = DecisionRecordEvent {
                decision_uuid,
                prediction_source: source,
                fallback_reason: reason,
                model_artifact_path: None,
                model_sha256: None,
                ..decision.clone()
            };
            persist_decision(&pool, &decision).await.unwrap();
            let stored: String = sqlx::query_scalar(
                "SELECT prediction_source FROM scheduling_decisions WHERE decision_uuid = $1",
            )
            .bind(decision_uuid)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(stored, prediction_source_str(source));
        }

        // Attempt 1 (linked)
        persist_execution(
            &pool,
            &ExecutionCompletedEvent {
                requested_decision_uuid: decision_uuid,
                workload: workload.clone(),
                submitted_at: Utc::now(),
                worker_profile: profile.clone(),
                success: false,
                reported_execution_time_ms: None,
                estimated_energy_joules: None,
                result_message: "attempt 1 failed".into(),
                completed_at: Utc::now(),
            },
        )
        .await
        .unwrap();

        // Attempt 2 (retry preserved)
        persist_execution(
            &pool,
            &ExecutionCompletedEvent {
                requested_decision_uuid: decision_uuid,
                workload: workload.clone(),
                submitted_at: Utc::now(),
                worker_profile: profile.clone(),
                success: true,
                reported_execution_time_ms: Some(18.4),
                estimated_energy_joules: Some(1.1),
                result_message: "attempt 2 succeeded".into(),
                completed_at: Utc::now(),
            },
        )
        .await
        .unwrap();

        // Missing-decision reconciliation test
        let missing_uuid = Uuid::new_v4();
        let orphan_task = sample_workload(&format!("pg-orphan-{}", missing_uuid));
        persist_execution(
            &pool,
            &ExecutionCompletedEvent {
                requested_decision_uuid: missing_uuid,
                workload: orphan_task.clone(),
                submitted_at: Utc::now(),
                worker_profile: profile,
                success: true,
                reported_execution_time_ms: Some(12.0),
                estimated_energy_joules: Some(0.8),
                result_message: "orphan reconciled".into(),
                completed_at: Utc::now(),
            },
        )
        .await
        .unwrap();

        let attempts: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM execution_records WHERE task_id = $1")
                .bind(&task_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(attempts, 2);

        let orphan_status: String = sqlx::query_scalar(
            "SELECT reconciliation_status FROM execution_records WHERE requested_decision_uuid = $1",
        )
        .bind(missing_uuid)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(orphan_status, "missing_decision");
    }
}
