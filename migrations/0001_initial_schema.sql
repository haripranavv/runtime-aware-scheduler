CREATE TABLE IF NOT EXISTS workers (
    worker_id TEXT PRIMARY KEY,
    worker_kind TEXT NOT NULL CHECK (worker_kind IN ('simulated', 'real')),
    cpu_cores INTEGER NOT NULL CHECK (cpu_cores > 0),
    memory_mb BIGINT NOT NULL CHECK (memory_mb > 0),
    memory_bandwidth_gbps DOUBLE PRECISION NOT NULL CHECK (memory_bandwidth_gbps > 0),
    has_gpu BOOLEAN NOT NULL,
    gpu_memory_mb BIGINT NOT NULL CHECK (gpu_memory_mb >= 0),
    gpu_compute_units INTEGER NOT NULL CHECK (gpu_compute_units >= 0),
    idle_power_watts DOUBLE PRECISION NOT NULL CHECK (idle_power_watts >= 0),
    max_power_watts DOUBLE PRECISION NOT NULL CHECK (max_power_watts >= idle_power_watts),
    base_latency_ms DOUBLE PRECISION NOT NULL CHECK (base_latency_ms >= 0),
    base_bandwidth_mbps DOUBLE PRECISION NOT NULL CHECK (base_bandwidth_mbps >= 0),
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS tasks (
    task_id TEXT PRIMARY KEY,
    task_kind TEXT NOT NULL CHECK (task_kind IN ('cpu_bound', 'memory_bound', 'network_bound', 'gpu_bound')),
    workload_size BIGINT NOT NULL CHECK (workload_size > 0),
    memory_required_mb BIGINT NOT NULL CHECK (memory_required_mb >= 0),
    memory_traffic_bytes BIGINT NOT NULL CHECK (memory_traffic_bytes >= 0),
    input_size_bytes BIGINT NOT NULL CHECK (input_size_bytes >= 0),
    requires_gpu BOOLEAN NOT NULL,
    submitted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS scheduling_decisions (
    decision_uuid UUID PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
    selected_worker_id TEXT NOT NULL REFERENCES workers(worker_id),
    prediction_source TEXT NOT NULL CHECK (prediction_source IN ('onnx', 'heuristic_fallback')),
    fallback_reason TEXT NULL CHECK (fallback_reason IS NULL OR fallback_reason IN ('model_unavailable', 'inference_error', 'invalid_output')),
    model_artifact_path TEXT NULL,
    model_sha256 TEXT NULL,
    predicted_execution_time_ms DOUBLE PRECISION NOT NULL CHECK (predicted_execution_time_ms >= 0),
    predicted_energy_joules DOUBLE PRECISION NOT NULL CHECK (predicted_energy_joules >= 0),
    predicted_network_overhead_ms DOUBLE PRECISION NOT NULL CHECK (predicted_network_overhead_ms >= 0),
    total_score DOUBLE PRECISION NOT NULL,
    weight_execution_time DOUBLE PRECISION NOT NULL CHECK (weight_execution_time >= 0),
    weight_energy DOUBLE PRECISION NOT NULL CHECK (weight_energy >= 0),
    weight_network DOUBLE PRECISION NOT NULL CHECK (weight_network >= 0),
    decision_latency_ms DOUBLE PRECISION NOT NULL CHECK (decision_latency_ms >= 0),
    decided_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_prediction_source_fallback CHECK (
        (prediction_source = 'onnx' AND fallback_reason IS NULL)
        OR (prediction_source = 'heuristic_fallback' AND fallback_reason IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS worker_estimates (
    estimate_id BIGSERIAL PRIMARY KEY,
    decision_uuid UUID NOT NULL REFERENCES scheduling_decisions(decision_uuid) ON DELETE CASCADE,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id),
    rank_position INTEGER NOT NULL CHECK (rank_position >= 0),
    selected BOOLEAN NOT NULL,
    predicted_execution_time_ms DOUBLE PRECISION NOT NULL CHECK (predicted_execution_time_ms >= 0),
    predicted_energy_joules DOUBLE PRECISION NOT NULL CHECK (predicted_energy_joules >= 0),
    predicted_network_overhead_ms DOUBLE PRECISION NOT NULL CHECK (predicted_network_overhead_ms >= 0),
    normalized_time DOUBLE PRECISION NOT NULL,
    normalized_energy DOUBLE PRECISION NOT NULL,
    normalized_network DOUBLE PRECISION NOT NULL,
    total_score DOUBLE PRECISION NOT NULL,
    CONSTRAINT uq_worker_estimates_worker UNIQUE (decision_uuid, worker_id),
    CONSTRAINT uq_worker_estimates_rank UNIQUE (decision_uuid, rank_position)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_worker_estimates_one_selected_per_decision
    ON worker_estimates(decision_uuid)
    WHERE selected = TRUE;

CREATE TABLE IF NOT EXISTS telemetry_snapshots (
    snapshot_id BIGSERIAL PRIMARY KEY,
    decision_uuid UUID NOT NULL REFERENCES scheduling_decisions(decision_uuid) ON DELETE CASCADE,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id),
    available BOOLEAN NOT NULL,
    cpu_utilization DOUBLE PRECISION NOT NULL CHECK (cpu_utilization >= 0 AND cpu_utilization <= 1),
    memory_utilization DOUBLE PRECISION NOT NULL CHECK (memory_utilization >= 0 AND memory_utilization <= 1),
    memory_bandwidth_utilization DOUBLE PRECISION NOT NULL CHECK (memory_bandwidth_utilization >= 0 AND memory_bandwidth_utilization <= 1),
    gpu_utilization DOUBLE PRECISION NOT NULL CHECK (gpu_utilization >= 0 AND gpu_utilization <= 1),
    network_latency_ms DOUBLE PRECISION NOT NULL CHECK (network_latency_ms >= 0),
    network_bandwidth_mbps DOUBLE PRECISION NOT NULL CHECK (network_bandwidth_mbps >= 0),
    queue_length INTEGER NOT NULL CHECK (queue_length >= 0),
    estimated_power_watts DOUBLE PRECISION NOT NULL CHECK (estimated_power_watts >= 0),
    captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS execution_records (
    execution_id BIGSERIAL PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
    requested_decision_uuid UUID NOT NULL,
    decision_uuid UUID NULL REFERENCES scheduling_decisions(decision_uuid) ON DELETE SET NULL,
    reconciliation_status TEXT NOT NULL CHECK (reconciliation_status IN ('linked', 'missing_decision')),
    worker_id TEXT NOT NULL REFERENCES workers(worker_id),
    worker_kind TEXT NOT NULL CHECK (worker_kind IN ('simulated', 'real')),
    success BOOLEAN NOT NULL,
    actual_execution_time_ms DOUBLE PRECISION NULL CHECK (actual_execution_time_ms IS NULL OR actual_execution_time_ms >= 0),
    simulated_execution_time_ms DOUBLE PRECISION NULL CHECK (simulated_execution_time_ms IS NULL OR simulated_execution_time_ms >= 0),
    estimated_energy_joules DOUBLE PRECISION NULL CHECK (estimated_energy_joules IS NULL OR estimated_energy_joules >= 0),
    physically_measured_energy_joules DOUBLE PRECISION NULL CHECK (physically_measured_energy_joules IS NULL OR physically_measured_energy_joules >= 0),
    result_message TEXT NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_execution_reconciliation CHECK (
        (reconciliation_status = 'linked' AND decision_uuid = requested_decision_uuid)
        OR (reconciliation_status = 'missing_decision' AND decision_uuid IS NULL)
    ),
    CONSTRAINT chk_execution_duration_separation CHECK (
        (worker_kind = 'real' AND simulated_execution_time_ms IS NULL)
        OR (worker_kind = 'simulated' AND actual_execution_time_ms IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_tasks_submitted_at ON tasks(submitted_at DESC);
CREATE INDEX IF NOT EXISTS idx_decisions_task_id ON scheduling_decisions(task_id);
CREATE INDEX IF NOT EXISTS idx_decisions_worker_decided ON scheduling_decisions(selected_worker_id, decided_at DESC);
CREATE INDEX IF NOT EXISTS idx_telemetry_decision_uuid ON telemetry_snapshots(decision_uuid);
CREATE INDEX IF NOT EXISTS idx_executions_task_id ON execution_records(task_id);
CREATE INDEX IF NOT EXISTS idx_executions_requested_decision_uuid ON execution_records(requested_decision_uuid);
CREATE INDEX IF NOT EXISTS idx_executions_worker_completed ON execution_records(worker_id, completed_at DESC);
