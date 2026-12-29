-- Phase 3. The predicted_* columns keep holding what the model or the heuristic
-- returned. The adjusted_* columns hold the same estimates after correction by
-- execution feedback and observed network conditions; scores and ranks are
-- derived from these. They are NULL for decisions made before Phase 3.
-- Adjusted energy is an estimate like predicted energy, never a measurement.
ALTER TABLE worker_estimates
    ADD COLUMN adjusted_execution_time_ms DOUBLE PRECISION NULL CHECK (adjusted_execution_time_ms >= 0),
    ADD COLUMN adjusted_energy_joules DOUBLE PRECISION NULL CHECK (adjusted_energy_joules >= 0),
    ADD COLUMN adjusted_network_overhead_ms DOUBLE PRECISION NULL CHECK (adjusted_network_overhead_ms >= 0);

-- Why the selected worker was selected, for example best_score or kept_incumbent.
ALTER TABLE scheduling_decisions
    ADD COLUMN selection_reason TEXT NULL;
