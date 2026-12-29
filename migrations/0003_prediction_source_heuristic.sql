-- The heuristic is now the default predictor and no longer only a substitute for
-- the model. 'heuristic' marks decisions for which it was configured;
-- 'heuristic_fallback' still means that the model was requested but not usable.
ALTER TABLE scheduling_decisions
    DROP CONSTRAINT scheduling_decisions_prediction_source_check,
    DROP CONSTRAINT chk_prediction_source_fallback,
    ADD CONSTRAINT scheduling_decisions_prediction_source_check
        CHECK (prediction_source IN ('onnx', 'heuristic', 'heuristic_fallback')),
    ADD CONSTRAINT chk_prediction_source_fallback CHECK (
        (prediction_source IN ('onnx', 'heuristic') AND fallback_reason IS NULL)
        OR (prediction_source = 'heuristic_fallback' AND fallback_reason IS NOT NULL)
    );
