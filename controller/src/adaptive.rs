//! Run-time observations, shared by the scheduling loop and the offloading
//! coordinator.
//!
//! Holds the state of the policies in [`scheduler_core::adaptive`] and applies
//! them to rankings. The predictor always receives telemetry as reported; only
//! its estimates are corrected, and both versions are recorded.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use scheduler_core::adaptive::{
    ExecutionFeedback, LinkMonitor, ReplanPolicy, Selection, StickySelector, StragglerPolicy,
    SwitchPolicy, WorkClass,
};
use scheduler_core::offload::Link;
use scheduler_core::scheduler::{RankingOutcome, WorkerCandidate, WorkerEstimate, rescore};
use scheduler_core::{NodeTelemetry, SchedulingObjectives, Workload};

use crate::metrics::ControllerMetrics;

#[derive(Debug, Clone, Copy)]
pub struct AdaptiveConfig {
    /// Off, scheduling behaves as in Phase 2.
    pub enabled: bool,
    pub switch: SwitchPolicy,
    pub straggler: StragglerPolicy,
    pub replan: ReplanPolicy,
}

impl Default for AdaptiveConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            switch: SwitchPolicy::default(),
            straggler: StragglerPolicy::default(),
            replan: ReplanPolicy::default(),
        }
    }
}

impl AdaptiveConfig {
    /// Defaults, with any valid environment overrides applied.
    pub fn from_env() -> Self {
        fn number(key: &str, valid: impl Fn(f64) -> bool) -> Option<f64> {
            let raw = std::env::var(key).ok()?;
            let value = raw.trim().parse().ok().filter(|v: &f64| valid(*v));
            if value.is_none() {
                eprintln!("WARNING: ignoring invalid {key}='{raw}'");
            }
            value
        }

        let mut config = Self {
            enabled: !std::env::var("ADAPTIVE_SCHEDULING")
                .is_ok_and(|v| v.trim().eq_ignore_ascii_case("false")),
            ..Self::default()
        };
        if let Some(v) = number("SWITCH_MIN_IMPROVEMENT", |v| (0.0..1.0).contains(&v)) {
            config.switch.min_improvement = v;
        }
        if let Some(v) = number("STRAGGLER_FACTOR", |v| v.is_finite() && v >= 1.0) {
            config.straggler.factor = v;
        }
        config
    }
}

/// A ranking after adaptation. The first estimate is the selected worker.
#[derive(Debug)]
pub struct Choice {
    /// Corrected estimates, which the scores and the order are based on.
    pub outcome: RankingOutcome,
    /// What the model or the heuristic returned, in the same order.
    pub predicted: Vec<WorkerEstimate>,
    pub selection: Selection,
}

impl Choice {
    /// Pair adapted estimates with the predictions they were made from.
    pub fn new(
        predicted: &[WorkerEstimate],
        outcome: RankingOutcome,
        selection: Selection,
    ) -> Self {
        let in_order = outcome.estimates.iter().filter_map(|estimate| {
            let id = &estimate.worker_id;
            predicted.iter().find(|p| p.worker_id == *id).cloned()
        });
        Self {
            predicted: in_order.collect(),
            outcome,
            selection,
        }
    }
}

/// The state of one learner. A benchmark may give a job its own.
pub struct AdaptiveScheduler {
    pub config: AdaptiveConfig,
    metrics: Arc<ControllerMetrics>,
    feedback: Mutex<ExecutionFeedback>,
    links: Mutex<LinkMonitor>,
    selector: Mutex<StickySelector>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn reported_link(telemetry: &NodeTelemetry) -> Link {
    Link {
        latency_ms: telemetry.network_latency_ms,
        bandwidth_mbps: telemetry.network_bandwidth_mbps,
    }
}

impl std::fmt::Debug for AdaptiveScheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdaptiveScheduler")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl AdaptiveScheduler {
    /// A learner with the same thresholds that knows nothing yet, or, if not
    /// `enabled`, one that never adapts anything.
    pub fn separate(&self, enabled: bool) -> Self {
        let config = AdaptiveConfig {
            enabled,
            ..self.config
        };
        Self::new(config, Arc::clone(&self.metrics))
    }

    pub fn new(config: AdaptiveConfig, metrics: Arc<ControllerMetrics>) -> Self {
        Self {
            config,
            metrics,
            feedback: Mutex::default(),
            links: Mutex::default(),
            selector: Mutex::new(StickySelector::new(config.switch)),
        }
    }

    /// Record the round trip that reading `telemetry` took and return the
    /// worker's link: as reported, but never better than observed.
    pub fn observe_link(&self, telemetry: &NodeTelemetry, rtt_ms: f64) -> Link {
        let reported = reported_link(telemetry);
        let worker_id = &telemetry.worker_id;
        if !self.config.enabled {
            return Link {
                latency_ms: reported.latency_ms.max(rtt_ms / 2.0),
                ..reported
            };
        }
        let now = Instant::now();
        let mut links = lock(&self.links);
        links.observe_round_trip(worker_id, rtt_ms, now);
        let link = links.effective(worker_id, reported, now);
        self.metrics
            .set_effective_link(worker_id, link.latency_ms, link.bandwidth_mbps);
        link
    }

    pub fn observe_transfer(&self, worker_id: &str, bytes: usize, elapsed: Duration) {
        lock(&self.links).observe_transfer(worker_id, bytes, elapsed, Instant::now());
    }

    /// Compare a measured duration with its reference and learn from it.
    pub fn observe_execution(
        &self,
        worker_id: &str,
        class: WorkClass,
        reference_ms: f64,
        actual_ms: f64,
        cpu_utilization: f64,
    ) {
        lock(&self.feedback).observe(
            worker_id,
            class,
            reference_ms,
            actual_ms,
            cpu_utilization,
            Instant::now(),
        );
    }

    /// Correct `prior_ms`, the expected duration of offloaded work, by what was
    /// measured on this worker.
    pub fn predict_offloaded(
        &self,
        worker_id: &str,
        nominal_ms: f64,
        prior_ms: f64,
        cpu_utilization: f64,
    ) -> f64 {
        if !self.config.enabled {
            return prior_ms;
        }
        lock(&self.feedback).predict(
            worker_id,
            WorkClass::Offload,
            nominal_ms,
            prior_ms,
            cpu_utilization,
            Instant::now(),
        )
    }

    /// Correct the ranking of a task and select a worker for it.
    ///
    /// Energy is corrected by the same factor as time, being the product of time
    /// and an assumed power. Latency and transfer time are raised to what was
    /// observed on the link.
    pub fn choose(
        &self,
        candidates: &[WorkerCandidate],
        outcome: RankingOutcome,
        workload: &Workload,
        objectives: SchedulingObjectives,
    ) -> Choice {
        let predicted = outcome.estimates.clone();
        if !self.config.enabled {
            return Choice::new(&predicted, outcome, Selection::BestScore);
        }
        let now = Instant::now();
        let class = WorkClass::Task(workload.task_kind, outcome.source);
        let mut estimates = outcome.estimates;
        {
            let feedback = lock(&self.feedback);
            let links = lock(&self.links);
            let typical = feedback.typical_ratio(class, now);
            for estimate in &mut estimates {
                let id = &estimate.worker_id;
                let Some(candidate) = candidates.iter().find(|c| c.profile.worker_id == *id) else {
                    continue;
                };
                let telemetry = &candidate.telemetry;
                let reference = estimate.execution_time_ms;
                if reference > 0.0 {
                    estimate.execution_time_ms = feedback.predict(
                        id,
                        class,
                        reference,
                        reference * typical,
                        telemetry.cpu_utilization,
                        now,
                    );
                    estimate.energy_joules *= estimate.execution_time_ms / reference;
                }
                let reported = reported_link(telemetry);
                let actual = links.effective(id, reported, now);
                estimate.network_overhead_ms +=
                    added_cost_ms(reported, actual, workload.input_size_bytes as f64);
            }
        }
        let mut estimates = rescore(estimates, objectives);
        let selection =
            lock(&self.selector).select(workload.task_kind, &mut estimates, objectives, now);
        self.metrics.record_selection(selection.as_str());
        Choice::new(
            &predicted,
            RankingOutcome {
                estimates,
                source: outcome.source,
                fallback_reason: outcome.fallback_reason,
            },
            selection,
        )
    }

    /// A worker failed to answer: do not prefer it for having been used last.
    pub fn forget_selection(&self, worker_id: &str) {
        lock(&self.selector).forget(worker_id);
    }
}

/// How much longer sending `bytes` takes over `actual` than over `reported`.
pub fn added_cost_ms(reported: Link, actual: Link, bytes: f64) -> f64 {
    let transfer = |link: Link| {
        if link.bandwidth_mbps > 0.0 {
            link.transfer_ms(bytes)
        } else {
            0.0
        }
    };
    (actual.latency_ms - reported.latency_ms).max(0.0)
        + (transfer(actual) - transfer(reported)).max(0.0)
}
