//! Policies that adapt scheduling to what is observed at run time.
//!
//! Nothing here touches the predictor: the ONNX model and the heuristic receive
//! the telemetry exactly as reported. What was learned is applied to their
//! *output*. All state is passed the current time, so every rule can be tested
//! without waiting.
//!
//! Execution times are measured. Energy is not: it is an estimate derived from
//! assumed power, before and after any correction made here.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::offload::Link;
use crate::scheduler::{PredictionSource, WorkerEstimate};
use crate::{SchedulingObjectives, TaskKind};

fn positive(value: f64) -> bool {
    value.is_finite() && value > 0.0
}

// ---------------------------------------------------------------------------
// Execution feedback
// ---------------------------------------------------------------------------

/// Work whose predictions err in a comparable way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkClass {
    /// A task of the controller's own loop. The model and the heuristic err
    /// differently, so what was learned about one says nothing about the other.
    Task(TaskKind, PredictionSource),
    /// A part of an offloaded job.
    Offload,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FeedbackPolicy {
    /// Weight of a new observation against the earlier ones.
    pub smoothing: f64,
    /// Largest factor by which one observation may differ from what is known
    /// before it is cut off, so that a single outlier cannot take over.
    pub max_step: f64,
    /// Largest factor by which feedback may move an estimate away from its prior.
    pub max_correction: f64,
    /// Feedback loses its weight linearly over this time. A worker that was slow
    /// once is therefore tried again eventually.
    pub max_age: Duration,
}

impl Default for FeedbackPolicy {
    fn default() -> Self {
        Self {
            smoothing: 0.3,
            max_step: 4.0,
            max_correction: 8.0,
            max_age: Duration::from_secs(300),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Learned {
    /// Logarithm of actual over reference duration.
    log_ratio: f64,
    samples: u32,
    /// CPU utilization the worker reported when the work was assigned.
    cpu_utilization: f64,
    at: Instant,
}

/// Learns how long work really takes on each worker, relative to a reference.
#[derive(Debug, Default)]
pub struct ExecutionFeedback {
    policy: FeedbackPolicy,
    learned: HashMap<(String, WorkClass), Learned>,
}

impl ExecutionFeedback {
    pub fn new(policy: FeedbackPolicy) -> Self {
        Self {
            policy,
            learned: HashMap::new(),
        }
    }

    /// Record a measured duration. Returns the ratio now assumed for the worker,
    /// or `None` if the observation is unusable.
    pub fn observe(
        &mut self,
        worker_id: &str,
        class: WorkClass,
        reference_ms: f64,
        actual_ms: f64,
        cpu_utilization: f64,
        now: Instant,
    ) -> Option<f64> {
        if !positive(reference_ms) || !positive(actual_ms) {
            return None;
        }
        let observed = (actual_ms / reference_ms).ln();
        let limit = self.policy.max_step.ln();
        let max_age = self.policy.max_age;
        let entry = self
            .learned
            .entry((worker_id.to_string(), class))
            .and_modify(|known| {
                if now.saturating_duration_since(known.at) > max_age {
                    known.log_ratio = observed;
                    known.samples = 0;
                } else {
                    let step = (observed - known.log_ratio).clamp(-limit, limit);
                    known.log_ratio += self.policy.smoothing * step;
                }
            })
            .or_insert(Learned {
                log_ratio: observed,
                samples: 0,
                cpu_utilization,
                at: now,
            });
        entry.samples = entry.samples.saturating_add(1);
        entry.cpu_utilization = cpu_utilization;
        entry.at = now;
        Some(entry.log_ratio.exp())
    }

    fn freshness(&self, learned: &Learned, now: Instant) -> f64 {
        let age = now.saturating_duration_since(learned.at).as_secs_f64();
        (1.0 - age / self.policy.max_age.as_secs_f64()).clamp(0.0, 1.0)
    }

    /// The ratio typical for all workers with recent feedback on `class`, or 1.
    ///
    /// Workers without feedback are assumed to be typical. Leaving them
    /// uncorrected would make them look far better or worse than the others
    /// whenever the predictor is off by a factor that affects everyone.
    pub fn typical_ratio(&self, class: WorkClass, now: Instant) -> f64 {
        let (sum, weight) = self
            .learned
            .iter()
            .filter(|((_, c), _)| *c == class)
            .map(|(_, learned)| (learned.log_ratio, self.freshness(learned, now)))
            .fold((0.0, 0.0), |(sum, weight), (ratio, w)| {
                (sum + w * ratio, weight + w)
            });
        if weight > 0.0 {
            (sum / weight).exp()
        } else {
            1.0
        }
    }

    /// Correct `prior_ms`, an estimate made without this worker's feedback.
    ///
    /// The correction counts for more with every sample, for less as the feedback
    /// ages, and for less the more the load differs from when it was gathered:
    /// the prior knows the current load, the feedback does not.
    pub fn predict(
        &self,
        worker_id: &str,
        class: WorkClass,
        reference_ms: f64,
        prior_ms: f64,
        cpu_utilization: f64,
        now: Instant,
    ) -> f64 {
        let Some(learned) = self.learned.get(&(worker_id.to_string(), class)) else {
            return prior_ms;
        };
        if !positive(reference_ms) || !positive(prior_ms) {
            return prior_ms;
        }
        let samples = f64::from(learned.samples);
        let same_load = (1.0 - (cpu_utilization - learned.cpu_utilization).abs()).clamp(0.0, 1.0);
        let weight = samples / (samples + 1.0) * self.freshness(learned, now) * same_load;

        let limit = self.policy.max_correction.ln();
        let correction = learned.log_ratio - (prior_ms / reference_ms).ln();
        prior_ms * (weight * correction.clamp(-limit, limit)).exp()
    }
}

// ---------------------------------------------------------------------------
// Network conditions
// ---------------------------------------------------------------------------

/// Transfers below this size say more about latency than about bandwidth.
const MIN_TRANSFER_BYTES: usize = 256 * 1024;
const LINK_SMOOTHING: f64 = 0.5;
/// Observations of a link are forgotten after this time.
pub const LINK_MAX_AGE: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy)]
struct Smoothed {
    value: f64,
    at: Instant,
}

impl Smoothed {
    fn update(slot: &mut Option<Self>, value: f64, now: Instant) {
        let value = match Self::current(slot, now) {
            Some(known) => known + LINK_SMOOTHING * (value - known),
            None => value,
        };
        *slot = Some(Self { value, at: now });
    }

    fn current(slot: &Option<Self>, now: Instant) -> Option<f64> {
        slot.filter(|s| now.saturating_duration_since(s.at) <= LINK_MAX_AGE)
            .map(|s| s.value)
    }
}

#[derive(Debug, Default)]
struct ObservedLink {
    rtt_ms: Option<Smoothed>,
    /// Inverse throughput. Unlike throughput it can be averaged: a transfer too
    /// quick to be timed counts as 0 instead of as an enormous number.
    ms_per_megabit: Option<Smoothed>,
}

/// What the master has observed of its links to the workers.
#[derive(Debug, Default)]
pub struct LinkMonitor {
    links: HashMap<String, ObservedLink>,
}

impl LinkMonitor {
    /// Record the round trip of a small message.
    pub fn observe_round_trip(&mut self, worker_id: &str, rtt_ms: f64, now: Instant) {
        if rtt_ms.is_finite() && rtt_ms >= 0.0 {
            let link = self.links.entry(worker_id.to_string()).or_default();
            Smoothed::update(&mut link.rtt_ms, rtt_ms, now);
        }
    }

    /// Record how long it took until the worker confirmed `bytes` of payload.
    /// The round trip is part of that, but is latency and not bandwidth.
    pub fn observe_transfer(
        &mut self,
        worker_id: &str,
        bytes: usize,
        elapsed: Duration,
        now: Instant,
    ) {
        if bytes >= MIN_TRANSFER_BYTES {
            let link = self.links.entry(worker_id.to_string()).or_default();
            let rtt_ms = Smoothed::current(&link.rtt_ms, now).unwrap_or(0.0);
            let sending_ms = (elapsed.as_secs_f64() * 1000.0 - rtt_ms).max(0.0);
            let megabits = bytes as f64 * 8.0 / 1e6;
            Smoothed::update(&mut link.ms_per_megabit, sending_ms / megabits, now);
        }
    }

    /// The link as reported by the worker, but never better than observed.
    /// Workers report assumed values, which know nothing of the real network.
    pub fn effective(&self, worker_id: &str, reported: Link, now: Instant) -> Link {
        let Some(link) = self.links.get(worker_id) else {
            return reported;
        };
        Link {
            latency_ms: Smoothed::current(&link.rtt_ms, now)
                .map_or(reported.latency_ms, |ms| reported.latency_ms.max(ms / 2.0)),
            bandwidth_mbps: Smoothed::current(&link.ms_per_megabit, now)
                .filter(|ms| *ms > 0.0)
                .map_or(reported.bandwidth_mbps, |ms| {
                    reported.bandwidth_mbps.min(1000.0 / ms)
                }),
        }
    }
}

// ---------------------------------------------------------------------------
// Stable selection
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SwitchPolicy {
    /// Weighted relative improvement another worker must promise.
    pub min_improvement: f64,
    /// A worker not selected for this long has no precedence any more.
    pub incumbent_ttl: Duration,
}

impl Default for SwitchPolicy {
    fn default() -> Self {
        Self {
            min_improvement: 0.10,
            incumbent_ttl: Duration::from_secs(30),
        }
    }
}

/// Why the first worker of a ranking is the selected one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Selection {
    /// It has the best score and there was nothing to weigh against it.
    BestScore,
    /// Another worker scored better, but not by enough to switch.
    KeptIncumbent,
    /// It replaces the previous selection, being better by the required margin.
    Switched,
}

impl Selection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BestScore => "best_score",
            Self::KeptIncumbent => "kept_incumbent",
            Self::Switched => "switched",
        }
    }
}

/// Weighted relative improvement of `to` over `from`, under the scheduler's own
/// weights and in the form [`crate::offload::decide`] uses.
///
/// Scores cannot serve here. They are normalized to the range of the candidates,
/// so between two workers any difference, however small, is a full one.
pub fn improvement(
    from: &WorkerEstimate,
    to: &WorkerEstimate,
    objectives: SchedulingObjectives,
) -> f64 {
    let relative = |from: f64, to: f64, base: f64| {
        if positive(base) {
            (from - to) / base
        } else {
            0.0
        }
    };
    let time = from.execution_time_ms;
    objectives.execution_time_weight * relative(time, to.execution_time_ms, time)
        + objectives.energy_weight
            * relative(from.energy_joules, to.energy_joules, from.energy_joules)
        + objectives.network_weight
            * relative(from.network_overhead_ms, to.network_overhead_ms, time)
}

/// Remembers the worker selected last for each kind of task and prefers it as
/// long as no other is clearly better.
#[derive(Debug, Default)]
pub struct StickySelector {
    policy: SwitchPolicy,
    incumbents: HashMap<TaskKind, (String, Instant)>,
}

impl StickySelector {
    pub fn new(policy: SwitchPolicy) -> Self {
        Self {
            policy,
            incumbents: HashMap::new(),
        }
    }

    /// Select from estimates sorted by score and move the selected one to the
    /// front. An incumbent that is not among them is unavailable or infeasible
    /// and has no claim.
    pub fn select(
        &mut self,
        kind: TaskKind,
        estimates: &mut [WorkerEstimate],
        objectives: SchedulingObjectives,
        now: Instant,
    ) -> Selection {
        let Some(best) = estimates.first() else {
            return Selection::BestScore;
        };
        let incumbent = self
            .incumbents
            .get(&kind)
            .filter(|(_, at)| now.saturating_duration_since(*at) <= self.policy.incumbent_ttl)
            .and_then(|(id, _)| estimates.iter().position(|e| e.worker_id == *id));

        let selection = match incumbent {
            None | Some(0) => Selection::BestScore,
            Some(position)
                if improvement(&estimates[position], best, objectives)
                    < self.policy.min_improvement =>
            {
                estimates[..=position].rotate_right(1);
                Selection::KeptIncumbent
            }
            Some(_) => Selection::Switched,
        };
        self.incumbents
            .insert(kind, (estimates[0].worker_id.clone(), now));
        selection
    }

    /// Give a worker no precedence any more, for instance because it failed.
    pub fn forget(&mut self, worker_id: &str) {
        self.incumbents.retain(|_, (id, _)| id != worker_id);
    }
}

// ---------------------------------------------------------------------------
// Stragglers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StragglerPolicy {
    /// How many times the expected duration an execution may take.
    pub factor: f64,
    /// Below this, a delay is not worth a second execution.
    pub min_elapsed: Duration,
}

impl Default for StragglerPolicy {
    fn default() -> Self {
        Self {
            factor: 2.0,
            min_elapsed: Duration::from_secs(1),
        }
    }
}

impl StragglerPolicy {
    /// Whether an execution takes conspicuously long.
    ///
    /// `sibling_ms` is how long this part would take at the pace of the parts of
    /// the same job that are done. If all of them are slow, the estimate was
    /// wrong and nobody is straggling.
    pub fn is_straggler(
        &self,
        elapsed: Duration,
        expected_ms: f64,
        sibling_ms: Option<f64>,
    ) -> bool {
        let expected_ms = expected_ms.max(sibling_ms.unwrap_or(0.0));
        positive(expected_ms)
            && elapsed >= self.min_elapsed
            && elapsed.as_secs_f64() * 1000.0 > self.factor * expected_ms
    }
}

// ---------------------------------------------------------------------------
// Re-evaluating a planned placement
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReplanPolicy {
    /// The plan stands until a part is expected to take this many times as long
    /// as planned ...
    pub degradation_factor: f64,
    /// ... and longer by at least this much.
    pub min_degradation_ms: f64,
    /// Share of the expected duration another placement must save.
    pub min_saving: f64,
}

impl Default for ReplanPolicy {
    fn default() -> Self {
        Self {
            degradation_factor: 1.5,
            min_degradation_ms: 250.0,
            min_saving: 0.2,
        }
    }
}

/// What to do with a part whose planned worker is ready to take it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replacement {
    Keep,
    /// Give it to the best alternative.
    Move,
    /// Have the origin compute it after all.
    Return,
}

impl ReplanPolicy {
    /// Whether conditions changed enough since the plan to look at alternatives.
    pub fn is_degraded(&self, planned_ms: f64, now_ms: f64) -> bool {
        positive(planned_ms)
            && now_ms > planned_ms * self.degradation_factor
            && now_ms > planned_ms + self.min_degradation_ms
    }

    /// Decide on a degraded placement. `alternative_ms` is the best other worker,
    /// `origin_ms` when the origin could have the part done, counting from now.
    pub fn decide(&self, now_ms: f64, alternative_ms: Option<f64>, origin_ms: f64) -> Replacement {
        let limit = now_ms * (1.0 - self.min_saving);
        let alternative_ms = alternative_ms.unwrap_or(f64::INFINITY);
        if alternative_ms < limit && alternative_ms <= origin_ms {
            Replacement::Move
        } else if origin_ms < limit {
            Replacement::Return
        } else {
            Replacement::Keep
        }
    }
}

#[cfg(test)]
#[path = "adaptive_tests.rs"]
mod tests;
