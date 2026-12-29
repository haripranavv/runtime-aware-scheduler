//! Deciding whether, and how, to split one job across machines.
//!
//! Choosing *which* workers suit a job remains the task of
//! [`crate::scheduler`]; this module takes that ranking and answers the question
//! it does not: is sending part of the job away better than running all of it
//! where it already is, and how large should each part be?
//!
//! Everything here is an estimate. Energy values derive from the estimated power
//! model and are not physical measurements.

use sha2::{Digest, Sha256};

use crate::SchedulingObjectives;

/// Bytes of one input record, and of the result computed for it.
pub const RECORD_BYTES: u64 = 8;

/// Records per subtask. Keeps a payload at 2 MiB, below gRPC's 4 MiB default
/// message limit.
pub const MAX_RECORDS_PER_SUBTASK: u64 = 2 * 1024 * 1024 / RECORD_BYTES;

/// Upper bound on one job: 64 MiB of input.
pub const MAX_JOB_RECORDS: u64 = 64 * 1024 * 1024 / RECORD_BYTES;

/// Identifier of a job's subtask. The parent is part of the identifier, so a
/// subtask can always be traced to its job, also in the persisted records.
pub fn subtask_id(job_id: &str, index: u32) -> String {
    format!("{job_id}/{index:04}")
}

/// SHA-256 of a payload. Detects corruption; it does not authenticate the sender.
pub fn payload_sha256(payload: &[u8]) -> Vec<u8> {
    Sha256::digest(payload).to_vec()
}

/// Link between a worker and the master, which relays every payload.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Link {
    pub latency_ms: f64,
    pub bandwidth_mbps: f64,
}

impl Link {
    /// Time to move `bytes` once, excluding latency.
    pub fn transfer_ms(self, bytes: f64) -> f64 {
        if bytes <= 0.0 {
            0.0
        } else {
            bytes * 8.0 / (self.bandwidth_mbps * 1_000_000.0) * 1000.0
        }
    }

    fn is_usable(self) -> bool {
        self.latency_ms.is_finite()
            && self.latency_ms >= 0.0
            && self.bandwidth_mbps.is_finite()
            && self.bandwidth_mbps > 0.0
    }
}

/// A worker that could take part of the job, with estimates for the whole job.
#[derive(Debug, Clone)]
pub struct RemoteOption {
    pub execution_time_ms: f64,
    pub energy_joules: f64,
    pub link: Link,
}

#[derive(Debug, Clone)]
pub struct OffloadInput {
    pub records: u64,
    /// Running the whole job on the machine that owns it.
    pub local_time_ms: f64,
    pub local_energy_joules: f64,
    pub origin_link: Link,
    /// Best worker first, as ranked by the scheduler.
    pub remotes: Vec<RemoteOption>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OffloadPolicy {
    /// Fixed cost of planning, assigning and collecting one remote part.
    pub coordination_overhead_ms: f64,
    /// Smallest weighted benefit worth the added risk of failure.
    pub min_benefit: f64,
    pub max_remote_workers: usize,
}

impl Default for OffloadPolicy {
    fn default() -> Self {
        Self {
            coordination_overhead_ms: 20.0,
            min_benefit: 0.05,
            max_remote_workers: 8,
        }
    }
}

/// A split of the job and what it is expected to cost.
#[derive(Debug, Clone, PartialEq)]
pub struct SplitEstimate {
    pub local_records: u64,
    /// Records for each remote part, in worker-ranking order. Never empty.
    pub remote_records: Vec<u64>,
    /// The worker each of those parts was sized for, as an index into
    /// [`OffloadInput::remotes`]. The estimates hold only for this placement.
    pub remote_workers: Vec<usize>,
    pub time_ms: f64,
    pub energy_joules: f64,
    /// Latency, transfer and coordination time summed over the remote parts.
    pub network_ms: f64,
    /// Weighted relative improvement over local execution. Negative means that
    /// offloading is expected to be worse.
    pub benefit: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum OffloadDecision {
    Offload(SplitEstimate),
    /// Run everything locally. Carries the best split that was considered.
    Local {
        reason: LocalReason,
        rejected: Option<SplitEstimate>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalReason {
    NoRemoteWorker,
    /// No split beats local execution by the required margin once transfer,
    /// latency and coordination are paid for.
    InsufficientBenefit,
    /// The estimates cannot support a decision.
    UnusableEstimate,
}

impl LocalReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoRemoteWorker => "no_eligible_remote_worker",
            Self::InsufficientBenefit => "insufficient_benefit",
            Self::UnusableEstimate => "unusable_estimate",
        }
    }
}

/// Compare local execution with splits over the best 1, 2, ... remote workers.
///
/// The benefit combines the relative change in the scheduler's three objectives
/// under the scheduler's own weights:
///
/// `w_time * (T_local - T_split) / T_local
///  + w_energy * (E_local - E_split) / E_local
///  - w_network * network / T_local`
///
/// A split must shorten the job and reach `min_benefit`.
pub fn decide(
    input: &OffloadInput,
    objectives: SchedulingObjectives,
    policy: OffloadPolicy,
) -> OffloadDecision {
    let local = |reason, rejected| OffloadDecision::Local { reason, rejected };

    if input.remotes.is_empty() || policy.max_remote_workers == 0 {
        return local(LocalReason::NoRemoteWorker, None);
    }
    let positive = |v: f64| v.is_finite() && v > 0.0;
    if input.records == 0
        || !positive(input.local_time_ms)
        || !positive(input.local_energy_joules)
        || !input.origin_link.is_usable()
    {
        return local(LocalReason::UnusableEstimate, None);
    }

    let remotes: Vec<(usize, &RemoteOption)> = input
        .remotes
        .iter()
        .enumerate()
        .filter(|(_, r)| {
            positive(r.execution_time_ms)
                && r.energy_joules.is_finite()
                && r.energy_joules >= 0.0
                && r.link.is_usable()
        })
        .take(policy.max_remote_workers)
        .collect();
    if remotes.is_empty() {
        return local(LocalReason::UnusableEstimate, None);
    }

    let best = (1..=remotes.len())
        .filter_map(|count| split_over(input, &remotes[..count], objectives, policy))
        .max_by(|a, b| a.benefit.total_cmp(&b.benefit));

    match best {
        Some(split)
            if split.time_ms < input.local_time_ms
                && split.benefit > 0.0
                && split.benefit >= policy.min_benefit =>
        {
            OffloadDecision::Offload(split)
        }
        rejected => local(LocalReason::InsufficientBenefit, rejected),
    }
}

/// Split the job so that all participants finish together.
///
/// Remote part `i` with share `s` finishes after `fixed_i + s * variable_i`, the
/// local part after `s * T_local`. Requiring equal finish times and shares that
/// sum to one gives the finish time in closed form. Workers whose fixed cost
/// alone exceeds it cannot help and are left out.
fn split_over(
    input: &OffloadInput,
    remotes: &[(usize, &RemoteOption)],
    objectives: SchedulingObjectives,
    policy: OffloadPolicy,
) -> Option<SplitEstimate> {
    let records = input.records as f64;
    let bytes = records * RECORD_BYTES as f64;

    struct Cost {
        worker: usize,
        fixed_ms: f64,
        transfer_ms: f64,
        execution_ms: f64,
        energy_joules: f64,
    }
    let mut costs: Vec<Cost> = remotes
        .iter()
        .map(|&(worker, r)| Cost {
            worker,
            // Input and result each cross both links.
            fixed_ms: 2.0 * (input.origin_link.latency_ms + r.link.latency_ms)
                + policy.coordination_overhead_ms,
            transfer_ms: 2.0 * (input.origin_link.transfer_ms(bytes) + r.link.transfer_ms(bytes)),
            execution_ms: r.execution_time_ms,
            energy_joules: r.energy_joules,
        })
        .collect();

    let finish_ms = loop {
        if costs.is_empty() {
            return None;
        }
        let (mut numerator, mut denominator) = (1.0, 1.0 / input.local_time_ms);
        for cost in &costs {
            let variable = cost.transfer_ms + cost.execution_ms;
            numerator += cost.fixed_ms / variable;
            denominator += 1.0 / variable;
        }
        let finish = numerator / denominator;
        let before = costs.len();
        costs.retain(|cost| cost.fixed_ms < finish);
        if costs.len() == before {
            break finish;
        }
    };

    let mut remote_records = Vec::new();
    let mut remote_workers = Vec::new();
    let mut remote_total = 0;
    let mut time_ms = 0.0_f64;
    let mut energy_joules = 0.0;
    let mut network_ms = 0.0;
    for cost in &costs {
        let share = (finish_ms - cost.fixed_ms) / (cost.transfer_ms + cost.execution_ms);
        let assigned = ((share * records) as u64).min(input.records - remote_total);
        if assigned == 0 {
            continue;
        }
        let share = assigned as f64 / records;
        remote_total += assigned;
        time_ms = time_ms.max(cost.fixed_ms + share * (cost.transfer_ms + cost.execution_ms));
        energy_joules += share * cost.energy_joules;
        network_ms += cost.fixed_ms + share * cost.transfer_ms;

        let mut rest = assigned;
        while rest > 0 {
            let part = rest.min(MAX_RECORDS_PER_SUBTASK);
            remote_records.push(part);
            remote_workers.push(cost.worker);
            rest -= part;
        }
    }
    if remote_records.is_empty() {
        return None;
    }

    let local_records = input.records - remote_total;
    let local_share = local_records as f64 / records;
    time_ms = time_ms.max(local_share * input.local_time_ms);
    energy_joules += local_share * input.local_energy_joules;

    let benefit = objectives.execution_time_weight * (input.local_time_ms - time_ms)
        / input.local_time_ms
        + objectives.energy_weight * (input.local_energy_joules - energy_joules)
            / input.local_energy_joules
        - objectives.network_weight * network_ms / input.local_time_ms;

    Some(SplitEstimate {
        local_records,
        remote_records,
        remote_workers,
        time_ms,
        energy_joules,
        network_ms,
        benefit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const WEIGHTS: SchedulingObjectives = SchedulingObjectives {
        execution_time_weight: 0.8,
        energy_weight: 0.1,
        network_weight: 0.1,
    };

    fn link(latency_ms: f64, bandwidth_mbps: f64) -> Link {
        Link {
            latency_ms,
            bandwidth_mbps,
        }
    }

    fn remote(execution_time_ms: f64, link: Link) -> RemoteOption {
        RemoteOption {
            execution_time_ms,
            energy_joules: execution_time_ms * 0.06,
            link,
        }
    }

    fn input(records: u64, local_time_ms: f64, remotes: Vec<RemoteOption>) -> OffloadInput {
        OffloadInput {
            records,
            local_time_ms,
            local_energy_joules: local_time_ms * 0.06,
            origin_link: link(2.0, 1000.0),
            remotes,
        }
    }

    fn offloaded(input: &OffloadInput) -> SplitEstimate {
        match decide(input, WEIGHTS, OffloadPolicy::default()) {
            OffloadDecision::Offload(split) => split,
            other => panic!("expected offloading, got {other:?}"),
        }
    }

    #[test]
    fn compute_heavy_job_is_split_evenly_over_equal_workers() {
        let fast = link(2.0, 1000.0);
        let input = input(
            100_000,
            10_000.0,
            vec![remote(10_000.0, fast), remote(10_000.0, fast)],
        );
        let split = offloaded(&input);

        assert_eq!(split.remote_records.len(), 2);
        assert_eq!(
            split.local_records + split.remote_records.iter().sum::<u64>(),
            100_000,
            "every record is assigned exactly once"
        );
        // Three equal machines: close to a third of the time each.
        assert!((3_300.0..3_500.0).contains(&split.time_ms), "{split:?}");
        assert!(split.benefit > 0.5);
    }

    #[test]
    fn faster_worker_receives_the_larger_part() {
        let fast = link(2.0, 1000.0);
        let split = offloaded(&input(
            100_000,
            10_000.0,
            vec![remote(5_000.0, fast), remote(10_000.0, fast)],
        ));
        assert!(split.remote_records[0] > split.remote_records[1] * 19 / 10);
        assert!(split.remote_records[0] > split.local_records);
    }

    /// The same computation is worth distributing over a fast link and not over a
    /// slow one: only the network differs between the two decisions.
    #[test]
    fn slow_network_turns_the_same_job_into_a_rejection() {
        let job = |remote_link| input(1_000_000, 400.0, vec![remote(400.0, remote_link)]);
        offloaded(&job(link(2.0, 10_000.0)));

        let decision = decide(&job(link(20.0, 5.0)), WEIGHTS, OffloadPolicy::default());
        let OffloadDecision::Local { reason, rejected } = decision else {
            panic!("a 5 Mbps link must not be used: {decision:?}");
        };
        assert_eq!(reason, LocalReason::InsufficientBenefit);
        assert!(
            rejected.unwrap().benefit < 0.0,
            "expected benefit is negative"
        );
    }

    #[test]
    fn job_shorter_than_the_coordination_cost_stays_local() {
        let decision = decide(
            &input(1_000, 10.0, vec![remote(1.0, link(2.0, 1000.0))]),
            WEIGHTS,
            OffloadPolicy::default(),
        );
        assert_eq!(
            decision,
            OffloadDecision::Local {
                reason: LocalReason::InsufficientBenefit,
                rejected: None
            }
        );
    }

    #[test]
    fn a_negative_benefit_is_refused_even_if_the_margin_would_allow_it() {
        let policy = OffloadPolicy {
            min_benefit: -10.0,
            ..OffloadPolicy::default()
        };
        let slow = input(1_000_000, 400.0, vec![remote(400.0, link(20.0, 5.0))]);
        assert!(matches!(
            decide(&slow, WEIGHTS, policy),
            OffloadDecision::Local { .. }
        ));
    }

    #[test]
    fn a_useless_second_worker_does_not_spoil_the_first() {
        let split = offloaded(&input(
            100_000,
            10_000.0,
            vec![
                remote(10_000.0, link(2.0, 1000.0)),
                remote(10_000.0, link(60_000.0, 1000.0)),
            ],
        ));
        assert_eq!(split.remote_records.len(), 1);
    }

    #[test]
    fn large_parts_are_cut_to_the_message_limit() {
        let records = MAX_RECORDS_PER_SUBTASK * 6;
        let split = offloaded(&input(
            records,
            100_000.0,
            vec![remote(100_000.0, link(2.0, 1000.0))],
        ));
        assert!(split.remote_records.len() >= 3);
        assert!(
            split
                .remote_records
                .iter()
                .all(|r| (1..=MAX_RECORDS_PER_SUBTASK).contains(r))
        );
        assert_eq!(
            split.local_records + split.remote_records.iter().sum::<u64>(),
            records
        );
    }

    /// Every part names the worker whose speed determined its size, also when
    /// some options were left out and when a share was cut into several parts.
    #[test]
    fn parts_name_the_worker_they_were_sized_for() {
        let fast = link(2.0, 1000.0);
        let records = MAX_RECORDS_PER_SUBTASK * 8;
        let split = offloaded(&input(
            records,
            100_000.0,
            vec![
                remote(f64::NAN, fast),
                remote(25_000.0, fast),
                remote(100_000.0, link(600_000.0, 1000.0)),
                remote(100_000.0, fast),
            ],
        ));
        let share = |worker: usize| -> u64 {
            split
                .remote_workers
                .iter()
                .zip(&split.remote_records)
                .filter(|(w, _)| **w == worker)
                .map(|(_, records)| records)
                .sum()
        };

        assert_eq!(split.remote_workers.len(), split.remote_records.len());
        assert_eq!((share(0), share(2)), (0, 0), "these cannot help");
        assert!(share(1) > share(3) * 3 && share(3) > MAX_RECORDS_PER_SUBTASK);
        assert_eq!(split.local_records + share(1) + share(3), records);
    }

    #[test]
    fn missing_workers_and_unusable_estimates_stay_local() {
        let reason = |input: &OffloadInput| match decide(input, WEIGHTS, OffloadPolicy::default()) {
            OffloadDecision::Local { reason, .. } => reason,
            other => panic!("{other:?}"),
        };
        let good = link(2.0, 1000.0);

        assert_eq!(
            reason(&input(1000, 1000.0, vec![])),
            LocalReason::NoRemoteWorker
        );
        for bad in [f64::NAN, f64::INFINITY, 0.0, -5.0] {
            assert_eq!(
                reason(&input(1000, bad, vec![remote(1.0, good)])),
                LocalReason::UnusableEstimate
            );
            assert_eq!(
                reason(&input(1000, 1000.0, vec![remote(bad, good)])),
                LocalReason::UnusableEstimate
            );
        }
        assert_eq!(
            reason(&input(1000, 1000.0, vec![remote(1.0, link(2.0, 0.0))])),
            LocalReason::UnusableEstimate
        );
    }

    #[test]
    fn subtask_ids_name_their_parent() {
        assert_eq!(subtask_id("job-a", 3), "job-a/0003");
        assert_ne!(subtask_id("job-a", 1), subtask_id("job-b", 1));
    }
}
