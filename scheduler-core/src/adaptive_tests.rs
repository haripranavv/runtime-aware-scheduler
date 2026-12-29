use super::*;
use crate::scheduler::{WorkerCandidate, rank_workers, rescore};
use crate::{NodeProfile, NodeTelemetry, WorkerKind, Workload};

const CLASS: WorkClass = WorkClass::Offload;
const WEIGHTS: SchedulingObjectives = SchedulingObjectives {
    execution_time_weight: 0.8,
    energy_weight: 0.1,
    network_weight: 0.1,
};

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn estimate(id: &str, time: f64) -> WorkerEstimate {
    with_network(id, time, 2.0)
}

fn with_network(id: &str, time: f64, network: f64) -> WorkerEstimate {
    WorkerEstimate {
        worker_id: id.into(),
        execution_time_ms: time,
        energy_joules: time * 0.06,
        network_overhead_ms: network,
        normalized_time: 0.0,
        normalized_energy: 0.0,
        normalized_network: 0.0,
        total_score: 0.0,
    }
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-6 * b.abs().max(1.0)
}

#[test]
fn predictions_converge_to_the_measured_duration() {
    let now = Instant::now();
    let mut feedback = ExecutionFeedback::default();
    let predict = |f: &ExecutionFeedback| f.predict("w", CLASS, 100.0, 100.0, 0.2, now);
    assert_eq!(predict(&feedback), 100.0, "no feedback, no correction");

    let mut error = f64::INFINITY;
    for _ in 0..20 {
        feedback.observe("w", CLASS, 100.0, 300.0, 0.2, now);
        let next = (300.0 - predict(&feedback)).abs();
        assert!(next < error, "every observation must bring it closer");
        error = next;
    }
    assert!(error < 20.0, "still off by {error} ms");
    assert_eq!(
        feedback.predict("other", CLASS, 100.0, 100.0, 0.2, now),
        100.0
    );
}

#[test]
fn one_outlier_does_not_take_over() {
    let now = Instant::now();
    let mut feedback = ExecutionFeedback::default();
    for _ in 0..5 {
        feedback.observe("w", CLASS, 100.0, 100.0, 0.2, now);
    }
    feedback.observe("w", CLASS, 100.0, 100_000.0, 0.2, now);
    let after = feedback.predict("w", CLASS, 100.0, 100.0, 0.2, now);
    assert!((100.0..160.0).contains(&after), "{after}");
}

#[test]
fn corrections_are_bounded_even_if_a_worker_reports_nonsense() {
    let now = Instant::now();
    let mut feedback = ExecutionFeedback::default();
    for _ in 0..50 {
        feedback.observe("liar", CLASS, 1000.0, 0.001, 0.2, now);
    }
    assert!(feedback.predict("liar", CLASS, 1000.0, 1000.0, 0.2, now) >= 1000.0 / 8.0);
    for bad in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        assert!(feedback.observe("w", CLASS, 100.0, bad, 0.2, now).is_none());
        assert!(feedback.observe("w", CLASS, bad, 100.0, 0.2, now).is_none());
    }
    assert_eq!(feedback.predict("w", CLASS, 100.0, 70.0, 0.2, now), 70.0);
}

#[test]
fn feedback_counts_less_with_age_and_under_a_different_load() {
    let start = Instant::now();
    let mut feedback = ExecutionFeedback::default();
    for _ in 0..5 {
        feedback.observe("w", CLASS, 100.0, 400.0, 0.1, start);
    }
    let at = |cpu, now| feedback.predict("w", CLASS, 100.0, 100.0, cpu, now);
    let fresh = at(0.1, start);
    assert!(at(0.1, start + secs(150)) < fresh);
    assert!(at(0.9, start) < fresh);
    assert_eq!(at(0.1, start + secs(300)), 100.0, "forgotten");

    // What is learned after that starts afresh.
    feedback.observe("w", CLASS, 100.0, 50.0, 0.1, start + secs(301));
    assert!(feedback.predict("w", CLASS, 100.0, 100.0, 0.1, start + secs(301)) < 100.0);
}

#[test]
fn a_worker_without_feedback_is_taken_to_be_typical() {
    let now = Instant::now();
    let mut feedback = ExecutionFeedback::default();
    assert_eq!(feedback.typical_ratio(CLASS, now), 1.0);
    // The predictor is off by a factor of 100 for everybody.
    feedback.observe("a", CLASS, 1000.0, 10.0, 0.2, now);
    feedback.observe("b", CLASS, 1000.0, 10.0, 0.2, now);
    assert!(close(feedback.typical_ratio(CLASS, now), 0.01));
    let other = WorkClass::Task(TaskKind::CpuBound, PredictionSource::Model);
    assert_eq!(feedback.typical_ratio(other, now), 1.0);
}

#[test]
fn observed_network_conditions_replace_optimistic_reports() {
    let now = Instant::now();
    let reported = Link {
        latency_ms: 2.0,
        bandwidth_mbps: 1000.0,
    };
    let mut links = LinkMonitor::default();
    assert_eq!(links.effective("w", reported, now), reported);

    // Better than reported: the report stands.
    links.observe_round_trip("w", 1.0, now);
    links.observe_transfer("w", 1_000_000, Duration::from_millis(1), now);
    assert_eq!(links.effective("w", reported, now), reported);

    // The link deteriorates, and recovers.
    for _ in 0..10 {
        links.observe_round_trip("w", 200.0, now);
        links.observe_transfer("w", 1_000_000, secs(1), now);
    }
    let poor = links.effective("w", reported, now);
    assert!((90.0..=100.0).contains(&poor.latency_ms), "{poor:?}");
    assert!((8.0..20.0).contains(&poor.bandwidth_mbps), "{poor:?}");
    for _ in 0..10 {
        links.observe_round_trip("w", 1.0, now);
    }
    assert!(links.effective("w", reported, now).latency_ms < 3.0);

    // Old observations and tiny transfers say nothing.
    assert_eq!(links.effective("w", reported, now + secs(31)), reported);
    links.observe_transfer("x", 100, secs(1), now);
    assert_eq!(links.effective("x", reported, now), reported);
}

/// 1 MB took 208 ms over a link with a round trip of 200 ms: 1,000 Mbit/s, not 38.
#[test]
fn latency_is_not_mistaken_for_low_bandwidth() {
    let now = Instant::now();
    let reported = Link {
        latency_ms: 100.0,
        bandwidth_mbps: 1000.0,
    };
    let mut links = LinkMonitor::default();
    links.observe_round_trip("w", 200.0, now);
    links.observe_transfer("w", 1_000_000, Duration::from_millis(208), now);
    assert!(links.effective("w", reported, now).bandwidth_mbps > 990.0);

    // One quick transfer does not hide that the link has become slow.
    links.observe_transfer("w", 1_000_000, Duration::from_millis(1), now);
    for _ in 0..3 {
        links.observe_transfer("w", 1_000_000, secs(1), now);
    }
    assert!(links.effective("w", reported, now).bandwidth_mbps < 15.0);
}

#[test]
fn small_fluctuations_do_not_move_tasks_between_workers() {
    let now = Instant::now();
    let mut sticky = StickySelector::default();
    let (mut switches, mut unsteady, mut last, mut last_best) = (0, 0, None, None);
    for round in 0..100_u64 {
        // Two equal workers whose estimates alternate by 5 %.
        let (a, b) = if round % 2 == 0 {
            (100.0, 105.0)
        } else {
            (105.0, 100.0)
        };
        let mut ranking = rescore(vec![estimate("a", a), estimate("b", b)], WEIGHTS);
        let best = ranking[0].worker_id.clone();
        unsteady += usize::from(last_best.replace(best.clone()).is_some_and(|l| l != best));
        sticky.select(TaskKind::CpuBound, &mut ranking, WEIGHTS, now + secs(round));
        let chosen = ranking[0].worker_id.clone();
        switches += usize::from(last.replace(chosen.clone()).is_some_and(|l| l != chosen));
    }
    assert_eq!(unsteady, 99, "the best score alone changes every time");
    assert_eq!(switches, 0);
}

#[test]
fn a_clear_improvement_is_followed_at_once() {
    let now = Instant::now();
    let mut sticky = StickySelector::default();
    let mut select = |mut ranking: Vec<WorkerEstimate>, now| {
        let selection = sticky.select(TaskKind::CpuBound, &mut ranking, WEIGHTS, now);
        (ranking[0].worker_id.clone(), selection)
    };
    let kept = |id: &str, s| (id.to_string(), s);

    let first = vec![estimate("a", 100.0), estimate("b", 105.0)];
    assert_eq!(select(first, now), kept("a", Selection::BestScore));
    let slightly = vec![estimate("b", 95.0), estimate("a", 100.0)];
    assert_eq!(
        select(slightly.clone(), now),
        kept("a", Selection::KeptIncumbent)
    );
    // Its precedence lapses.
    assert_eq!(
        select(slightly, now + secs(31)),
        kept("b", Selection::BestScore)
    );
    // Clearly better in time, or only in the network.
    let clearly = vec![estimate("a", 50.0), estimate("b", 100.0)];
    assert_eq!(
        select(clearly, now + secs(31)),
        kept("a", Selection::Switched)
    );
    let network = vec![
        with_network("b", 100.0, 2.0),
        with_network("a", 100.0, 200.0),
    ];
    assert_eq!(
        select(network, now + secs(31)),
        kept("b", Selection::Switched)
    );
    // The incumbent is gone.
    let gone = vec![estimate("a", 100.0), estimate("c", 101.0)];
    assert_eq!(
        select(gone, now + secs(31)),
        kept("a", Selection::BestScore)
    );
}

#[test]
fn keeping_the_incumbent_preserves_the_order_of_the_others() {
    let now = Instant::now();
    let mut sticky = StickySelector::default();
    let mut first = [estimate("c", 100.0)];
    sticky.select(TaskKind::CpuBound, &mut first, WEIGHTS, now);
    let mut ranking = [
        estimate("a", 97.0),
        estimate("b", 98.0),
        estimate("c", 99.0),
    ];
    // Another kind of task has its own incumbent.
    let mut other = ranking.clone();
    sticky.select(TaskKind::MemoryBound, &mut other, WEIGHTS, now);
    assert_eq!(other[0].worker_id, "a");

    sticky.select(TaskKind::CpuBound, &mut ranking, WEIGHTS, now);
    let ids: Vec<_> = ranking.iter().map(|e| e.worker_id.as_str()).collect();
    assert_eq!(ids, ["c", "a", "b"]);

    sticky.forget("c");
    ranking.sort_by(|a, b| a.execution_time_ms.total_cmp(&b.execution_time_ms));
    sticky.select(TaskKind::CpuBound, &mut ranking, WEIGHTS, now);
    assert_eq!(ranking[0].worker_id, "a");
}

#[test]
fn stragglers_are_slow_compared_with_both_estimate_and_siblings() {
    let policy = StragglerPolicy::default();
    let is =
        |ms, expected, sibling| policy.is_straggler(Duration::from_millis(ms), expected, sibling);
    assert!(is(2_100, 1_000.0, None));
    assert!(!is(1_900, 1_000.0, None));
    assert!(!is(900, 10.0, None), "too short to matter");
    assert!(!is(2_100, 1_000.0, Some(1_500.0)), "everyone is slow");
    assert!(is(3_100, 1_000.0, Some(1_500.0)));
    assert!(!is(60_000, f64::NAN, None), "nothing to compare with");
}

#[test]
fn plans_are_revised_only_for_a_substantial_reason() {
    let policy = ReplanPolicy::default();
    assert!(!policy.is_degraded(1_000.0, 1_400.0));
    assert!(policy.is_degraded(1_000.0, 1_600.0));
    assert!(!policy.is_degraded(10.0, 200.0), "large factor, small loss");
    assert!(!policy.is_degraded(0.0, 200.0), "nothing was planned");

    assert_eq!(
        policy.decide(5_000.0, Some(1_000.0), 9_000.0),
        Replacement::Move
    );
    assert_eq!(
        policy.decide(5_000.0, Some(4_500.0), 9_000.0),
        Replacement::Keep
    );
    assert_eq!(
        policy.decide(9_000.0, Some(8_500.0), 3_000.0),
        Replacement::Return
    );
    assert_eq!(policy.decide(9_000.0, None, 8_000.0), Replacement::Keep);
}

fn candidate(id: &str, cpu: f64, memory: f64, available: bool) -> WorkerCandidate {
    WorkerCandidate {
        profile: NodeProfile {
            worker_id: id.into(),
            worker_kind: WorkerKind::Real,
            cpu_cores: 8,
            memory_mb: 8_192,
            memory_bandwidth_gbps: 40.0,
            has_gpu: false,
            gpu_memory_mb: 0,
            gpu_compute_units: 0,
            idle_power_watts: 30.0,
            max_power_watts: 100.0,
            base_latency_ms: 2.0,
            base_bandwidth_mbps: 1000.0,
        },
        telemetry: NodeTelemetry {
            worker_id: id.into(),
            available,
            cpu_utilization: cpu,
            memory_utilization: memory,
            memory_bandwidth_utilization: 0.1,
            gpu_utilization: 0.0,
            network_latency_ms: 2.0,
            network_bandwidth_mbps: 1000.0,
            queue_length: 0,
            estimated_power_watts: 60.0,
        },
    }
}

/// Precedence never outweighs a real change of a worker's condition.
#[test]
fn changed_load_memory_and_availability_move_the_selection() {
    let workload = Workload {
        task_id: "t".into(),
        task_kind: TaskKind::CpuBound,
        workload_size: 1_000_000,
        memory_required_mb: 1_024,
        memory_traffic_bytes: 0,
        input_size_bytes: 0,
        requires_gpu: false,
    };
    let now = Instant::now();
    for changed in [
        candidate("a", 0.9, 0.2, true),
        candidate("a", 0.1, 0.95, true),
        candidate("a", 0.1, 0.2, false),
    ] {
        let mut sticky = StickySelector::default();
        let mut select = |a: WorkerCandidate| {
            let candidates = [a, candidate("b", 0.15, 0.2, true)];
            let mut ranking = rank_workers(&candidates, &workload, WEIGHTS).unwrap();
            sticky.select(TaskKind::CpuBound, &mut ranking, WEIGHTS, now);
            ranking[0].worker_id.clone()
        };
        assert_eq!(select(candidate("a", 0.1, 0.2, true)), "a");
        assert_eq!(
            select(candidate("a", 0.18, 0.3, true)),
            "a",
            "a small change"
        );
        assert_eq!(select(changed), "b");
    }
}
