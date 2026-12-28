use super::*;

use scheduler_core::WorkerKind;

use crate::stub_master::{Script, StubMaster, link_to};
use crate::tests::build_service;

const RECORDS: u64 = 60;
const ROUNDS: u32 = 50;
const GRACE: Duration = Duration::from_secs(1);

fn owner(master: MasterLink) -> JobOwner {
    JobOwner {
        master_grace: GRACE,
        ..JobOwner::new(build_service(WorkerKind::Real).state, master)
    }
}

fn expected(kind: JobKind) -> Vec<u8> {
    execute(kind, ROUNDS, &sample_input(RECORDS)).unwrap()
}

async fn run(master: &StubMaster, kind: JobKind) -> JobOutcome {
    let owner = owner(master.serve().await);
    let outcome = owner
        .run(JobSpec::sample(kind, RECORDS, ROUNDS))
        .await
        .expect("the origin must always reach a result");
    assert_eq!(outcome.result, expected(kind));
    assert_eq!(
        owner.state.lock().unwrap().active_tasks,
        0,
        "local work must release its slots"
    );
    outcome
}

fn offloading(script: Script) -> StubMaster {
    StubMaster {
        script,
        split: (20, vec![25, 15]),
        ..StubMaster::default()
    }
}

fn is_remote(source: &PartSource) -> bool {
    matches!(source, PartSource::Remote { .. })
}

#[tokio::test]
async fn origin_partitions_aggregates_and_reports() {
    let master = offloading(Script::Compute);
    let outcome = run(&master, JobKind::IteratedHash).await;

    assert!(outcome.confirmed_by_master);
    assert_eq!(outcome.parts.len(), 2);
    assert!(outcome.parts.values().all(is_remote));

    let log = master.log.lock().unwrap();
    assert!(log.described[0].partitionable);
    assert!(log.described[0].estimated_local_ms > 0.0);
    let ids: Vec<_> = log.submitted.iter().map(|p| &p.subtask_id).collect();
    assert_eq!(
        ids,
        [
            &format!("{}/0000", outcome.job_id),
            &format!("{}/0001", outcome.job_id)
        ]
    );
    // The first 20 records were never sent anywhere.
    let sent: Vec<u8> = log.submitted.iter().flat_map(|p| p.input.clone()).collect();
    assert_eq!(sent, sample_input(RECORDS)[20 * 8..]);
    assert_eq!(log.reports.len(), 1);
    assert!(log.reports[0].recovered_subtask_ids.is_empty());
    assert_eq!(
        log.reports[0].result_sha256,
        payload_sha256(&outcome.result)
    );
}

#[tokio::test]
async fn repeated_outcomes_are_aggregated_once() {
    let outcome = run(&offloading(Script::Repeat), JobKind::IteratedHash).await;
    assert!(outcome.parts.values().all(is_remote));
    assert!(outcome.confirmed_by_master);
}

#[tokio::test]
async fn unusable_remote_results_are_recomputed_by_the_origin() {
    for script in [Script::Corrupt, Script::WrongNumbers, Script::Fail] {
        let master = offloading(script);
        let outcome = run(&master, JobKind::IteratedHash).await;
        assert!(!outcome.parts.values().any(is_remote), "{script:?}");
        assert_eq!(
            master.log.lock().unwrap().reports[0].recovered_subtask_ids,
            [
                format!("{}/0000", outcome.job_id),
                format!("{}/0001", outcome.job_id)
            ],
            "the master must be told what the origin computed itself"
        );
    }
}

#[tokio::test]
async fn job_survives_a_master_that_forgot_it() {
    let outcome = run(&offloading(Script::Forget), JobKind::IteratedHash).await;
    assert_eq!(outcome.parts.len(), 2);
    assert!(!outcome.parts.values().any(is_remote));
    assert!(
        !outcome.confirmed_by_master,
        "completion must not be claimed on the master's behalf"
    );
}

/// A master that plans ten remote parts and then follows `script`.
fn ten_parts(script: Script) -> StubMaster {
    StubMaster {
        script,
        split: (10, vec![5; 10]),
        ..StubMaster::default()
    }
}

/// However many parts are left, a master that is gone is waited for once: until
/// the grace period is over, and briefly again to report.
#[tokio::test]
async fn a_lost_master_is_waited_for_once_and_not_for_every_part() {
    for script in [
        Script::DieAfter(0),
        Script::DieAfter(4),
        Script::HangAfter(0),
        Script::HangAfter(4),
        // All parts are submitted; the master is lost while results are due.
        Script::DieAfter(10),
        Script::HangAfter(10),
    ] {
        let started = Instant::now();
        let outcome = run(&ten_parts(script), JobKind::IteratedHash).await;
        let waited = started.elapsed();

        assert!(waited >= GRACE, "{script:?}: gave up after {waited:?}");
        assert!(waited < GRACE * 2, "{script:?}: took {waited:?}");
        assert_eq!(outcome.parts.len(), 10);
        assert!(!outcome.parts.values().any(is_remote), "{script:?}");
        assert!(!outcome.confirmed_by_master);
    }
}

/// Each part alone would be accepted within the grace period, but together they
/// would exceed it: the limit covers the submissions as a whole.
#[tokio::test]
async fn interruptions_of_several_submissions_add_up() {
    let master = ten_parts(Script::Unsteady(6));
    let started = Instant::now();
    let outcome = run(&master, JobKind::IteratedHash).await;
    let waited = started.elapsed();

    assert!(waited < GRACE * 2, "took {waited:?}");
    let submitted = master.log.lock().unwrap().submitted.len();
    assert!((1..10).contains(&submitted), "{submitted} submitted");
    assert!(!outcome.parts.values().any(is_remote));
}

#[tokio::test]
async fn short_interruptions_do_not_cost_the_remote_results() {
    let outcome = run(&ten_parts(Script::Unsteady(1)), JobKind::IteratedHash).await;
    assert!(outcome.parts.values().all(is_remote), "{:?}", outcome.parts);
    assert!(outcome.confirmed_by_master);
}

/// Time spent on calls that succeed is not waiting for a lost master.
#[tokio::test]
async fn slow_but_successful_calls_do_not_use_up_patience() {
    let mut patience = Patience::new(Duration::from_millis(300));
    for _ in 0..3 {
        let slow = async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            Ok(())
        };
        patience.ask(slow).await.unwrap();
    }
    assert_eq!(patience.left, Duration::from_millis(300));

    // The master's own answer is not repeated, whatever patience is left.
    assert!(!patience.permits_retry(&Status::not_found("")).await);
    assert!(patience.permits_retry(&Status::unavailable("")).await);
}

#[tokio::test]
async fn local_only_plan_is_followed() {
    let master = StubMaster {
        split: (RECORDS, vec![]),
        ..StubMaster::default()
    };
    let outcome = run(&master, JobKind::IteratedHash).await;
    assert!(outcome.parts.is_empty());
    assert!(outcome.confirmed_by_master);
    assert!(master.log.lock().unwrap().submitted.is_empty());
}

#[tokio::test]
async fn job_runs_locally_without_a_master() {
    let owner = owner(link_to("http://127.0.0.1:9".into()));
    let outcome = owner
        .run(JobSpec::sample(JobKind::IteratedHash, RECORDS, ROUNDS))
        .await
        .unwrap();
    assert_eq!(outcome.result, expected(JobKind::IteratedHash));
    assert!(outcome.plan.is_none());
    assert!(!outcome.confirmed_by_master);
}

#[tokio::test]
async fn a_plan_that_does_not_fit_is_not_followed() {
    // One record short, and a split of a job that cannot be split.
    let mut master = offloading(Script::Compute);
    master.split = (20, vec![25, 14]);
    run(&master, JobKind::IteratedHash).await;
    assert!(master.log.lock().unwrap().submitted.is_empty());

    let master = offloading(Script::Compute);
    run(&master, JobKind::HashChain).await;
    let log = master.log.lock().unwrap();
    assert!(!log.described[0].partitionable);
    assert!(log.submitted.is_empty());
}

#[tokio::test]
async fn failure_of_the_origin_itself_is_reported_as_failure() {
    let master = StubMaster::default();
    let owner = owner(master.serve().await);
    let failed = Err("local execution failed".to_string());
    owner.report("job", &failed, Duration::ZERO).await;

    let log = master.log.lock().unwrap();
    assert!(!log.reports[0].success);
    assert_eq!(log.reports[0].message, "local execution failed");
    assert!(log.reports[0].result_sha256.is_empty());
}
