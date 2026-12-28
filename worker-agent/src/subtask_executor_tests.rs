use super::*;

use tonic::Code;

use crate::partition::sample_input;
use crate::stub_master::{StubMaster, TOKEN, WORKER};
use crate::tests::build_service;
use crate::worker::JobKind;

fn assignment(id: &str) -> SubtaskAssignment {
    let input = sample_input(10);
    SubtaskAssignment {
        worker_id: WORKER.into(),
        session_token: TOKEN.into(),
        assignment_id: id.into(),
        job_id: "job".into(),
        subtask_id: "job/0000".into(),
        kind: JobKind::IteratedHash as i32,
        rounds: 20,
        input_sha256: payload_sha256(&input),
        input,
    }
}

async fn executor(kind: WorkerKind, master: &StubMaster) -> SubtaskExecutor {
    SubtaskExecutor::new(build_service(kind).state, master.serve().await)
}

async fn delivered(master: &StubMaster, count: usize) -> Vec<SubtaskResult> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let results = master.log.lock().unwrap().results.clone();
            if results.len() >= count {
                return results;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the result should be delivered")
}

#[tokio::test]
async fn assigned_subtask_is_really_computed_and_delivered() {
    let master = StubMaster::default();
    // The first two deliveries fail, so this also covers the retry.
    master.log.lock().unwrap().refuse_deliveries = 2;
    let executor = executor(WorkerKind::Real, &master).await;

    assert!(executor.assign(assignment("a1")).unwrap().accepted);
    let result = &delivered(&master, 1).await[0];

    assert!(result.success);
    assert_eq!(result.assignment_id, "a1");
    assert_eq!(result.session_token, TOKEN);
    assert_eq!(
        result.output,
        execute(JobKind::IteratedHash, 20, &sample_input(10)).unwrap()
    );
    assert_eq!(result.output_sha256, payload_sha256(&result.output));
    assert!(result.execution_time_ms > 0.0);
    assert_eq!(executor.state.lock().unwrap().active_tasks, 0);
}

#[tokio::test]
async fn repeated_assignment_is_executed_once() {
    let master = StubMaster::default();
    let executor = executor(WorkerKind::Real, &master).await;
    for _ in 0..3 {
        assert!(executor.assign(assignment("a1")).unwrap().accepted);
    }
    delivered(&master, 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(delivered(&master, 1).await.len(), 1);
}

#[tokio::test]
async fn unacceptable_assignments_are_refused() {
    let master = StubMaster::default();
    let real = executor(WorkerKind::Real, &master).await;

    type Change = fn(&mut SubtaskAssignment);
    let cases: [(Change, Code); 5] = [
        (|a| a.session_token = "forged".into(), Code::Unauthenticated),
        (|a| a.worker_id = "other".into(), Code::Unauthenticated),
        (|a| a.input[0] ^= 1, Code::DataLoss),
        (
            |a| a.kind = JobKind::HashChain as i32,
            Code::InvalidArgument,
        ),
        (|a| a.rounds = 0, Code::InvalidArgument),
    ];
    for (change, code) in cases {
        let mut bad = assignment("bad");
        change(&mut bad);
        assert_eq!(real.assign(bad).unwrap_err().code(), code);
    }

    let cores = {
        let mut state = real.state.lock().unwrap();
        state.active_tasks = state.profile.cpu_cores;
        state.active_tasks
    };
    assert_eq!(
        real.assign(assignment("full")).unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert_eq!(real.state.lock().unwrap().active_tasks, cores);

    // Without a session, even an empty token does not match.
    real.master.session.set(None);
    let mut anonymous = assignment("anonymous");
    anonymous.session_token.clear();
    assert_eq!(
        real.assign(anonymous).unwrap_err().code(),
        Code::Unauthenticated
    );

    let simulated = executor(WorkerKind::Simulated, &master).await;
    assert_eq!(
        simulated.assign(assignment("sim")).unwrap_err().code(),
        Code::FailedPrecondition,
        "a simulated worker must not invent a result"
    );
    assert!(master.log.lock().unwrap().results.is_empty());
}
