//! End-to-end offloading between real processes over loopback.
//!
//! Each test starts the actual `controller` and `worker-agent` executables, so
//! killing one is a genuine disconnection. All of them run on this machine: this
//! shows that the distributed protocol works, not how it performs on a wireless
//! LAN.

use std::io::{BufRead, BufReader, Read};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Enough work for a process to be killed in the middle of it.
const LONG_JOB_ROUNDS: u32 = if cfg!(debug_assertions) {
    20_000
} else {
    200_000
};
const RECORDS: u32 = 20_000;
const LIMIT: Duration = Duration::from_secs(60);

fn worker_exe() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_worker-agent"))
}

/// The controller belongs to another package, so Cargo does not build it for
/// this test by itself. This takes no time when it is already up to date.
fn controller_exe() -> &'static Path {
    static EXE: OnceLock<PathBuf> = OnceLock::new();
    EXE.get_or_init(|| {
        let profile_dir = worker_exe().parent().unwrap();
        let mut build = Command::new(env!("CARGO"));
        build
            // The whole workspace, because selecting one package changes the
            // features of shared dependencies and would compile them again.
            .args(["build", "--quiet", "--workspace", "--bins", "--target-dir"])
            .arg(profile_dir.parent().unwrap())
            .current_dir(env!("CARGO_MANIFEST_DIR"));
        if profile_dir.ends_with("release") {
            build.arg("--release");
        }
        assert!(build.status().unwrap().success(), "controller must build");
        profile_dir.join(format!("controller{}", std::env::consts::EXE_SUFFIX))
    })
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// A running process and everything it has printed. Killed when dropped.
struct Process {
    name: String,
    child: Child,
    output: Arc<Mutex<String>>,
}

impl Process {
    fn start(name: &str, exe: &Path, env: &[(&str, String)]) -> Self {
        let mut child = Command::new(exe)
            // Nothing from the developer's environment may leak in, least of all
            // a database that the test would then write to.
            .env_remove("DATABASE_URL")
            .env_remove("JOB_KIND")
            .env_remove("BENCH_OUTPUT")
            .envs(env.iter().map(|(k, v)| (k, v)))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let output = Arc::default();
        capture(child.stdout.take().unwrap(), &output);
        capture(child.stderr.take().unwrap(), &output);
        Self {
            name: name.into(),
            child,
            output,
        }
    }

    fn output(&self) -> String {
        self.output.lock().unwrap().clone()
    }

    /// Wait for a line containing `text` and return it.
    fn wait_for(&self, text: &str) -> String {
        let started = Instant::now();
        loop {
            let output = self.output();
            if let Some(line) = output.lines().find(|line| line.contains(text)) {
                return line.to_string();
            }
            assert!(
                started.elapsed() < LIMIT,
                "{} never printed '{text}'. Its output:\n{output}",
                self.name
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.kill();
        if std::thread::panicking() {
            eprintln!("--- output of {}\n{}", self.name, self.output());
        }
    }
}

fn capture(stream: impl Read + Send + 'static, output: &Arc<Mutex<String>>) {
    let output = Arc::clone(output);
    std::thread::spawn(move || {
        for line in BufReader::new(stream).lines().map_while(Result::ok) {
            let mut output = output.lock().unwrap();
            output.push_str(&line);
            output.push('\n');
        }
    });
}

fn start_master(port: u16) -> Process {
    start_master_with(port, true, "heuristic")
}

fn start_master_with(port: u16, adaptive: bool, predictor: &str) -> Process {
    start_configured_master(port, adaptive, predictor, false)
}

fn start_master_allowing_policies(port: u16) -> Process {
    start_configured_master(port, true, "heuristic", true)
}

fn start_configured_master(
    port: u16,
    adaptive: bool,
    predictor: &str,
    allow_policies: bool,
) -> Process {
    let model =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../models/artifacts/scheduler_mlp.onnx");
    let master = Process::start(
        "master",
        controller_exe(),
        &[
            ("CONTROL_PLANE_BIND_ADDR", format!("127.0.0.1:{port}")),
            ("CONTROLLER_METRICS_BIND_ADDR", "127.0.0.1:0".into()),
            ("SCHEDULER_PREDICTOR", predictor.into()),
            ("SCHEDULER_MODEL_PATH", model.display().to_string()),
            ("SYNTHETIC_TASKS", "false".into()),
            ("ADAPTIVE_SCHEDULING", adaptive.to_string()),
            ("ALLOW_BENCHMARK_POLICIES", allow_policies.to_string()),
            ("WORKER_LEASE_SECONDS", "3".into()),
            ("HEARTBEAT_INTERVAL_SECONDS", "1".into()),
        ],
    );
    master.wait_for(&format!("Predictor: {predictor}"));
    master.wait_for("Master control plane listening");
    master
}

fn start_worker(id: &str, master_port: u16, extra: &[(&str, String)]) -> Process {
    let mut env = vec![
        ("WORKER_ID", id.to_string()),
        ("WORKER_KIND", "real".into()),
        ("WORKER_BIND_ADDR", "127.0.0.1".into()),
        ("WORKER_PORT", free_port().to_string()),
        ("WORKER_METRICS_BIND_ADDR", "127.0.0.1:0".into()),
        ("MASTER_ADDR", format!("http://127.0.0.1:{master_port}")),
    ];
    env.extend_from_slice(extra);
    let worker = Process::start(id, worker_exe(), &env);
    worker.wait_for("registered with");
    worker
}

/// A worker that owns a job and, once done, checks it against its own run.
fn start_origin(master_port: u16, rounds: u32) -> Process {
    start_worker(
        "origin",
        master_port,
        &[
            ("JOB_KIND", "iterated_hash".into()),
            ("JOB_RECORDS", RECORDS.to_string()),
            ("JOB_ROUNDS", rounds.to_string()),
            // Within the first second after a start, a worker's CPU reading covers
            // almost no time and is close to random. The planner could then
            // rightly decide against an equally fast helper.
            ("JOB_START_DELAY_SECONDS", "2".into()),
            ("JOB_COMPARE_LOCAL", "true".into()),
        ],
    )
}

fn assert_result_is_correct(origin: &Process) {
    let comparison = origin.wait_for("comparison:");
    assert!(comparison.contains("RESULT IDENTICAL"), "{comparison}");
    println!("{}\n{comparison}", origin.wait_for("COMPLETED in"));
}

#[test]
fn job_is_computed_by_several_real_processes() {
    let port = free_port();
    let master = start_master(port);
    let helpers = ["helper-a", "helper-b"].map(|id| start_worker(id, port, &[]));
    let origin = start_origin(port, LONG_JOB_ROUNDS);

    assert_result_is_correct(&origin);
    assert!(
        origin
            .wait_for("COMPLETED in")
            .contains(", confirmed by master")
    );
    for helper in &helpers {
        origin.wait_for(&format!("executed by {}", helper.name));
        assert!(
            helper
                .wait_for("delivered after")
                .contains("RESULT_DISPOSITION_ACCEPTED")
        );
    }
    master.wait_for("JOB_STATE_COMPLETED by origin");
}

#[test]
fn short_job_is_not_offloaded() {
    let port = free_port();
    let master = start_master(port);
    let helper = start_worker("helper", port, &[]);
    let origin = start_origin(port, 1);

    assert_result_is_correct(&origin);
    origin.wait_for("LOCAL (insufficient_benefit)");
    master.wait_for("JOB_STATE_COMPLETED by origin");
    assert!(!helper.output().contains("[SUBTASK]"));
}

#[test]
fn worker_killed_during_execution_is_replaced() {
    let port = free_port();
    let master = start_master(port);
    let mut victim = start_worker("victim", port, &[]);
    let survivor = start_worker("survivor", port, &[]);
    let origin = start_origin(port, LONG_JOB_ROUNDS);

    victim.wait_for("accepted:");
    survivor.wait_for("accepted:");
    victim.kill();
    assert!(
        !victim.output().contains("delivered"),
        "the victim must die while it is still computing"
    );

    assert_result_is_correct(&origin);
    let failure = master.wait_for("failed on victim");
    assert!(failure.contains("worker_lost"), "{failure}");
    assert!(!origin.output().contains("executed by victim"));
    assert!(
        origin
            .wait_for("COMPLETED in")
            .contains(", confirmed by master")
    );
}

#[test]
fn origin_finishes_its_job_when_the_master_restarts() {
    let port = free_port();
    let mut master = start_master(port);
    let helper = start_worker("helper", port, &[]);
    let origin = start_origin(port, LONG_JOB_ROUNDS);

    helper.wait_for("accepted:");
    master.kill();
    let restarted = start_master(port);

    assert_result_is_correct(&origin);
    origin.wait_for("recovered by origin");
    assert!(
        origin
            .wait_for("COMPLETED in")
            .contains("NOT confirmed by master")
    );
    // Both workers come back, but the unknown job is not reported as complete.
    restarted.wait_for("Registered origin");
    restarted.wait_for("Registered helper");
    assert!(!restarted.output().contains("JOB_STATE_COMPLETED"));
}

/// A large job over helpers of different size, one with a single core. Their
/// shares are cut into several parts, which must go where the plan put them.
/// Adaptation is off: it rightly moves parts if this machine slows down meanwhile.
#[test]
fn parts_go_to_the_workers_they_were_planned_for() {
    let port = free_port();
    let master = start_master_with(port, false, "onnx");
    let cores = |n: u32| ("WORKER_CPU_CORES", n.to_string());
    let _small = start_worker("small", port, &[cores(1)]);
    let _big = start_worker("big", port, &[cores(4)]);
    let origin = start_worker(
        "origin",
        port,
        &[
            cores(2),
            ("JOB_KIND", "iterated_hash".into()),
            ("JOB_RECORDS", "3000000".into()),
            ("JOB_ROUNDS", (LONG_JOB_ROUNDS / 200).to_string()),
            ("JOB_START_DELAY_SECONDS", "2".into()),
            ("JOB_COMPARE_LOCAL", "true".into()),
        ],
    );

    assert_result_is_correct(&origin);
    let plan = master.wait_for("remote_records=[");
    println!("{plan}");
    let parts = plan.split_once("remote_records=[").unwrap().1;
    let parts: Vec<&str> = parts
        .split_once(']')
        .unwrap()
        .0
        .split(", ")
        .filter_map(|part| Some(part.split_once(':')?.0))
        .collect();
    assert!(parts.len() > 2, "{plan}");
    for (index, worker) in parts.iter().enumerate() {
        origin.wait_for(&format!("part {index}: executed by {worker} in"));
    }
    assert!(!master.output().contains("failed on"));
    master.wait_for("JOB_STATE_COMPLETED by origin");
}

/// The benchmark runner against a real master: every policy completes the same
/// job with the same result, and each run is recorded.
#[test]
fn benchmark_records_every_policy() {
    let port = free_port();
    let _master = start_master_allowing_policies(port);
    let _helper = start_worker("helper", port, &[]);
    let output = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("bench-{port}.jsonl"));
    let _ = std::fs::remove_file(&output);
    let origin = start_worker(
        "origin",
        port,
        &[
            ("BENCH_OUTPUT", output.display().to_string()),
            ("BENCH_ENVIRONMENT", "loopback".into()),
            ("BENCH_CASES", format!("2000x{LONG_JOB_ROUNDS}")),
            ("BENCH_RUNS", "1".into()),
            ("BENCH_WARMUP", "1".into()),
            ("BENCH_PAUSE_MS", "100".into()),
            ("JOB_START_DELAY_SECONDS", "2".into()),
        ],
    );
    origin.wait_for("[BENCH] FINISHED");

    let lines = std::fs::read_to_string(&output).unwrap();
    std::fs::remove_file(&output).unwrap();
    let jobs: Vec<&str> = lines
        .lines()
        .filter(|l| l.contains(r#""type":"job""#))
        .collect();
    assert_eq!(jobs.len(), 7, "{lines}");
    assert!(
        jobs.iter().all(|job| job.contains(r#""failure":null"#)),
        "{lines}"
    );
    let checksum = |job: &str| job.split_once("result_sha256").unwrap().1[..70].to_string();
    assert!(
        jobs.iter().all(|job| checksum(job) == checksum(jobs[0])),
        "{lines}"
    );
    for policy in ["round_robin", "least_loaded"] {
        let label = format!(r#""policy":"{policy}""#);
        let job = jobs.iter().find(|job| job.contains(&label)).unwrap();
        assert!(job.contains(r#""remote_busy_ms":{"helper":"#), "{job}");
    }
}
