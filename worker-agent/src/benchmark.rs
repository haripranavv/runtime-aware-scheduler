//! Runs the same jobs under every scheduling policy and records what happened.
//!
//! The policies take turns in an order that is random but determined by a seed.
//! Changing conditions, such as a warming laptop or a busy wireless channel,
//! therefore affect all of them alike instead of the one that happens to run last.
//!
//! Results are appended to a new file as they arrive, one JSON object per line.
//! `benchmarks/analyze.py` summarizes such files. Failed runs are recorded too.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use scheduler_core::offload::{MAX_JOB_RECORDS, RECORD_BYTES, payload_sha256};
use serde_json::{Value, json};

use crate::WorkerState;
use crate::job_owner::{JobOutcome, JobOwner, JobSpec, PartSource};
use crate::windows_telemetry::on_battery;
use crate::worker::{JobKind, SchedulingPolicy};

const POLICIES: [(&str, SchedulingPolicy); 6] = [
    ("adaptive", SchedulingPolicy::Adaptive),
    ("adaptive_cold", SchedulingPolicy::AdaptiveCold),
    ("static", SchedulingPolicy::Static),
    ("local_only", SchedulingPolicy::LocalOnly),
    ("round_robin", SchedulingPolicy::RoundRobin),
    ("least_loaded", SchedulingPolicy::LeastLoaded),
];
/// By then the master is not going to answer, or refuses every job.
const FAILURES_BEFORE_STOPPING: u32 = 3;

type Policy = (&'static str, SchedulingPolicy);

/// Size of one job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Case {
    records: u64,
    rounds: u32,
}

pub struct Benchmark {
    output: PathBuf,
    /// Where it runs, such as `loopback` or `wlan`. Results from different
    /// environments must not be mixed.
    environment: String,
    /// What was going on, such as `normal` or `straggler`.
    scenario: String,
    policies: Vec<Policy>,
    cases: Vec<Case>,
    runs: u32,
    /// Jobs run beforehand with the adaptive policy, so that it has learned
    /// something. Recorded, but marked.
    warmup: u32,
    seed: u64,
    pause: Duration,
    start_delay: Duration,
}

fn parse_policies(raw: &str) -> Result<Vec<Policy>, String> {
    raw.split(',')
        .map(|name| {
            let name = name.trim();
            let known = POLICIES.iter().find(|(label, _)| *label == name);
            known.copied().ok_or_else(|| {
                let known: Vec<_> = POLICIES.iter().map(|(label, _)| *label).collect();
                format!(
                    "BENCH_POLICIES: '{name}' is not one of {}",
                    known.join(", ")
                )
            })
        })
        .collect()
}

fn parse_cases(raw: &str) -> Result<Vec<Case>, String> {
    raw.split(',')
        .map(|case| {
            let parsed = case.trim().split_once('x').and_then(|(records, rounds)| {
                Some(Case {
                    records: records.parse().ok()?,
                    rounds: rounds.parse().ok()?,
                })
            });
            parsed
                .filter(|c| (1..=MAX_JOB_RECORDS).contains(&c.records) && c.rounds > 0)
                .ok_or_else(|| {
                    format!("BENCH_CASES: '{case}' is not <records>x<rounds>, as in 20000x300000")
                })
        })
        .collect()
}

/// The order of `count` items for one block of runs.
fn shuffled(count: usize, seed: &mut u64) -> Vec<usize> {
    let mut order: Vec<usize> = (0..count).collect();
    for i in (1..count).rev() {
        // SplitMix64
        *seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        order.swap(i, ((z ^ (z >> 31)) % (i as u64 + 1)) as usize);
    }
    order
}

impl Benchmark {
    /// Requested by naming an output file in `BENCH_OUTPUT`.
    pub fn from_env() -> Result<Option<Self>, String> {
        fn text(key: &str, default: &str) -> String {
            std::env::var(key)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| default.into())
        }
        fn number<T: std::str::FromStr>(key: &str, default: &str) -> Result<T, String> {
            let raw = text(key, default);
            raw.parse()
                .map_err(|_| format!("{key}='{raw}' is not a valid number"))
        }

        let output = text("BENCH_OUTPUT", "");
        if output.is_empty() {
            return Ok(None);
        }
        let environment = text("BENCH_ENVIRONMENT", "");
        if environment.is_empty() {
            return Err("BENCH_ENVIRONMENT must say where this runs: loopback or wlan".into());
        }
        let all: Vec<_> = POLICIES.iter().map(|(label, _)| *label).collect();
        Ok(Some(Self {
            output: output.into(),
            environment,
            scenario: text("BENCH_SCENARIO", "normal"),
            policies: parse_policies(&text("BENCH_POLICIES", &all.join(",")))?,
            cases: parse_cases(&text("BENCH_CASES", "20000x300000"))?,
            runs: number("BENCH_RUNS", "10")?,
            warmup: number("BENCH_WARMUP", "3")?,
            seed: number("BENCH_SEED", "1")?,
            pause: Duration::from_millis(number("BENCH_PAUSE_MS", "2000")?),
            start_delay: Duration::from_secs(number("JOB_START_DELAY_SECONDS", "5")?),
        }))
    }

    /// Every job in the order in which it is run: warm-up, policy, case, run.
    fn schedule(&self) -> Vec<(bool, Policy, Case, u32)> {
        let mut jobs = Vec::new();
        let adaptive = self.policies.iter().find(|(label, _)| *label == "adaptive");
        if let (Some(adaptive), Some(case)) = (adaptive, self.cases.first()) {
            jobs.extend((0..self.warmup).map(|run| (true, *adaptive, *case, run)));
        }
        let mut seed = self.seed;
        for run in 0..self.runs {
            let combinations = self.cases.len() * self.policies.len();
            for index in shuffled(combinations, &mut seed) {
                let policy = self.policies[index % self.policies.len()];
                let case = self.cases[index / self.policies.len()];
                jobs.push((false, policy, case, run));
            }
        }
        jobs
    }

    pub async fn run(self, owner: JobOwner, state: Arc<Mutex<WorkerState>>) {
        // Existing results are never overwritten.
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&self.output);
        let mut file = match file {
            Ok(file) => file,
            Err(error) => {
                return eprintln!("[BENCH] cannot create {}: {error}", self.output.display());
            }
        };
        tokio::time::sleep(self.start_delay).await;
        if let Err(error) = self.measure(&owner, &state, &mut file).await {
            eprintln!("[BENCH] STOPPED: {error}");
        } else {
            println!("[BENCH] FINISHED: {}", self.output.display());
        }
    }

    async fn measure(
        &self,
        owner: &JobOwner,
        state: &Mutex<WorkerState>,
        file: &mut File,
    ) -> Result<(), String> {
        let jobs = self.schedule();
        let header = {
            let state = state.lock().unwrap();
            let labels: Vec<_> = self.policies.iter().map(|(label, _)| label).collect();
            let cases: Vec<_> = self
                .cases
                .iter()
                .map(|c| json!({"records": c.records, "rounds": c.rounds}))
                .collect();
            json!({
                "type": "benchmark",
                "environment": self.environment,
                "scenario": self.scenario,
                "started_at": Utc::now().to_rfc3339(),
                "origin": state.profile.worker_id,
                "origin_cpu_threads": state.profile.cpu_cores,
                "agent_version": env!("CARGO_PKG_VERSION"),
                "debug_build": cfg!(debug_assertions),
                "policies": labels,
                "cases": cases,
                "runs": self.runs,
                "warmup": self.warmup,
                "seed": self.seed,
                "pause_ms": self.pause.as_millis() as u64,
            })
        };
        write_line(file, &header, &self.output)?;

        let mut failures = 0;
        for (number, (is_warmup, (label, policy), case, run)) in jobs.iter().enumerate() {
            tokio::time::sleep(self.pause).await;
            println!(
                "[BENCH] {}/{}: {label}, {} records x {} rounds",
                number + 1,
                jobs.len(),
                case.records,
                case.rounds
            );
            let spec = JobSpec {
                policy: Some(*policy),
                ..JobSpec::sample(JobKind::IteratedHash, case.records, case.rounds)
            };
            let started_at = Utc::now().to_rfc3339();
            let battery_before = on_battery();
            let outcome = owner.run(spec).await;
            let power_watts = state.lock().unwrap().assumed_power_watts();

            let mut record = match &outcome {
                Ok(outcome) => describe(outcome, *policy, power_watts),
                Err(error) => json!({"failure": error}),
            };
            let fields = json!({
                "type": "job",
                "environment": self.environment,
                "scenario": self.scenario,
                "started_at": started_at,
                "policy": label,
                "records": case.records,
                "rounds": case.rounds,
                "run": run,
                "warmup": is_warmup,
                // Of the origin, before and after the job.
                "on_battery": [battery_before, on_battery()],
            });
            if let (Value::Object(record), Value::Object(fields)) = (&mut record, fields) {
                record.extend(fields);
            }
            write_line(file, &record, &self.output)?;

            let was_planned = outcome.is_ok_and(|outcome| outcome.plan.is_some());
            failures = if was_planned { 0 } else { failures + 1 };
            if failures >= FAILURES_BEFORE_STOPPING {
                return Err(format!(
                    "the master planned none of the last {failures} jobs. Is it running with \
                     ALLOW_BENCHMARK_POLICIES=true?"
                ));
            }
        }
        Ok(())
    }
}

fn write_line(file: &mut File, line: &Value, path: &Path) -> Result<(), String> {
    writeln!(file, "{line}")
        .and_then(|()| file.flush())
        .map_err(|error| format!("cannot write to {}: {error}", path.display()))
}

/// Why a finished job must not be counted as a run of its policy, if so.
fn defect(outcome: &JobOutcome, policy: SchedulingPolicy) -> Option<&'static str> {
    match &outcome.plan {
        None => Some("the master did not plan the job"),
        Some(plan) if plan.policy != Some(policy as i32) => {
            Some("the master did not use the requested policy")
        }
        Some(_) if !outcome.confirmed_by_master => {
            Some("the master did not confirm the job; attempts are unknown")
        }
        Some(_) => None,
    }
}

fn describe(outcome: &JobOutcome, policy: SchedulingPolicy, origin_watts: f64) -> Value {
    let timings = &outcome.timings;
    let origin_ms = timings.own_ms + timings.recovery_ms;
    // Time each worker spent computing. That of an attempt without a result is not
    // known; until it ended is an upper bound.
    let mut remote_ms: BTreeMap<&str, f64> = BTreeMap::new();
    let mut discarded_ms = 0.0;
    let mut payload_bytes = 0;
    let mut attempts = Vec::new();
    for attempt in &outcome.attempts {
        let size = attempt.records * RECORD_BYTES;
        payload_bytes += size;
        if let Some(ms) = attempt.execution_ms {
            *remote_ms.entry(&attempt.worker_id).or_default() += ms;
            // The result, to the master and on to the origin.
            payload_bytes += 2 * size;
        } else {
            discarded_ms += attempt.turnaround_ms;
        }
        attempts.push(json!({
            "part": attempt.index,
            "worker": attempt.worker_id,
            "records": attempt.records,
            "outcome": attempt.outcome,
            "backup": attempt.is_backup,
            "expected_ms": attempt.expected_ms,
            "execution_ms": attempt.execution_ms,
            "input_delivery_ms": attempt.input_delivery_ms,
            "turnaround_ms": attempt.turnaround_ms,
        }));
    }

    let mut energy = origin_watts * origin_ms / 1000.0;
    let mut recovered = 0;
    let mut parts = Vec::new();
    let mut remote_overhead_ms = 0.0;
    let planned = outcome.plan.iter().flat_map(|plan| &plan.remote_records);
    for (index, records) in (0_u32..).zip(planned) {
        // The input, from the origin to the master.
        payload_bytes += records * RECORD_BYTES;
        let timing = timings.parts.get(&index);
        let mut part = json!({
            "part": index,
            "records": records,
            "submit_ms": timing.map(|(submit, _)| submit),
            "turnaround_ms": timing.map(|(_, turnaround)| turnaround),
        });
        match outcome.parts.get(&index) {
            Some(PartSource::Remote {
                worker_id,
                execution_time_ms,
                estimated_energy_joules,
            }) => {
                energy += estimated_energy_joules;
                part["worker"] = json!(worker_id);
                part["execution_ms"] = json!(execution_time_ms);
                if let Some((_, turnaround)) = timing {
                    remote_overhead_ms += turnaround - execution_time_ms;
                }
            }
            Some(PartSource::Recovered(reason)) => {
                recovered += 1;
                part["recovered"] = json!(reason);
            }
            None => {}
        }
        parts.push(part);
    }

    let checksum: String = payload_sha256(&outcome.result)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let plan = outcome.plan.as_ref();
    json!({
        "job_id": outcome.job_id,
        "failure": defect(outcome, policy),
        "result_sha256": checksum,
        "total_ms": outcome.elapsed.as_secs_f64() * 1000.0,
        "decision": plan.map_or("none", |p| p.reason.as_str()),
        "local_records": plan.map(|p| p.local_records),
        "planning_ms": plan.map(|p| p.planning_ms),
        "decision_ms": plan.map(|p| p.decision_ms),
        "plan_round_trip_ms": timings.plan_ms,
        "estimated_local_ms": plan.map(|p| p.estimated_local_ms),
        "estimated_total_ms": plan.map(|p| p.estimated_offload_ms),
        "origin_busy_ms": origin_ms,
        "remote_busy_ms": remote_ms,
        "discarded_attempt_ms": discarded_ms,
        "remote_overhead_ms": remote_overhead_ms,
        "payload_bytes": payload_bytes,
        "energy_joules_estimated": energy,
        "recovered_parts": recovered,
        "parts": parts,
        "attempts": attempts,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job_owner::JobTimings;
    use crate::worker::{AttemptReport, JobPlan};

    fn benchmark(runs: u32) -> Benchmark {
        Benchmark {
            output: PathBuf::new(),
            environment: "test".into(),
            scenario: "normal".into(),
            policies: POLICIES.to_vec(),
            cases: parse_cases("100x5, 7x9").unwrap(),
            runs,
            warmup: 2,
            seed: 1,
            pause: Duration::ZERO,
            start_delay: Duration::ZERO,
        }
    }

    #[test]
    fn every_policy_runs_every_case_equally_often_in_a_repeatable_order() {
        let jobs = benchmark(10).schedule();
        assert_eq!(jobs, benchmark(10).schedule());
        let (warmup, measured) = jobs.split_at(2);
        assert!(warmup.iter().all(|job| job.0 && job.1.0 == "adaptive"));
        assert_eq!(measured.len(), 10 * 2 * POLICIES.len());
        for block in measured.chunks(2 * POLICIES.len()) {
            for policy in POLICIES {
                for case in benchmark(1).cases {
                    let count = block.iter().filter(|j| j.1 == policy && j.2 == case);
                    assert_eq!(count.count(), 1);
                }
            }
        }
        let order = |block: usize| -> Vec<_> {
            let block = measured.chunks(2 * POLICIES.len()).nth(block).unwrap();
            block.iter().map(|job| (job.1, job.2.records)).collect()
        };
        assert_ne!(order(0), order(1));
    }

    #[test]
    fn invalid_settings_are_refused() {
        assert!(parse_policies("adaptive,heft").is_err());
        for cases in ["", "100", "0x5", "100x0", "100x5,"] {
            assert!(parse_cases(cases).is_err(), "{cases}");
        }
    }

    fn outcome() -> JobOutcome {
        let attempt = |worker: &str, outcome: &str, execution_ms| AttemptReport {
            worker_id: worker.into(),
            records: 10,
            outcome: outcome.into(),
            execution_ms,
            turnaround_ms: 50.0,
            ..AttemptReport::default()
        };
        JobOutcome {
            job_id: "job".into(),
            result: vec![0; 160],
            plan: Some(JobPlan {
                policy: Some(SchedulingPolicy::RoundRobin as i32),
                local_records: 10,
                remote_records: vec![10],
                ..JobPlan::default()
            }),
            parts: BTreeMap::from([(
                0,
                PartSource::Remote {
                    worker_id: "b".into(),
                    execution_time_ms: 40.0,
                    estimated_energy_joules: 2.0,
                },
            )]),
            elapsed: Duration::from_millis(100),
            confirmed_by_master: true,
            timings: JobTimings {
                own_ms: 90.0,
                recovery_ms: 10.0,
                parts: BTreeMap::from([(0, (5.0, 60.0))]),
                ..JobTimings::default()
            },
            attempts: vec![
                attempt("a", "worker_lost", None),
                attempt("b", "completed", Some(40.0)),
            ],
        }
    }

    #[test]
    fn a_record_adds_up_what_was_measured() {
        let record = describe(&outcome(), SchedulingPolicy::RoundRobin, 50.0);
        assert_eq!(record["failure"], Value::Null);
        assert_eq!(record["total_ms"], 100.0);
        assert_eq!(record["origin_busy_ms"], 100.0);
        assert_eq!(record["remote_busy_ms"], json!({"b": 40.0}));
        assert_eq!(record["discarded_attempt_ms"], 50.0);
        assert_eq!(record["remote_overhead_ms"], 20.0);
        // Input to the master and to two workers, result over two links.
        assert_eq!(record["payload_bytes"], 5 * 80);
        // 50 W for 100 ms, and what the worker estimated.
        assert_eq!(record["energy_joules_estimated"], 7.0);
    }

    #[test]
    fn jobs_run_under_another_policy_or_unconfirmed_are_marked() {
        let expected = SchedulingPolicy::RoundRobin;
        assert!(describe(&outcome(), SchedulingPolicy::Adaptive, 0.0)["failure"].is_string());
        let unconfirmed = JobOutcome {
            confirmed_by_master: false,
            ..outcome()
        };
        assert!(describe(&unconfirmed, expected, 0.0)["failure"].is_string());
        let unplanned = JobOutcome {
            plan: None,
            ..outcome()
        };
        assert!(describe(&unplanned, expected, 0.0)["failure"].is_string());
    }
}
