# Phase 2 — Distributed task offloading

A worker that owns a job can have parts of it computed by other workers. The
master decides whether that is worthwhile, chooses the workers with the existing
multi-objective scheduler and tracks every part until it is accounted for.

This has been tested between separate processes on one machine (loopback). It has
**not** been validated between laptops on a wireless LAN.

## What can be offloaded

One kind of job, and only that one:

| `JOB_KIND` | Computation | Partitionable |
|---|---|---|
| `iterated_hash` | Hashes each 64-bit record `rounds` times, independently of the others | Yes |
| `hash_chain` | Same, but each record depends on the previous result | No; always runs on its owner |

Arbitrary programs cannot be partitioned. Another job kind needs its own kernel
and a proof that its parts are independent; see `worker-agent/src/partition.rs`.

## Responsibilities

| Role | Does | Does not |
|---|---|---|
| **Original worker** (origin) | Owns the job and its input, estimates the local cost, decides whether the job can be split, creates the subtasks, computes its own share, verifies and aggregates results, reports the end of the job | Choose remote workers |
| **Master** | Decides whether to offload and how large each part is, selects workers, relays inputs and results, authenticates workers, verifies ownership and checksums, retries, tracks state | Own, split, execute or aggregate a job |
| **Remote worker** | Executes assigned subtasks, returns the result with its measured duration | Know about the rest of the job |

Payloads go through the master. Worker ports therefore only need to be reachable
from the master, as in Phase 1. The price is that each payload crosses two links,
which the offloading decision takes into account.

### Simulated and real workers

A simulated worker (`WORKER_KIND=simulated`) waits instead of computing, so it has
no result to return. It is never given a subtask, refuses one if asked, and cannot
own a job. Simulated workers continue to serve the synthetic tasks of the
controller's own scheduling loop. Everything described here runs on workers with
`WORKER_KIND=real`, which compute on the CPU.

## Execution flow

```text
 Original worker                    Master                        Remote workers
       |                               |                                |
       | 1 SubmitJob (description) --> |                                |
       |                               | 2 GetTelemetry --------------> |
       |                               |   rank, compare with local     |
       | <------------- 3 JobPlan ---- |                                |
       |                               |                                |
       | 4 split the input             |                                |
       | 5 SubmitSubtask (per part) -> | 6 rank again, AssignSubtask -> |
       |   compute own share           |                                | 7 compute
       |                               | <----- 8 ReportSubtaskResult - |
       | 9 CollectOutcome -----------> |   verify, record               |
       | <------------- result ------- |                                |
       | 10 verify, aggregate          |                                |
       | 11 ReportJob ---------------> | 12 every part accounted for?   |
       | <------------- confirmed ---- |                                |
```

The job description contains no input data. A job that stays local transfers none.

## The offloading decision

1. The origin times short samples of the job for 0.15 s and extrapolates
   `estimated_local_ms` from the fastest.
2. The master reads fresh telemetry from the origin and all live real workers.
3. The existing scheduler ranks them, using the heuristic or, if configured, the
   ONNX model, with the existing weights (0.8 time, 0.1 energy, 0.1 network). Its
   time and energy estimates are scaled so that the origin's estimate equals the
   origin's own sample.
4. For the best 1, 2, ... workers, the master calculates the split with which all
   participants finish at the same time:

   ```text
   remote part with share s:  fixed + s * (transfer + execution)
   fixed    = 2 * (origin latency + worker latency) + coordination overhead
   transfer = input and result over both links
   ```

   Latency is the reported value, or half of the round trip just observed if that
   is longer.
5. Each split is scored with the scheduler's weights:

   ```text
   benefit = w_time    * (T_local - T_split) / T_local
           + w_energy  * (E_local - E_split) / E_local
           - w_network * network time / T_local
   ```

The best split is used only if it is faster than local execution and its benefit
is positive and at least `OFFLOAD_MIN_BENEFIT`. Otherwise the job stays local, and
the plan states why:

| Reason | Meaning |
|---|---|
| `beneficial` | Offloaded |
| `insufficient_benefit` | Transfer, latency and coordination cost too much for the gain |
| `no_eligible_remote_worker` | No other live real worker can take the work |
| `not_partitionable` | The job kind cannot be split |
| `origin_unreachable`, `origin_not_rankable`, `unusable_estimate` | No reliable comparison was possible |

### Placing the parts

Since Phase 3, a placement is also reviewed when conditions have deteriorated, and a
straggling part is given a backup. See
[adaptive scheduling](phase3-adaptive-scheduling.md). The rules below still apply.

Each part is sized for one particular worker, and the estimates hold only if it runs
there. The master therefore remembers that worker and gives it the part:

- A worker receives no more parts at a time than it has cores. Before offering one,
  the master asks for its current number of tasks (`GetWorkerStatus`). The remaining
  parts wait and follow as soon as a core is free.
- If the worker is busy with work other than this job, the part waits for up to
  `SUBTASK_TIMEOUT_SECONDS`.
- Only if the worker is gone, does not answer twice in a row, has failed this part, or stays busy
  for longer does the scheduler choose another one, with fresh telemetry and among
  the workers with a free core. Workers that are already part of the plan come first.
- If no worker is left, the origin computes the part.

A worker without a free core has not failed: waiting uses up no attempt, and the part
is not barred from that worker.

**All energy values are estimates** derived from an assumed power range and
utilization. Nothing in this system measures energy physically.

## Job lifecycle

```text
                 +--> LOCAL_ONLY ------------------------------+
 SubmitJob ------+                                             +--> COMPLETED
                 +--> AWAITING_SUBTASKS --> RUNNING --> AGGREGATING
                                                               +--> FAILED
```

| State | Meaning |
|---|---|
| `LOCAL_ONLY` | The origin runs the whole job |
| `AWAITING_SUBTASKS` | Planned; not all inputs have arrived |
| `RUNNING` | All inputs arrived; at least one subtask is unfinished |
| `AGGREGATING` | All subtasks have ended; the origin has not reported yet |
| `COMPLETED` | The origin reported success and every subtask is accounted for |
| `FAILED` | The origin reported failure, or it disappeared |

Any unfinished state can lead to `FAILED`. The master never completes a job by
itself. It also refuses a report of success unless each subtask was either
completed remotely *and* handed to the origin, or is named by the origin as
computed by itself.

## Subtask lifecycle

```text
 PLANNED --> PENDING --> ASSIGNED --> RUNNING --> COMPLETED
                ^            |           |            |
                +-- retry ---+-----------+            | (rejected by the origin)
                |                                     v
                +--> FAILED -----------------> RECOVERED_BY_ORIGIN
```

A subtask is named `<job_id>/<index>`, so its parent is always visible. Each
attempt has its own `assignment_id`.

## Protocol

Phase 1 messages and field numbers are unchanged. Added to `proto/worker.proto`:

| Service (served by) | RPC | Caller | Purpose |
|---|---|---|---|
| `JobService` (master) | `SubmitJob` | origin | Describe a job, receive its plan |
| | `SubmitSubtask` | origin | Hand over the input of one part |
| | `CollectOutcome` | origin | Wait for the next finished part |
| | `ReportJob` | origin | Report how the job ended |
| | `ReportSubtaskResult` | remote worker | Deliver a result |
| `WorkerService` (worker) | `AssignSubtask` | master | Assign a part; returns once it is accepted |

`JobService` shares the control plane's port, 50060, so no further firewall rule is
needed.

- **Identity.** Every call carries the worker ID and the session token from its
  registration, and must come from the address that registered. The master sends
  a worker its own token with each assignment, so a worker does not accept
  subtasks from anyone else who can reach its port. As in Phase 1, the token
  travels in plaintext: it identifies, but does not secure.
- **Ownership.** Only a job's origin can submit parts, collect or report. Only the
  worker holding the current assignment can deliver its result.
- **Integrity.** Inputs and results carry SHA-256 checksums, which are checked at
  every hop. The origin also recomputes three records of each remote result.
- **Repeated messages.** Repeating any call is harmless. The same job ID returns
  the same plan, a repeated result is answered with `DUPLICATE`, and outcomes are
  returned until acknowledged while the origin aggregates each part only once.
- **Size.** A part has at most 262,144 records (2 MiB) and is divided further if
  necessary. A job has at most 8,388,608 records (64 MiB).

## Failure handling

| Event | Reaction |
|---|---|
| Planned worker has no free core | Part waits for it, see [Placing the parts](#placing-the-parts) |
| Worker refuses or cannot be reached | Next worker by ranking |
| Worker reports failure, or its result fails verification | Next worker |
| Worker's lease lapses, or it registers again | Its attempts are replaced (`worker_lost`) |
| No result before the deadline | Attempt is replaced (`timeout`) |
| Late result of a replaced attempt | Discarded (`STALE`) |
| No attempts or workers left | Returned to the origin, which computes the part |
| Origin rejects a result | Origin computes the part |
| Master does not answer for 10 s, or restarted | Origin computes what is missing; the job is reported as **not confirmed by master** |
| Origin without a lease for 60 s, or silent for 10 minutes (longer for long jobs) | Job is marked `FAILED` |

A worker that failed a subtask is not given it again. Repeating one is safe because
the computation has no side effects.

**Waiting for the master.** While handing out parts, the origin waits for a master that
does not answer for 10 s *in total*, however many parts are left. While it waits for
results, the 10 s start again with every answer. Only failed calls and the pauses
between them count, so a slow but successful transfer is not cut short. After that the
origin stops asking, computes everything missing, and tries for at most 2 s more to
report the job.

**Master restart.** Jobs exist only in the master's memory. After a restart it knows
none of them: it answers `NOT_FOUND`, refuses late results, and never reports such
a job as completed. The origin still obtains its result by computing the missing
parts itself. Unfinished jobs are not resumed.

## Running a demo on one machine

Requires Windows. Build once:

```powershell
cargo build --release --workspace
```

Then use four PowerShell windows, each in the repository folder.

**1 — Master**

```powershell
$env:CONTROL_PLANE_BIND_ADDR = "127.0.0.1:50060"
$env:SYNTHETIC_TASKS = "false"
.\target\release\controller.exe
```

**2 and 3 — Remote workers** (use `helper-b` and `50052` in the second window)

```powershell
$env:MASTER_ADDR = "http://127.0.0.1:50060"
$env:WORKER_BIND_ADDR = "127.0.0.1"
$env:WORKER_KIND = "real"
$env:WORKER_ID = "helper-a"
$env:WORKER_PORT = "50051"
.\target\release\worker-agent.exe
```

**4 — Original worker**

```powershell
$env:MASTER_ADDR = "http://127.0.0.1:50060"
$env:WORKER_BIND_ADDR = "127.0.0.1"
$env:WORKER_KIND = "real"
$env:WORKER_ID = "origin"
$env:WORKER_PORT = "50053"
$env:JOB_KIND = "iterated_hash"
$env:JOB_RECORDS = "20000"
$env:JOB_ROUNDS = "300000"
$env:JOB_COMPARE_LOCAL = "true"
.\target\release\worker-agent.exe
```

The master prints the estimates for every candidate and its decision. The origin
prints the plan, where each part was computed, and the result's checksum. With `JOB_COMPARE_LOCAL` it then runs the whole job alone and compares:

```text
[JOB] job-7cb6...: OFFLOAD (beneficial); 6338 records here, 13662 in 2 remote part(s)
[JOB] job-7cb6... part 0: executed by helper-a in 11091 ms (measured), 887.2 J (estimated, not measured)
[JOB] job-7cb6... part 1: executed by helper-b in 11111 ms (measured), 888.6 J (estimated, not measured)
[JOB] job-7cb6... COMPLETED in 11284 ms (estimated local-only: 35269 ms), confirmed by master, sha256=6f66...
[JOB] job-7cb6... comparison: RESULT IDENTICAL, local-only run took 25283 ms (measured), speedup 2.24x
```

These figures are from one run on a 16-thread laptop. Another run of the same job
gave 2.75x: the speed of the machine changes between the two halves of the
comparison, and with it the estimate. All processes share one machine and there is
no real network between them, so the figures show that the mechanism works and say
nothing about performance on a wireless LAN.

Variations, each needing a restart of the origin:

- `$env:JOB_ROUNDS = "1"`: too little work; the plan says `insufficient_benefit`.
- `$env:JOB_KIND = "hash_chain"`: the plan says `not_partitionable`.
- Close a helper's window while it computes: the master logs `worker_lost` once the
  lease lapses (15 s by default) and reassigns the part.
- Stop the master while the helpers compute: the origin finishes by itself and
  prints `NOT confirmed by master`.

For several laptops, follow [the wireless LAN setup guide](phase1-wlan-setup.md)
and use the master's address in `MASTER_ADDR`. That setup is still to be validated.

## Configuration

**Master**

| Variable | Default | Purpose |
|---|---|---|
| `OFFLOAD_MIN_BENEFIT` | `0.05` | Smallest benefit for which a job is offloaded |
| `OFFLOAD_COORDINATION_OVERHEAD_MS` | `20` | Assumed fixed cost per remote part |
| `OFFLOAD_MAX_REMOTE_WORKERS` | `8` | Most remote workers per job; `0` disables offloading |
| `SUBTASK_TIMEOUT_SECONDS` | `10` | Shortest deadline; four times the estimated job duration is added. Also the longest wait for a worker busy with other work |
| `SUBTASK_MAX_ATTEMPTS` | `3` | Attempts per subtask |
| `ALLOW_BENCHMARK_POLICIES` | `false` | Lets a job choose its scheduling policy, see [the benchmarks](phase4-benchmarks.md) |
| `SYNTHETIC_TASKS` | `true` | `false` stops the controller's own task generator |

**Original worker**

| Variable | Default | Purpose |
|---|---|---|
| `JOB_KIND` | unset | `iterated_hash` or `hash_chain`; unset means it owns no job |
| `JOB_RECORDS` | `20000` | Number of records |
| `JOB_ROUNDS` | `200000` | Rounds per record |
| `JOB_START_DELAY_SECONDS` | `5` | Wait after the start, so that other workers can register and CPU readings settle |
| `JOB_COMPARE_LOCAL` | `false` | Afterwards run the job locally as well and compare |

## Monitoring and persistence

The controller's metrics gain these, all prefixed `scheduler_controller_`:
`jobs_planned_total`, `jobs_finished_total`, `jobs_active`,
`subtask_assignments_total`, `subtask_attempt_failures_total`,
`subtask_results_total` and `job_calls_refused_total`.

With `DATABASE_URL` set, each subtask attempt is stored in the existing tables as a
task, a scheduling decision and an execution record; the task ID contains the job
ID. The database schema is unchanged. Jobs themselves are not stored, and nothing
is read back after a restart.

## Tests

```powershell
cargo test --workspace
```

| Where | Covers |
|---|---|
| `scheduler-core/src/offload.rs` | The decision and the split |
| `controller/src/jobs.rs` | Every state transition, without network |
| `controller/src/offload_tests.rs` | The master over loopback gRPC with scripted workers |
| `worker-agent/src/*_tests.rs`, `partition.rs` | Origin and remote worker against a scripted master |
| `worker-agent/tests/offload_e2e.rs` | Separate processes, including killing a worker and restarting the master |

## Known limitations

- Not validated on a wireless LAN.
- One partitionable job kind, submitted through environment variables when the
  origin starts. There is no interface for submitting other jobs.
- Each part runs on one CPU thread. The scheduler's estimates assume that a job
  benefits from all cores, so workers with different core counts are not compared
  accurately.
- If a planned worker is lost, its parts may go to a worker that the plan had left out,
  for example because of a slow link.
- The ONNX model was trained on synthetic data. Its estimates are used relative to
  the origin's timed sample, which can itself be off if the machine is busy.
- A worker's CPU reading is unreliable during the first second after its start.
  Jobs submitted that early may be split unevenly or over fewer workers.
- Real workers report assumed network values. Only the round trip of a small
  message is observed; bandwidth is not measured. Concurrent transfers sharing the
  wireless channel are not modelled.
- Results are verified by checksum and by recomputing three records. A worker that
  deliberately falsifies other records would not be noticed.
- A replaced attempt is not cancelled on its worker; it finishes and its result is
  discarded.
- A worker that merely loses its connection for a moment and registers again also
  loses its assignments.
- Jobs are held in memory: at most 32 unfinished ones, each with up to 64 MiB of
  input.
- Traffic is unencrypted and registration is unauthenticated, as in Phase 1.
