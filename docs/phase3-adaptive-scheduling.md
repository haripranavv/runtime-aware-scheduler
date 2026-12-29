# Phase 3 — Runtime-aware adaptive scheduling

Phases 1 and 2 schedule by the telemetry of the moment. Phase 3 also learns from
what then happens: how long work really took, how the network behaved, and which
worker is not keeping up. It applies to the controller's own tasks and to offloaded
jobs alike.

What did not change: the structure of the ONNX model, its 27 features and their order, the objectives
and their weights (0.8 time, 0.1 energy, 0.1 network), the
ownership of a job by its original worker, and the verification of every result.

The gRPC protocol gained one optional field, `TelemetrySnapshot.sample_age_ms`. Old and
new programs can still talk to each other, but a new master gives no work to workers
that do not send it. Update the agents together with the master.

## How it works

```text
 telemetry ──> model or heuristic ──> predicted estimates ──┐
                                                            v
 measured durations ──> feedback ───────────────> adjusted estimates ──> selection
 round trips, transfers ──> link monitor ───────────────^      ^             |
        ^                                          existing weights          v
        └──────────────────────── execution <─────────────────── dispatch, backup
```

The predictor always receives telemetry exactly as reported. Corrections are applied
to its output only, and both versions are recorded.

The policies are in `scheduler-core/src/adaptive.rs`, free of I/O and clocks. The
controller keeps their state in `controller/src/adaptive.rs`. That state is held in
memory and starts empty after a restart.

## Policies

### Telemetry freshness

No worker is ranked on telemetry that the master cannot show to be at most 5 s old at
that moment. No clocks are compared between machines.

- A worker samples every second and notes the time before it reads the first value. If
  CPU or memory cannot be read, there is no new sample. Nothing is made up instead: the
  previous sample stays and keeps aging.
- `GetTelemetry` returns `sample_age_ms`, the age by the worker's own monotonic clock. A
  worker without a sample younger than 5 s refuses to answer, and its heartbeats declare
  it unavailable. It keeps its lease and any work it has.
- The master asks when it decides, all workers at the same time. It counts the age back
  from when it *sent* the request, so the time in transit is included and a sample can
  only seem older than it is. It ignores answers that take more than 1 s, that state no
  age, or that contain invalid values.
- The master checks the age again immediately before each ranking, also when an
  offloaded part is reviewed or gets a backup. If the sample of a planned worker expires
  while alternatives are being asked, that worker is asked again.
- A task without any worker left waits. A part of a job goes to another worker or back
  to its origin. A worker takes part again once it has a new sample and has sent its next
  heartbeat.

What this does not cover:

- The age is checked when ranking starts. The work itself starts later.
- CPU utilization is an average since the previous reading, usually one second. The age
  says when it was read.
- The master has to trust the age a worker states.
- Whether a monotonic clock advances while a computer sleeps depends on the system.
- The legacy `ReportTelemetry` call, off by default, carries no age. Its values count as
  new when they arrive.

### Execution feedback

For each worker and kind of work, the master keeps a smoothed ratio of measured to
reference duration, on a logarithmic scale. Tasks are kept apart by task kind and by
whether the model or the heuristic made the prediction.

| Rule | Value |
|---|---|
| Weight of a new observation | 0.3 |
| Largest effect of one observation | as if it differed by a factor of 4 |
| Largest correction of an estimate | factor of 8 |
| Trust in `n` observations | `n / (n + 1)` |
| Loss of trust with age | linear, to zero after 300 s |
| Loss of trust with load | by the difference in CPU utilization since the observation |

- As trust fades, a worker that was slow once is tried again.
- A worker without feedback for tasks is assumed to err like the others. Otherwise a
  model that is wrong by the same factor for everyone would favour whichever worker
  has never been used.
- An attempt that is given up counts as having taken at least the time that had passed.
- Energy is corrected by the same factor as time, because it is estimated as time
  multiplied by an assumed power. It remains an **estimate**.

### Network conditions

Workers report assumed latency and bandwidth. The master takes the worse of the
reported and the observed value: half the smoothed round trip of telemetry requests,
and the throughput of subtask inputs of at least 256 KiB, less the round trip.
Observations expire after 30 s.

### Stable selection

The worker selected last for a kind of task is kept unless another is better by at
least 10 %, as a weighted relative improvement over all three objectives. Its
precedence ends after 30 s without use, when it fails, and when it becomes unavailable
or unsuitable.

Scores are not used for this comparison. They are normalized to the range of the
candidates, so between two workers even a tiny difference counts in full.

### Reviewing a planned placement

When a part is about to be sent to its planned worker, its duration is estimated again
from current conditions. The plan stands unless the part would take more than 1.5 times
as long as planned and at least 250 ms longer. In that case the part goes

1. to the best other worker with a free core, if that saves at least 20 %, or else
2. back to the original worker, if that would be done with it at least 20 % sooner
   (`no_longer_beneficial`), or else
3. to the planned worker after all.

A part is not moved again once it is running, so it cannot go back and forth.

### Stragglers

A running part is straggling once it has taken more than 1 s and more than twice the
expected time. The expected time is the estimate or, if longer, the time the part would
take at the pace of the finished parts of the same job. If everyone is slow, nobody is
straggling.

A straggler gets one backup on another worker that has a free core and is expected to
need less time than has already passed. If there is none, the search is repeated every
second. The first valid result wins, and the other is refused as `STALE`. If either
attempt fails, the other continues. Backups count towards `SUBTASK_MAX_ATTEMPTS`.

## Configuration

Environment variables of the controller:

| Variable | Default | Meaning |
|---|---|---|
| `SCHEDULER_PREDICTOR` | `heuristic` | `heuristic` or `onnx`. Anything else is reported and means `heuristic` |
| `SCHEDULER_MODEL_PATH` | `models/artifacts/scheduler_mlp.onnx` | Used only with `SCHEDULER_PREDICTOR=onnx` |
| `ADAPTIVE_SCHEDULING` | `true` | `false` decides as in Phase 2: no corrections, precedence, reviews or backups. The telemetry freshness rules always apply |
| `SWITCH_MIN_IMPROVEMENT` | `0.10` | Improvement needed to replace the worker selected last |
| `STRAGGLER_FACTOR` | `2.0` | Multiple of the expected duration after which a part is straggling |

### Predictor

The heuristic is the default. The ONNX model is trained on synthetic data computed from
nearly the same formulas, so it has shown no advantage that would carry over to real
hardware; see [the model documentation](../models/README.md#choice-of-predictor).

If the model is requested but missing, damaged or incompatible, the controller warns and
works with the heuristic. If a single prediction fails, the heuristic ranks all workers
of that decision. The log, the metrics and the database tell which one was used:

| Value | Meaning |
|---|---|
| `heuristic` | The heuristic, as configured |
| `onnx` | The model |
| `heuristic_fallback` | The heuristic in place of the model, with the reason `model_unavailable`, `inference_error` or `invalid_output` |

## Monitoring and persistence

Metrics start with `scheduler_controller_`:

| Metric | Meaning |
|---|---|
| `selections_total{reason}` | `best_score`, `kept_incumbent` or `switched` |
| `prediction_ratio{work,estimate}` | Reported divided by estimated duration, for `predicted` (tasks only) and `adjusted` estimates |
| `worker_effective_latency_ms`, `worker_effective_bandwidth_mbps` | Link values in use |
| `stragglers_total{worker_id}` | Stragglers found |
| `backups_total{result}` | `started`, `backup_won`, `original_won`, `survivor_continues`, `no_suitable_worker` |
| `placement_reviews_total{outcome}` | `kept`, `moved` or `returned` |

Migration `0002_adaptive_scheduling.sql` only adds nullable columns. `predicted_*`
still holds the output of the model or the heuristic. `adjusted_*` in
`worker_estimates` holds the corrected estimates, on which scores and ranks are based.
`selection_reason` in `scheduling_decisions` says why the worker was selected.
Migration `0003_prediction_source_heuristic.sql` allows `heuristic` as a prediction source.

| Value | Kind |
|---|---|
| Execution time in `execution_records` | Measured by the worker (simulated workers: waiting time) |
| `predicted_*`, `adjusted_*` | Estimates |
| Energy, everywhere | Estimate from assumed power, never measured |
| Round trip and throughput | Measured by the master |

## Evaluation

On one machine over loopback, in a debug build, with three scripted workers that wait
instead of computing. Durations are measured; the workload is simulated. One worker
stalls for 30 s in the second row. Three runs each:

| Job duration | Adaptation off | Adaptation on |
|---|---|---|
| All workers keep up | 790–799 ms | 793–800 ms |
| One worker stalls | 14.0–14.6 s | 2.4 s |

Without adaptation, the job waits for the deadline of the stalled part. This shows that
the mechanism works, not what it gains on real laptops.

```powershell
cargo test -p controller evaluate_straggler -- --ignored --nocapture
```

In a unit test with two equal workers whose estimates alternate by 5 %, selecting by
score alone changes the worker in 99 of 99 decisions, and the policy in none.

## Known limitations

- Not yet tried across separate machines or on a real wireless LAN.
- The thresholds above are reasoned defaults, not tuned by measurement.
- The protocol has no cancellation. A worker that was overtaken finishes its part and
  occupies a core until then.
- Reported durations are trusted. A worker that reports too short ones attracts more
  work, within the limit of the correction.
- Throughput includes the time the worker takes to receive and check the input, so it is
  on the low side.
- Memory bandwidth is an assumed 40 GB/s for every worker. Feedback corrects at most a
  factor of 8 for an individual worker relative to the others, which does not validate
  the predictions.

## Memory-bandwidth correction

Dividing bytes by `GB/s × 1e6` instead of `GB/s × 1e9` made memory-bound times, and the
energy derived from them, 1,000 times too high:

```text
bytes / (GB/s × 1e9 (B/s)/(GB/s)) = s        s × 1000 = ms
100e6 B / (40 GB/s × 0.8 × 1e9)   = 0.003125 s = 3.125 ms   (before: 3,125 ms)
```

The error was in the heuristic (`scheduler-core/src/scheduler.rs`), which also sets how
long simulated workers wait, and in `models/dataset/dataset_generation.py`. Both are
corrected, and the data, the model and its ONNX export were generated again. Network
bandwidth is in Mbit/s, for which `1e6` is right; it was not changed.

- The model now predicts times that include the queueing penalty the generator assumes:
  5 ms × queue length × (0.5 + utilization). The heuristic knows no such penalty. It
  used to vanish beside the inflated times and is now often as large as the transfer
  itself, so model and heuristic differ noticeably for memory-bound tasks on busy workers.
- Records in the database from before the correction keep the old values. The model hash
  stored with a decision tells the models apart.
