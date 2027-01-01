# Phase 4 — Benchmarks

Compares the runtime-aware adaptive scheduler with simpler policies on the same jobs.

## Policies

| `BENCH_POLICIES` | Split of the job |
|---|---|
| `local_only` | None. The origin runs everything |
| `round_robin` | 64 equal chunks, dealt in turn to the origin and all remote workers. Another participant begins each time |
| `least_loaded` | 64 equal chunks, each to the participant with the lowest load: its current CPU utilization plus the share of the job it already has |
| `static` | The cost-based split of Phase 2, from telemetry and estimates. No adaptation |
| `adaptive_cold` | The proposed scheduler, having learned nothing before this job |
| `adaptive` | The proposed scheduler, with what it learned from earlier `adaptive` jobs |

What is the same for all of them: the job and its input, transfer, verification and
aggregation, one thread per worker (a share is sent as one part, divided only above 2 MiB),
a free core and fresh telemetry as conditions for a placement, and the replacement of failed
or timed-out parts.

What differs besides the split: only `adaptive` and `adaptive_cold` review placements and
start backups for stragglers. Round Robin and Least Loaded always offload, even if it does
not pay off; that is part of what is being compared. Jobs of the other policies teach the
adaptive scheduler nothing.

A job can choose its policy only if the master runs with `ALLOW_BENCHMARK_POLICIES=true`.
Otherwise the request is refused, never silently ignored. Normal jobs are not affected.

### Why HEFT is not included

HEFT (Heterogeneous Earliest Finish Time) schedules a directed acyclic graph of tasks with
given sizes: it ranks them by the length of the path that depends on them, and places each
where it finishes first. Our job is one divisible load whose parts depend on nothing. The
graph would be a set of equal tasks between a start and an end, in which every task has the
same rank. HEFT's ranking, the part that distinguishes it, would then do nothing, and what
remains is a greedy choice of the earliest finish time. It also takes the size of the tasks
as given, while finding the sizes is what our scheduler does.

A result labelled HEFT would therefore say nothing about HEFT. A fair comparison needs an
application with real dependencies between its tasks, which this system does not execute.

## Measurements

| Quantity | How obtained |
|---|---|
| Job completion time | Measured by the origin, from the timing sample until the result is complete |
| Decision with telemetry, and alone | Measured by the master, with and without waiting for telemetry |
| Payload moved | Counted: inputs and results on each link, including repeated attempts. Without protocol overhead and without late results that were discarded |
| Overhead per remote part | Measured: time from handing over the part until its result arrived, minus the computing time reported by the worker. Contains transfer, placement, waiting and the time until the origin collects the result |
| Worker utilization | Measured computing time over the job's duration. 100 % is one thread, not the whole processor |
| Prediction error | Actual against predicted duration, for policies that predict |
| Stragglers and recovery | Counted: attempts, backups, failures, parts computed by the origin |
| **Energy** | **Estimated** from an assumed 35–120 W and the CPU utilization, the same assumption for every laptop. Not a measurement. Work of overtaken attempts is not included |

## Procedure

- Policies and jobs are shuffled within each block of runs, by a seed that is recorded.
  Drifting conditions affect all of them alike.
- Three warm-up jobs precede the runs. They are recorded and marked, but not counted.
- Between jobs there is a pause of 2 s, so that CPU readings settle.
- Every run is written to a JSON Lines file at once. Failed runs are kept and listed. An
  existing file is never overwritten.
- The power source of the origin is recorded with every job. The report warns about jobs on
  battery; do not use such results.
- `benchmarks/analyze.py` needs only Python. It reports medians, quartiles and ranges, and
  leaves out no outliers. Policies are compared within blocks, with a 95 % bootstrap interval;
  if that contains 1, the report says "no clear difference".
- Different environments and scenarios are never combined.

| Default job | Input | Purpose |
|---|---|---|
| `20000x300000` | 156 KiB | Much computing, little data |
| `1000000x3000` | 7.6 MiB | Half the computing, 50 times the data |
| `20000x2000` | 156 KiB | Too short to be worth offloading |

To run it on laptops, see [the WLAN procedure](phase4-wlan-validation.md#3-benchmark). On one
computer, use the same scripts: `Start-Master.ps1 -Loopback -Benchmark`, and workers with
`-MasterIp 127.0.0.1 -Environment loopback`.

| Variable (origin) | Default | Purpose |
|---|---|---|
| `BENCH_OUTPUT` | unset | Results file; setting it starts the benchmark |
| `BENCH_ENVIRONMENT` | required | `loopback` or `wlan` |
| `BENCH_SCENARIO` | `normal` | Label, such as `straggler` |
| `BENCH_POLICIES` | all six | Comma-separated |
| `BENCH_CASES` | `20000x300000` | Comma-separated `<records>x<rounds>` |
| `BENCH_RUNS`, `BENCH_WARMUP`, `BENCH_SEED` | `10`, `3`, `1` | |
| `BENCH_PAUSE_MS` | `2000` | Pause before each job |

## Results

### On one computer (loopback), normal conditions

Measured on 29 December 2026 with release builds: a master, the origin and two helpers as
processes on one laptop with 16 CPU threads. No network was involved, so **these are not WLAN
results.** Ten blocks, 183 jobs including 3 warm-up jobs, none failed. Median completion time:

| Policy | 20,000 records x 2,000 rounds | 20,000 x 100,000 | 1,000,000 x 1,000 |
|---|---|---|---|
| Local-only | 329 ms | 8646 ms | 4379 ms |
| Round Robin | 216 ms | 3000 ms | 1540 ms |
| Least Loaded | 216 ms | 2998 ms | 1521 ms |
| Cost-based, no adaptation | 234 ms | 2980 ms | 1641 ms |
| Adaptive, cold | 238 ms | 2975 ms | 1632 ms |
| Adaptive, warmed up | 234 ms | 2965 ms | 1638 ms |

- Offloading to two helpers was 1.4 to 2.9 times as fast as computing locally.
- **Adaptive was not faster than the simple baselines.** For the long job there is no clear
  difference; for the other two, Round Robin and Least Loaded took about 7 to 8 % less time.
  Equal helpers without disturbances suit an equal split. The cost-based split sends less
  away, as the payload shows, and so leaves the origin with more work.
- Adaptation made no clear difference to the cost-based split. Nothing here called for it.
- A decision took about 0.05 ms, or 1 ms with the collection of telemetry.
- The estimate for the whole job was 7 to 13 % too low for the two longer jobs, and far too
  low for the short one, which took about three times as long as predicted.

**Disturbance.** All jobs of the last block were slow, starting about a minute before Windows
logged a change of the power source at 14:49:23; the laptop was on battery afterwards. The
cause of the earlier slowness is not known. The block contains both extreme values, 14.8 s
(adaptive, cold) and 9.1 s (adaptive, warmed up). It is included above. Without it, the
medians change by less than 2 % and one reading changes: for 1,000,000 records, the cold
adaptive scheduler is no longer distinguishable from the warmed-up one. This version of the
runner did not yet record the power source; it now does.

[Full report](../benchmarks/results/loopback-normal-20261229-143643.md),
[raw data](../benchmarks/results/loopback-normal-20261229-143643.jsonl).

### On one computer (loopback), with a straggler

Measured on 1 January 2027 on mains power, with the same layout and release builds. **Not a
WLAN result.** `helper-a` was paused for 40 s at a time by `Invoke-Fault.ps1 -EveryPart`, with a
lease of 60 s. Ten blocks of 20,000 records x 300,000 rounds, 63 jobs including 3 warm-up jobs,
none failed.

The pauses did not hit all policies equally often. A job counts as disturbed if `helper-a` had
a part of it and was paused during the job for more than 1 s:

| Policy | Median, all 10 runs | Disturbed runs | Median, disturbed runs | Backups (won) |
|---|---|---|---|---|
| Local-only | 39.0 s | – | – | – |
| Round Robin | 52.7 s | 8 | 54.6 s | – |
| Least Loaded | 36.6 s | 5 | 56.2 s | – |
| Cost-based, no adaptation | 58.9 s | 9 | 61.2 s | – |
| Adaptive, cold | 37.9 s | 9 | 38.0 s | 9 (8) |
| Adaptive, warmed up | 23.0 s | 5 | 37.0 s | 5 (5) |

- **When disturbed, adaptation helped.** The cost-based split without adaptation took 1.63 times
  as long as with it (95 % bootstrap interval 1.46 to 1.92; both adaptive policies together,
  unpaired).
- **The medians over all runs exaggerate this for warmed-up adaptive.** The report's paired ratio
  of 2.39 to the cost-based split compares 5 disturbed runs with 9.
- **Disturbed adaptive jobs were about as slow as local-only.** A backup starts only after twice
  the expected time. Adaptation limited the damage; it did not keep the gain of offloading.
- Without adaptation, 13 parts reached their deadline and were sent again.

Why the exposure differs: a pause can outlast its job. The next job then finds `helper-a` without
fresh telemetry and avoids it, under every policy that offloads. The script also recognizes a new
part only after the worker was idle, and misses some. Local-only jobs, which use no helper, took
25 to 50 s, so the speed of the laptop itself also varied considerably.

[Full report](../benchmarks/results/loopback-straggler-20270101-175608.md),
[raw data](../benchmarks/results/loopback-straggler-20270101-175608.jsonl),
[times of the pauses](../benchmarks/results/loopback-straggler-20270101-175608-faults.txt).

### Still to be measured

| Benchmark | State |
|---|---|
| Normal conditions and stragglers over a WLAN | Needs separate laptops |

## Threats to validity

- **One workload.** It computes hashes, needs almost no memory, and can be divided freely.
  Results do not carry over to other applications.
- **One thread per worker.** The figures show scaling across computers, not the use of whole
  processors. A laptop with more cores has no advantage; one with a faster core has.
- **With one remote worker, Round Robin and Least Loaded nearly coincide**, and a straggler has
  nobody to be replaced by. Conclusions about them need at least two remote workers.
- **Learning fades.** What the scheduler learned loses its weight over 5 minutes. With six
  policies taking turns, `adaptive` is less warmed up than with adaptive jobs only.
- **Reused estimates.** The origin's timing sample of 0.15 s is part of every policy's
  completion time, also of those that do not need it.
- **Clock speeds** change with temperature and power. Shuffling spreads this over the policies
  but does not remove it.
- **Small samples.** Ten runs show large differences reliably, small ones not.
- **Energy** follows from assumed power. It cannot show that a policy saves energy.
