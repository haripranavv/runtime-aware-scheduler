#!/usr/bin/env python3
"""Summarize benchmark files written by the worker agent (BENCH_OUTPUT).

    python benchmarks/analyze.py results.jsonl [more.jsonl ...] [-o report.md]

Uses only the standard library. Reports the median, the quartiles and the range
of all measured runs, and lists every run that failed. Nothing is left out as an
outlier. Results from different environments or scenarios are never combined.
"""

import argparse
import json
import random
import statistics
import sys
from collections import Counter, defaultdict

ORDER = ["local_only", "round_robin", "least_loaded", "static", "adaptive_cold", "adaptive"]
NAMES = {
    "local_only": "Local-only",
    "round_robin": "Round Robin",
    "least_loaded": "Least Loaded",
    "static": "Cost-based, no adaptation",
    "adaptive_cold": "Adaptive, cold",
    "adaptive": "Adaptive, warmed up",
}
# Only these estimate how long a job will take.
PREDICTING = {"static", "adaptive_cold", "adaptive"}


def load(paths):
    headers, jobs = [], []
    for path in paths:
        with open(path, encoding="utf-8-sig") as file:
            header = None
            for number, line in enumerate(file, 1):
                if not line.strip():
                    continue
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError as error:
                    sys.exit(f"{path}:{number}: not valid JSON ({error})")
                entry["file"] = str(path)
                if entry["type"] == "benchmark":
                    header = entry
                    headers.append(entry)
                elif header is None:
                    sys.exit(f"{path}:{number}: a job without a header")
                else:
                    jobs.append(entry)
    return headers, jobs


def mark_wrong_results(jobs):
    """Every policy must produce the same result for the same job."""
    checksums = defaultdict(Counter)
    for job in jobs:
        if job.get("result_sha256"):
            checksums[job["records"], job["rounds"]][job["result_sha256"]] += 1
    for job in jobs:
        seen = checksums[job["records"], job["rounds"]]
        if not job.get("failure") and job["result_sha256"] != seen.most_common(1)[0][0]:
            job["failure"] = "the result differs from that of the other runs"


def quartiles(values):
    if len(values) < 2:
        return values[0], values[0]
    first, _, third = statistics.quantiles(values, n=4, method="inclusive")
    return first, third


def spread(values, digits=0):
    """Median [first quartile, third quartile]."""
    if not values:
        return "–"
    first, third = quartiles(values)
    return f"{statistics.median(values):.{digits}f} [{first:.{digits}f}, {third:.{digits}f}]"


def paired_ratio(jobs, baseline, policy):
    """Median of baseline time over policy time in the same block of runs, with a
    95 % bootstrap interval. Above 1, the policy was faster."""
    times = defaultdict(dict)
    for job in jobs:
        times[job["file"], job["run"]][job["policy"]] = job["total_ms"]
    ratios = [t[baseline] / t[policy] for t in times.values() if baseline in t and policy in t]
    if len(ratios) < 5:
        return None
    rng = random.Random(1)
    medians = sorted(
        statistics.median(rng.choices(ratios, k=len(ratios))) for _ in range(2000)
    )
    return statistics.median(ratios), medians[49], medians[1949], len(ratios)


def utilization(job, worker, origin):
    busy = job["origin_busy_ms"] if worker == origin else job["remote_busy_ms"].get(worker, 0.0)
    return 100.0 * busy / job["total_ms"]


def table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    return lines + ["| " + " | ".join(map(str, row)) + " |" for row in rows] + [""]


def report_case(jobs, origin):
    out = []
    by_policy = defaultdict(list)
    for job in jobs:
        by_policy[job["policy"]].append(job)
    policies = [p for p in ORDER if p in by_policy]

    rows = []
    for policy in policies:
        runs = by_policy[policy]
        totals = [j["total_ms"] for j in runs]
        rows.append([
            NAMES[policy], len(runs), spread(totals), f"{min(totals):.0f}–{max(totals):.0f}",
            f"{sum(j['local_records'] < j['records'] for j in runs)}/{len(runs)}",
        ])
    out += ["**Job completion time** (ms, measured)", ""]
    out += table(["Policy", "Runs", "Median [quartiles]", "Range", "Offloaded"], rows)

    if "adaptive" in by_policy and len(policies) > 1:
        rows = []
        for policy in policies:
            if policy == "adaptive":
                continue
            result = paired_ratio(jobs, policy, "adaptive")
            if result is None:
                rows.append([NAMES[policy], "too few pairs", "", ""])
                continue
            ratio, low, high, pairs = result
            verdict = "adaptive faster" if low > 1 else "adaptive slower" if high < 1 else "no clear difference"
            rows.append([NAMES[policy], f"{ratio:.3f} ({low:.3f}–{high:.3f})", pairs, verdict])
        out += ["**Time of the other policy divided by that of warmed-up adaptive**, paired within each block of runs", ""]
        out += table(["Compared with", "Median ratio (95 % bootstrap interval)", "Pairs", "Reading"], rows)

    rows = []
    for policy in policies:
        runs = by_policy[policy]
        offloaded = [j for j in runs if j["parts"]]
        rows.append([
            NAMES[policy],
            spread([j["planning_ms"] for j in runs], 2),
            spread([j["decision_ms"] for j in runs], 3),
            spread([j["payload_bytes"] / 1024 for j in runs]),
            spread([j["remote_overhead_ms"] / len(j["parts"]) for j in offloaded], 1),
            spread([j["energy_joules_estimated"] for j in runs]),
        ])
    out += ["**Overheads** (median [quartiles])", ""]
    out += table(["Policy", "Decision with telemetry (ms)", "Decision alone (ms)",
                  "Payload moved (KiB)", "Overhead per remote part (ms)",
                  "Energy (J, **estimated**)"], rows)

    workers = sorted({w for j in jobs for w in j["remote_busy_ms"]} - {origin})
    rows = [[NAMES[p]] + [spread([utilization(j, w, origin) for j in by_policy[p]])
                          for w in [origin] + workers] for p in policies]
    out += ["**Worker utilization** (computing time in % of the job's duration; one thread is 100 %)", ""]
    out += table(["Policy"] + [f"{w}{' (origin)' if w == origin else ''}" for w in [origin] + workers], rows)

    rows = []
    for policy in policies:
        if policy not in PREDICTING:
            continue
        runs = [j for j in by_policy[policy] if j["parts"]]
        job_errors = [100 * (j["total_ms"] - j["estimated_total_ms"]) / j["estimated_total_ms"]
                      for j in runs if j["estimated_total_ms"]]
        part_errors = [100 * (a["execution_ms"] - a["expected_ms"]) / a["expected_ms"]
                       for j in runs for a in j["attempts"]
                       if a["execution_ms"] is not None and a["expected_ms"] > 0]
        rows.append([NAMES[policy], spread(job_errors, 1), spread([abs(e) for e in job_errors], 1),
                     spread(part_errors, 1), spread([abs(e) for e in part_errors], 1)])
    if rows:
        out += ["**Prediction error** (%; positive: it took longer than predicted; offloaded jobs only)", ""]
        out += table(["Policy", "Job", "Job, absolute", "Remote part", "Remote part, absolute"], rows)

    rows = []
    for policy in policies:
        runs = by_policy[policy]
        attempts = [a for j in runs for a in j["attempts"]]
        ended = Counter(a["outcome"] for a in attempts if a["outcome"] != "completed")
        rows.append([
            NAMES[policy], len(attempts), sum(a["backup"] for a in attempts),
            sum(a["backup"] and a["outcome"] == "completed" for a in attempts),
            ", ".join(f"{k}: {v}" for k, v in sorted(ended.items())) or "none",
            sum(j["recovered_parts"] for j in runs),
        ])
    out += ["**Stragglers and recovery** (totals over all runs)", ""]
    out += table(["Policy", "Attempts", "Backups", "Backups that won", "Attempts without a result",
                  "Parts computed by the origin instead"], rows)
    return out


def report(headers, jobs):
    mark_wrong_results(jobs)
    out = ["# Benchmark results", "",
           "Generated by `benchmarks/analyze.py`. Times are measured. "
           "**Energy is estimated from assumed power, not measured.**", ""]
    environments = {h["environment"] for h in headers}
    if any(e != "wlan" for e in environments):
        out += ["> Results marked `loopback` come from processes on one computer, without a real "
                "network. They say nothing about performance on a wireless LAN.", ""]
    if any(h.get("debug_build") for h in headers):
        out += ["> **Contains results of a debug build. Do not use them as performance figures.**", ""]
    out += ["## Runs", ""]
    out += table(["File", "Environment", "Scenario", "Started", "Origin", "Runs", "Seed"],
                 [[h["file"].replace("\\", "/").rsplit("/", 1)[-1], h["environment"], h["scenario"],
                   h["started_at"][:16], h["origin"], h["runs"], h["seed"]] for h in headers])

    expected = 0
    for header in headers:
        adaptive = "adaptive" in header["policies"]
        expected += header["runs"] * len(header["policies"]) * len(header["cases"])
        expected += header["warmup"] if adaptive else 0
    if len(jobs) != expected:
        out += [f"> **Incomplete: {len(jobs)} of {expected} planned jobs were recorded.**", ""]

    battery = sum(True in j.get("on_battery", []) for j in jobs)
    unknown = sum(None in j.get("on_battery", [None]) for j in jobs)
    if battery:
        out += [f"> **The origin ran on battery during {battery} of {len(jobs)} jobs.** Windows then "
                "slows the CPU down. Repeat the benchmark with all laptops plugged in.", ""]
    if unknown:
        out += [f"> The power source of the origin was not recorded for {unknown} jobs.", ""]

    failed = [j for j in jobs if j.get("failure")]
    out += [f"## Failed runs: {len(failed)} of {len(jobs)}", ""]
    if failed:
        out += table(["Environment", "Scenario", "Policy", "Job", "Run", "Reason"],
                     [[j["environment"], j["scenario"], NAMES.get(j["policy"], j["policy"]),
                       f"{j['records']}x{j['rounds']}", j["run"], j["failure"]] for j in failed])

    origins = {h["file"]: h["origin"] for h in headers}
    groups = defaultdict(list)
    for job in jobs:
        if not job["warmup"] and not job.get("failure"):
            key = job["environment"], job["scenario"], origins[job["file"]], job["records"], job["rounds"]
            groups[key].append(job)
    for (environment, scenario, origin, records, rounds), group in sorted(groups.items()):
        out += [f"## {environment}, {scenario}: {records} records x {rounds} rounds", ""]
        out += report_case(group, origin)
    return "\n".join(out).rstrip() + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("files", nargs="+")
    parser.add_argument("-o", "--output", help="write the report here instead of printing it")
    args = parser.parse_args()
    text = report(*load(args.files))
    if args.output:
        with open(args.output, "w", encoding="utf-8", newline="\n") as file:
            file.write(text)
    else:
        sys.stdout.reconfigure(encoding="utf-8")
        print(text)


if __name__ == "__main__":
    main()
