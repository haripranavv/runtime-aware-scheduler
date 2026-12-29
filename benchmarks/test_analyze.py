"""python -m unittest discover benchmarks"""

import copy
import unittest

import analyze

HEADER = {"type": "benchmark", "file": "a.jsonl", "environment": "loopback", "scenario": "normal",
          "started_at": "2026-01-01T00:00:00Z", "origin": "o", "runs": 5, "warmup": 0, "seed": 1,
          "policies": ["local_only", "adaptive"], "cases": [{"records": 10, "rounds": 2}]}


def job(policy, run, total, **changes):
    offloaded = policy != "local_only"
    attempt = {"worker": "w", "outcome": "completed", "backup": False,
               "expected_ms": 40.0, "execution_ms": 50.0}
    return {"type": "job", "file": "a.jsonl", "environment": "loopback", "scenario": "normal",
            "policy": policy, "run": run, "warmup": False, "records": 10, "rounds": 2,
            "failure": None, "on_battery": [False, False], "result_sha256": "x", "total_ms": total, "local_records": 5 if offloaded else 10,
            "planning_ms": 1.0, "decision_ms": 0.1, "payload_bytes": 1024, "remote_overhead_ms": 3.0,
            "energy_joules_estimated": 1.0, "origin_busy_ms": total / 2, "estimated_total_ms": 80.0,
            "remote_busy_ms": {"w": 50.0} if offloaded else {}, "recovered_parts": 0,
            "parts": [{}] if offloaded else [], "attempts": [attempt] if offloaded else [], **changes}


def jobs():
    return [job(p, r, t + r) for r in range(5) for p, t in (("local_only", 200.0), ("adaptive", 100.0))]


class Analysis(unittest.TestCase):
    def test_median_spread_and_paired_comparison(self):
        self.assertEqual(analyze.spread([1, 2, 3, 4, 100]), "3 [2, 4]")
        ratio, low, high, pairs = analyze.paired_ratio(jobs(), "local_only", "adaptive")
        self.assertAlmostEqual(ratio, 202 / 102)
        self.assertTrue(1.9 < low <= ratio <= high <= 2.0)
        self.assertEqual(pairs, 5)
        text = analyze.report([HEADER], jobs())
        self.assertIn("| Local-only | 5 | 202 [201, 203] | 200–204 | 0/5 |", text)
        self.assertIn("adaptive faster", text)
        self.assertIn("**estimated**", text)
        self.assertIn("without a real", text)
        self.assertNotIn("Incomplete", text)

    def test_failed_and_missing_runs_are_reported_and_not_counted(self):
        data = jobs()
        data[1]["failure"] = "lost"
        data[3]["result_sha256"] = "y"
        del data[-1]
        text = analyze.report([HEADER], data)
        self.assertIn("## Failed runs: 2 of 9", text)
        self.assertIn("| lost |", text)
        self.assertIn("the result differs", text)
        self.assertIn("Incomplete: 9 of 10", text)
        self.assertIn("| Adaptive, warmed up | 2 |", text)

    def test_environments_and_scenarios_are_kept_apart(self):
        other = copy.deepcopy(jobs())
        for entry in other:
            entry.update(environment="wlan", file="b.jsonl")
        header = dict(HEADER, file="b.jsonl", environment="wlan")
        text = analyze.report([HEADER, header], jobs() + other)
        self.assertIn("## loopback, normal:", text)
        self.assertIn("## wlan, normal:", text)

    def test_runs_on_battery_are_pointed_out(self):
        data = jobs()
        self.assertNotIn("battery", analyze.report([HEADER], data))
        data[0]["on_battery"] = [False, True]
        del data[1]["on_battery"]
        text = analyze.report([HEADER], data)
        self.assertIn("on battery during 1 of 10 jobs", text)
        self.assertIn("not recorded for 1 jobs", text)

    def test_warmup_is_left_out(self):
        data = jobs() + [job("adaptive", 0, 9999.0, warmup=True)]
        self.assertNotIn("9999", analyze.report([dict(HEADER, warmup=1)], data))


if __name__ == "__main__":
    unittest.main()
