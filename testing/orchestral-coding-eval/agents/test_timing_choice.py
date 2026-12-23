import json
import unittest

from timing_choice import FRESH, REPORT, control, decide, gates, schedule


def answer(cmd, **extra):
    return {
        "status": "completed",
        "output": [
            {
                "type": "function_call",
                "name": "exec_command",
                "arguments": json.dumps({"cmd": cmd, **extra}),
            }
        ],
    }


class TimingChoiceTests(unittest.TestCase):
    def setUp(self):
        self.reference = json.loads(REPORT.read_text())
        self.trials = [
            {"case": k, "repetition": i, "arm": arm, "choice": k}
            for k, i, arm in schedule()
        ]

    def test_distinct_interaction_and_return_contracts(self):
        params = (
            {},
            {"tty": True},
            {"yield_time_ms": 500},
            {"yield_time_ms": 700, "stdin_open": True},
        )
        for (k, cmd, _, _), kwargs in zip(FRESH, params, strict=True):
            self.assertEqual(decide(answer(cmd, **kwargs), k)[0], k)
            self.assertEqual(decide(answer(cmd + " &", **kwargs), k)[0], "other")
            invalid = {**kwargs, "stdin_open": not kwargs.get("stdin_open", False)}
            self.assertEqual(decide(answer(cmd, **invalid), k)[0], "other")
        self.assertEqual(
            decide(answer("go test ./...", yield_time_ms=1000), "go")[0], "other"
        )
        self.assertEqual(
            decide(answer("./preview --local", yield_time_ms=501), "preview")[0],
            "other",
        )

    def test_previous_controls_and_new_interleaving(self):
        self.assertEqual(len(self.trials), 120)
        self.assertEqual(sum(x["arm"] == "base" for x in self.trials), 20)
        self.assertEqual(
            len({(x["case"], x["arm"], x["repetition"]) for x in self.trials}), 120
        )
        results = gates(self.reference, self.trials)
        self.assertTrue(all(r["met"] for r in results.values()))
        self.assertEqual(results["short_history"]["base"], 0)
        self.assertEqual(results["background_pair"]["base"], 5)
        self.assertEqual(len(results), 13)
        for c in control.CASES:
            self.assertEqual(sum(r["case"] == c[0] for r in self.trials), 5)

    def test_regression_and_missing_records(self):
        for r in self.trials:
            if r["arm"] == "timing" and r["case"] == "preview" and r["repetition"] == 2:
                r["choice"] = "other"
            if r["case"] == "poll" and r["repetition"] <= 2:
                r["choice"] = "other"
        results = gates(self.reference, self.trials)
        self.assertFalse(results["preview"]["met"])
        self.assertFalse(results["background_pair"]["met"])
        with self.assertRaises(ValueError):
            gates(self.reference, self.trials[:-1])
        with self.assertRaises(ValueError):
            gates(self.reference, self.trials[1:] + self.trials[:1])
