"""Check aggregate terminal buckets independently of private logs."""

import unittest
from pathlib import Path

import b_terminal_diagnosis as b


class TerminalBuckets(unittest.TestCase):
    def test_one_request_can_propose_many_tools(self):
        def row(*calls):
            return {
                "calls": calls,
                "usage": {
                    "output_tokens": 10,
                    "output_tokens_details": {"reasoning_tokens": 4},
                },
                "ms": 3,
            }

        d = b.measure(
            [
                (
                    (True, 100),
                    [
                        row("bash", "bash"),
                        row("write_stdin"),
                        row("exec_command", "write_stdin"),
                        row(),
                    ],
                )
            ]
        )
        self.assertEqual(d["all"]["requests"], 4)
        self.assertEqual(d["all"]["proposals"], 5)
        self.assertEqual(d["all"]["output"], 40)
        self.assertEqual(d["all"]["reasoning"], 16)
        self.assertEqual(d["command_only"]["proposals"], 2)
        self.assertEqual(d["stdin_only"]["requests"], 1)
        self.assertEqual(d["other_or_mixed"]["requests"], 1)
        self.assertEqual(d["no_tool"]["proposals"], 0)

    def test_aggregate_totals_against_independent_receipts(self):
        data = b.read(b.REPORTS / "2026-12-26-b-terminal-diagnosis.json")
        paired = b.REPORTS / "2026-12-26-b-paired.json"
        self.assertEqual(data["driver"], b.sha(Path(b.__file__)))
        self.assertEqual(data["paired"], b.sha(paired))
        outcomes = b.read(paired)["comparisons"]
        meter = b.read(b.REPORTS / "2026-12-23-terminal-combined.json")["metrics"][
            "summary"
        ]
        for peer, groups in data["comparisons"].items():
            self.assertEqual(
                groups["both"]["orch"]["all"]["attempts"],
                outcomes[peer]["terminal"]["common"],
            )
            for name in ("orch", peer):
                for h in groups.values():
                    rows = h[name]
                    for k in (
                        "requests",
                        "proposals",
                        "relay_ms",
                        "output",
                        "reasoning",
                    ):
                        self.assertEqual(
                            sum(v[k] for key, v in rows.items() if key != "all"),
                            rows["all"][k],
                        )
                for k in ("requests", "output", "reasoning"):
                    self.assertEqual(
                        sum(r[name]["all"][k] for r in groups.values()),
                        meter[name]["meter"][k],
                    )
