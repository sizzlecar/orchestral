import unittest
from collections import Counter
from pathlib import Path

import verification_paths as paths
from action_trace import Action
from exercise_receipts import read
from exercises import HERE, sha


class PathsTest(unittest.TestCase):
    def test_simultaneous_output_cannot_explain_a_choice(self):
        found = Action(
            "text_search", {}, 1, result={"nearby_test": {"name": paths.NAME}}
        )
        run = Action(
            "exec_command",
            {"cmd": "cargo test -p library && cargo test -p orchestral-cli"},
            1,
        )
        result = paths.decisions([[("", {}, [found, run])]], "orch")
        self.assertEqual(result["first"], result["cli"])
        self.assertEqual(result["cli"]["prior"], [])
        later = paths.decisions([[("", {}, [found])], [("", {}, [run])]], "orch")
        self.assertEqual(later["cli"]["prior"], ["name", "nearby"])
        found.result["kind"] = "artifact"
        self.assertFalse(paths.observations(found, "orch"))

    def test_retained_histories(self):
        report = read(HERE.parent / "reports/2026-12-26-verification-paths.json")
        self.assertEqual(report["driver"], sha(Path(paths.__file__)))
        rows = report["rows"]
        self.assertEqual(len({r["manifest"] for r in rows}), len(rows))
        self.assertEqual(Counter(r["status"] for r in rows), report["statuses"])
        self.assertEqual(
            Counter(r.get("gap") for r in rows),
            {None: 81, "unresolved request": 2, "unmatched calls": 2},
        )
        targets = [r for r in rows if r.get("cli")]
        self.assertEqual(
            Counter(r["arm"] for r in targets), {"orch": 10, "pi": 4, "opencode": 9}
        )
        self.assertEqual(sum("body" in r["cli"]["prior"] for r in targets), 20)
        self.assertEqual(sum(r["cli"]["at"] == r["first"]["at"] for r in targets), 1)
        contexts = [r["before_cli_or_end"] for r in rows if "gap" not in r]
        self.assertEqual(len(contexts), 81)
        self.assertEqual(sum("example" in x for x in contexts), 3)
        self.assertEqual(sum("other_example" in x for x in contexts), 3)
        self.assertEqual(sum("example" in r["cli"]["prior"] for r in targets), 3)

    def test_unselected_attempt_includes_search_output_without_opening_artifacts(self):
        cmd = "cargo test -p orchestral-cli --test agent_live_e2e"
        search = Action("text_search", {}, 1, result={"matches": [{"preview": cmd}]})
        result = paths.decisions([[("", {}, [search])]], "orch")
        self.assertIsNone(result["cli"])
        self.assertEqual(result["before_cli_or_end"], ["other_example"])
        search.result["kind"] = "artifact"
        self.assertEqual(
            paths.decisions([[("", {}, [search])]], "orch")["before_cli_or_end"], []
        )
