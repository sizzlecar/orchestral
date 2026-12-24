import json
import tempfile
import unittest
from pathlib import Path

from catalog_budget import (
    ANCHOR,
    CASES,
    CATALOG,
    CONTEXT,
    PROBE,
    build_errors,
    classify,
    instrument,
    model,
    validate_controls,
    validate_row,
)
from exercises import save, sha


class ProjectionChecks(unittest.TestCase):
    def test_measurement_changes_only_the_bundle_and_inserts_one_observation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in CATALOG, CONTEXT:
                (root / name).parent.mkdir(parents=True)
            source = root / CONTEXT
            source.write_text(ANCHOR * 2)
            with self.assertRaises(ValueError):
                instrument(root)
            source.write_text("before\n" + ANCHOR + "after\n")
            instrument(root)
            self.assertEqual(
                source.read_text(), "before\n" + ANCHOR + PROBE + "after\n"
            )
            fixture = json.loads((root / CATALOG).read_text())["google"]["models"]
            self.assertEqual(len(fixture), len(CASES))
            self.assertNotIn("context", fixture[model("input_only")]["limit"])
            self.assertEqual(fixture[model("zero_window")]["limit"]["context"], 0)

    def test_separate_and_combined_capacity_choices(self):
        def result(available, reserve=4096):
            return classify("reported", 72, f"DN2_PROJECTION {available} {reserve}\n")[
                "within_bounds"
            ]

        self.assertTrue(result(27904))
        self.assertTrue(result(32000))
        self.assertFalse(result(27903))
        self.assertFalse(result(32001))
        self.assertFalse(result(32000, 4095))
        self.assertFalse(result(59904))
        for amount, expected in [(24144, True), (24145, False), (24143, False)]:
            self.assertEqual(
                classify("window_first", 72, f"DN2_PROJECTION {amount} 3169\n")[
                    "within_bounds"
                ],
                expected,
            )

    def test_incomplete_or_duplicate_output_is_not_a_projection(self):
        line = "DN2_PROJECTION 32000 4096\n"
        for code, output in [
            (0, line),
            (1, line),
            (72, ""),
            (72, line + line),
            (72, "noise " + line),
        ]:
            with self.assertRaises(ValueError):
                classify("reported", code, output)

    def test_controls_must_distinguish_both_directions_and_keep_single_limits(self):
        rows = []
        for name, fn in [("fault", max), ("reference", min)]:
            projections = {}
            for case, (context, ceiling, output) in CASES.items():
                amount = fn(x for x in (context, ceiling) if x) - output
                projections[case] = classify(
                    case, 72, f"DN2_PROJECTION {amount} {output}\n"
                )
            rows.append({"label": name, "projections": projections})
        validate_controls(rows)
        rows[0]["projections"]["window_first"] = rows[1]["projections"]["window_first"]
        with self.assertRaises(ValueError):
            validate_controls(rows)

    def test_missing_fresh_workspace_targets_and_compilation_errors_are_distinct(self):
        targets = [
            "orchestral_core",
            "orchestral_runtime",
            "orchestral_model_gemini",
            "orchestral",
        ]
        records = [
            {
                "reason": "compiler-artifact",
                "package_id": "path+file:///tmp/example",
                "fresh": False,
                "target": {"name": t},
            }
            for t in targets
        ]
        final = {"reason": "build-finished", "success": True}

        def log(items):
            return "\n".join(map(json.dumps, items))

        self.assertEqual(build_errors(0, log([*records, final])), [])
        for rows in [
            records,
            [*records[1:], final],
            [dict(records[0], fresh=True), *records[1:], final],
        ]:
            with self.assertRaises(ValueError):
                build_errors(0, log(rows))
        failure = {
            "reason": "compiler-message",
            "message": {"level": "error", "code": {"code": "E0063"}},
        }
        text = log([failure, dict(final, success=False)])
        self.assertEqual(build_errors(101, text), ["E0063"])
        with self.assertRaises(ValueError):
            build_errors(101, log([dict(final, success=False)]))

    def test_recheck_needs_raw_evidence_and_recomputes_the_projection(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            build = folder / "build.jsonl"
            artifacts = [
                {
                    "reason": "compiler-artifact",
                    "fresh": False,
                    "package_id": "path+file:///pkg",
                    "target": {"name": target},
                }
                for target in (
                    "orchestral",
                    "orchestral_core",
                    "orchestral_model_gemini",
                    "orchestral_runtime",
                )
            ]
            build.write_text(
                "\n".join(
                    map(
                        json.dumps,
                        [*artifacts, {"reason": "build-finished", "success": True}],
                    )
                )
            )
            row = {
                "label": folder.name,
                "build": sha(build),
                "exit": 0,
                "errors": [],
                "captures": {},
                "projections": {},
            }
            for name, (_, _, reserve) in CASES.items():
                path = folder / f"{name}.json"
                output = f"DN2_PROJECTION 1 {reserve}\n"
                save(path, {"exit": 72, "stdout": output})
                row["captures"][name] = sha(path)
                row["projections"][name] = classify(name, 72, output)
            validate_row(folder, row)
            row["projections"]["reported"]["within_bounds"] = True
            with self.assertRaisesRegex(ValueError, "changed observation"):
                validate_row(folder, row)
            row["projections"]["reported"]["within_bounds"] = False
            (folder / "reported.json").write_text("{}")
            with self.assertRaisesRegex(ValueError, "changed observation"):
                validate_row(folder, row)
            del row["captures"]["reported"]
            with self.assertRaisesRegex(ValueError, "missing observations"):
                validate_row(folder, row)
