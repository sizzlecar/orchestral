import importlib.util
import tempfile
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires the evaluation virtualenv")

import nested_cases
import reproduction_cases
from action_trace import Action
from diagnosis_cases import cases, contract
from diagnosis_checks import CHECKS, verify
from diagnosis_original import observe
from diagnosis_review import check_extra_paths
from diagnosis_sensitivity import clean_root, isolate, outcomes
from diagnosis_transfer import detection
from exercises import practice, save, sha
from patch_retained import verdict
from redraft_study import PANELS, ROSTER, schedule


class DiagnosisTests(unittest.TestCase):
    def test_regression_replay_isolates_new_checks_without_importing_submitted_fix(
        self,
    ):
        task = cases()["DS1"]
        path, healthy, defect = task["edits"][0]
        retained = (
            "assert_eq!(ContextUsageReport::from_telemetry(&decoded), Some(report));"
        )
        module = (
            "#[cfg(test)]\nmod tests {\n#[test]\nfn observe() {\n" + retained + "\n}\n}"
        )
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            template, turn = base / "pristine", base / "turn"
            original, submitted = template / path, turn / "files" / path
            for target in (original, submitted):
                target.parent.mkdir(parents=True)
            original.write_text(defect + "\n" + module)
            added = "assert!(new_observation());"
            submitted.write_text(
                "submitted_fix\n" + module.replace(retained, retained + "\n" + added)
            )
            save(turn / "delta.json", {path: {"mode": 0o600, "sha256": sha(submitted)}})
            for reference, expected in [(True, healthy), (False, defect)]:
                with clean_root(template) as root:
                    self.assertFalse(root.exists())
                    _, names, _ = isolate(task, template, root, turn, reference)
                    text = (root / path).read_text()
                    self.assertEqual(
                        names, ["agent_protocol::context_usage::tests::observe"]
                    )
                    self.assertEqual(text.splitlines()[0], expected)
                    self.assertIn(added, text)
                    self.assertNotIn(retained, text)
                    self.assertNotIn("submitted_fix", text)
            self.assertIn(retained, original.read_text())
            self.assertIn(retained, submitted.read_text())

    def test_detection_requires_clean_reference_and_corresponding_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pair = {}
            for condition, success in [("reference", True), ("fault", False)]:
                log = root / f"{condition}.log"
                state = "ok" if success else "FAILED"
                log.write_text(
                    f"test check ... {state}\ntest result: {state}. "
                    f"{int(success)} passed; {int(not success)} failed; 0 ignored;\n"
                )
                pair[condition] = {
                    "log": sha(log),
                    "exit": 0 if success else 101,
                    "names": ["check"],
                    "failed": [] if success else ["check"],
                }
            pair["detected"] = True
            self.assertTrue(detection(root, pair, ["check"]))
            with self.assertRaises(ValueError):
                detection(root, pair, ["different"])
            pair["reference"] = pair["fault"]
            with self.assertRaises(ValueError):
                detection(root, pair, ["check"])
            (root / "reference.log").write_bytes((root / "fault.log").read_bytes())
            with self.assertRaises(ValueError):
                detection(root, pair, ["check"])
            pair["detected"] = False
            self.assertFalse(detection(root, pair, ["check"]))

    def test_sensitivity_rejects_missing_duplicate_or_inconsistent_execution(self):
        failed = (
            "test a ... FAILED\ntest result: FAILED. 0 passed; 1 failed; 0 ignored;\n"
        )
        self.assertEqual(outcomes(101, failed, ["a"]), ["a"])
        with self.assertRaises(ValueError):
            outcomes(101, failed, ["a", "b"])
        with self.assertRaises(ValueError):
            outcomes(101, "test a ... ok\n" + failed, ["a"])
        with self.assertRaises(ValueError):
            outcomes(0, failed, ["a"])

    def test_early_read_does_not_establish_read_before_edit_in_a_batch(self):
        read = Action("file_read", {}, 1, 1, {"content": "example"}, False)
        edit = Action("file_edit", {}, 1, 1, {}, False)
        calls = [{"calls": ["file_read", "file_edit"]}]
        first = observe([read, edit], calls, "example")
        self.assertTrue(first["early_source"])
        self.assertFalse(first["source_before_edit"])
        edit.start = edit.end = 2
        self.assertTrue(observe([read, edit], calls, "example")["source_before_edit"])
        read.error = True
        self.assertFalse(observe([read, edit], calls, "example")["early_source"])
        with self.assertRaises(ValueError):
            observe([edit, read], calls, "example")

    def test_expanded_package_review_rejects_unrelated_build_scripts_and_escapes(self):
        inside = "testing/orchestral-coding-eval/src/parser.rs"
        outside = "apps/orchestral-cli/src/tui/mod.rs"
        self.assertEqual(check_extra_paths([inside, outside]), [outside])
        for other in (
            "build.rs",
            "testing/orchestral-coding-eval/src/../test.rs",
            "testing/orchestral-harbor/build.rs",
            "/other/file.rs",
        ):
            with self.assertRaises(ValueError):
                check_extra_paths([inside, other])

    def test_independent_sources_and_one_full_rotation(self):
        tasks = PANELS["diagnosis"]
        self.assertEqual(tasks["D09"], practice.TASKS["D09"])
        self.assertEqual(set(tasks) & set(practice.TASKS), {"D09"})
        self.assertEqual(len({t["edits"][0][0] for t in tasks.values()}), 4)
        self.assertEqual(set(contract()["checks"]), set(tasks))
        self.assertEqual(set(contract()["transfer"]), {"DS1", "DS2", "DS3"})
        self.assertEqual(
            set(contract()["transfer"])
            | set(nested_cases.CHECKS)
            | set(reproduction_cases.CHECKS),
            set(CHECKS),
        )
        self.assertEqual(len(set(schedule(tasks))), 80)
        for index, case in tasks.items():
            self.assertEqual(len(case["turns"]), 1)
            self.assertEqual(len(case["criteria"]), 4)
            for rep in range(1, 6):
                self.assertCountEqual(
                    [a for k, r, a in schedule(tasks) if (k, r) == (index, rep)],
                    ROSTER,
                )

    def test_nested_search_uses_new_sources_and_checks(self):
        panel = PANELS["nested"]
        policy = nested_cases.contract()
        self.assertEqual(panel["D09"], practice.TASKS["D09"])
        self.assertEqual(set(policy["checks"]), set(panel))
        self.assertEqual(set(policy["transfer"]), set(nested_cases.CHECKS))
        self.assertEqual(set(panel) & set(PANELS["diagnosis"]), {"D09"})
        self.assertEqual(len(set(schedule(panel))), 80)
        paths = {
            t["edits"][0][0] for t in (*panel.values(), *PANELS["diagnosis"].values())
        }
        self.assertEqual(len(paths), 7)
        for key in policy["transfer"]:
            trial = panel[key]
            self.assertEqual(len(trial["criteria"]), 4)
            self.assertEqual(len(trial["turns"]), 1)
            self.assertNotIn(trial["edits"][0][0], trial["turns"][0])
            self.assertEqual(policy["retained_tests"][key], list(CHECKS[key]))

    def test_reproduction_schedule_uses_new_sources_for_transfer(self):
        panel = PANELS["reproduction"]
        self.assertEqual(set(panel) & set(PANELS["nested"]), {"DN2"})
        self.assertEqual(panel["DN2"], PANELS["nested"]["DN2"])
        self.assertEqual(len(set(schedule(panel))), 80)
        paths = {
            task["edits"][0][0]
            for name in ("diagnosis", "nested", "reproduction")
            for task in PANELS[name].values()
        }
        self.assertEqual(len(paths), 10)
        self.assertEqual(set(panel), set(reproduction_cases.CHECKS))

    def test_only_complete_independent_and_retained_results_pass(self):
        for task, (_, _, probe, original) in CHECKS.items():
            line = f"test {probe} ... ok\n"
            output = (
                line
                + "".join(f"test {k} ... ok\n" for k in original)
                + f"test result: ok. {len(original) + 1} passed; 0 failed;"
            )
            self.assertTrue(verify(0, output, task)["verified"])
            for broken in (
                "",
                output[len(line) :],
                line + output,
                output.replace("ok", "ignored", 1),
            ):
                self.assertFalse(verify(0, broken, task)["verified"])
            self.assertFalse(verify(101, output, task)["verified"])
            self.assertFalse(verify(101, "compilation error", task)["independent_red"])
            self.assertTrue(
                verify(101, f"test {probe} ... FAILED", task)["independent_red"]
            )

    def test_retained_tests_require_separate_original_and_submitted_executions(self):
        old = {f"retained::tests::{k}" for k in "abcd"}
        new = {"parser::tests::a", "applier::tests::b"}
        output = (
            "".join(f"test {k} ... ok\n" for k in sorted(old | new))
            + "test result: ok. 6 passed; 0 failed; 0 ignored;"
        )
        self.assertTrue(verdict(0, output, old, new)["verified"])
        for broken in (
            output.replace("retained::tests::a", "parser::tests::a"),
            output.replace("applier::tests::b", "another::b"),
            output.replace("0 ignored", "1 ignored"),
            output.replace("... ok", "... FAILED", 1),
        ):
            self.assertFalse(verdict(0, broken, old, new)["verified"])
