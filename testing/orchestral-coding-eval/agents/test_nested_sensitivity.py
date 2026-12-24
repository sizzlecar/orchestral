"""A retained red test must not become evidence for a submitted regression."""

import importlib.util
import os
import tempfile
import unittest
from pathlib import Path

import nested_cases
import reproduction_cases
from diagnosis_sensitivity import NeedsReview, isolate
from exercises import save, sha

OLD = "#[test]\nfn old_case() { assert!(false); }\n"
NEW = "#[test]\nfn new_case() { assert!(true); }\n"
MARK = "#[cfg(test)]\nmod tests"


class NestedSensitivity(unittest.TestCase):
    def sample(self, name, original=OLD, submitted=OLD + NEW):
        context = tempfile.TemporaryDirectory()
        self.addCleanup(context.cleanup)
        base = Path(context.name).resolve()
        template, turn = base / "reference", base / "turn"
        task = nested_cases.cases()[name]
        source, good, bug = task["edits"][0]
        external = name == "DN2"
        module = str(Path(source).with_suffix("") / "tests.rs") if external else source

        def files(code, tests):
            if external:
                return {source: code + "\n" + MARK + ";\n", module: tests}
            return {source: code + "\n" + MARK + " {\n" + tests + "}\n"}

        for root, code, body in [
            (template, bug, original),
            (turn / "files", "submitted_fix", submitted),
        ]:
            manifest = {}
            for key, value in files(code, body).items():
                path = root / key
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(value)
                manifest[key] = {"mode": 0o600, "sha256": sha(path)}
        save(turn / "delta.json", manifest)
        return task, template, turn, source, module, good, bug

    def test_runs_new_names_only_with_identical_checks_on_original_implementations(
        self,
    ):
        for key in nested_cases.SPECS:
            task, template, turn, source, module, good, bug = self.sample(key)
            hashes = set()
            for healthy, want in [(True, good), (False, bug)]:
                root = template.parent / str(healthy)
                flags, names, digest = isolate(task, template, root, turn, healthy)
                self.assertEqual(flags, ["--lib"])
                prefix = nested_cases.CHECKS[key][2].rsplit("::", 1)[0]
                self.assertEqual(names, [prefix + "::tests::new_case"])
                text = (root / source).read_text()
                self.assertEqual(text.splitlines()[0], want)
                self.assertNotIn("submitted_fix", text)
                self.assertIn(NEW, (root / module).read_text())
                hashes.add(digest)
            self.assertEqual(len(hashes), 1)

    def test_deletions_need_review_before_overlay(self):
        task, template, turn, source, *_ = self.sample("DN1")
        root = template.parent / "result"
        save(turn / "delta.json", {source: None})
        with self.assertRaises(NeedsReview):
            isolate(task, template, root, turn, False)
        self.assertFalse(root.exists())
        save(turn / "delta.json", [source])
        with self.assertRaises(TypeError):
            isolate(task, template, root, turn, False)

    def test_rejects_only_retained_renamed_or_duplicate_tests(self):
        for tests in (OLD, NEW, OLD + OLD, OLD.replace("false", "true") + NEW):
            task, template, turn, *_ = self.sample("DN1", submitted=tests)
            with self.assertRaises(ValueError):
                isolate(task, template, template.parent / "result", turn, False)

    @unittest.skipUnless(
        importlib.util.find_spec("yaml"), "requires evaluation virtualenv"
    )
    def test_review_status_must_be_reproduced_from_the_submission(self):
        import diagnosis_sensitivity as sensitivity
        from diagnosis_transfer import validate_pair

        task, template, turn, *_ = self.sample("DN1", submitted=OLD)
        attempt = template.parent / "run"
        attempt.mkdir()
        turn = turn.rename(attempt / "turn-1")
        registration = template.parent / "plan.json"
        save(registration, {})
        receipt = {"result_digest": "trial"}
        record = {
            "registration": sha(registration),
            "driver": sha(Path(sensitivity.__file__)),
            "result": receipt["result_digest"],
            "delta": sha(turn / "delta.json"),
            "isolated_round_trip": False,
            "detected": None,
            "pending": "no unambiguous new named tests",
        }
        args = task, template, attempt, attempt, registration, receipt
        checks = attempt / "checks.json"
        save(checks, record)
        self.assertIsNone(validate_pair(*args))
        for forgery in ({"detected": True}, {"pending": "other"}, {"reference": {}}):
            save(checks, {**record, **forgery})
            with self.assertRaisesRegex(ValueError, "unconfirmed review status"):
                validate_pair(*args)

    def test_frozen_transfer_jobs_require_original_sources_and_assertions(self):
        from diagnosis_sensitivity import transfer_tasks
        from exercise_receipts import read
        from exercises import HERE

        plan = read(HERE.parent / "reports/2026-12-24-nested-registered.json")
        self.assertEqual(list(transfer_tasks(plan)), list(nested_cases.SPECS))
        del plan["retained_tests"]["DN2"]
        with self.assertRaises(ValueError):
            transfer_tasks(plan)

    @unittest.skipUnless(
        os.environ.get("ORCH_NESTED_CONTROL_DIR"),
        "Requires a fresh directory and offline Rust dependencies on macOS",
    )
    def test_pristine_implementations_rebuild_and_distinguish_new_tests(self):
        self.check_rebuilds(nested_cases, "ORCH_NESTED_CONTROL_DIR")

    @unittest.skipUnless(
        os.environ.get("ORCH_REPRODUCTION_CONTROL_DIR"),
        "Requires a fresh directory and offline Rust dependencies on macOS",
    )
    def test_reproduction_rebuilds_omit_the_submitted_fix(self):
        self.check_rebuilds(reproduction_cases, "ORCH_REPRODUCTION_CONTROL_DIR")

    def check_rebuilds(self, panel, variable):
        from diagnosis_cases import DEVELOPMENT
        from diagnosis_sensitivity import clean_root, prepare, replay
        from exercises import snapshot

        output = Path(os.environ[variable])
        output.mkdir()
        for key in panel.CHECKS:
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp).resolve()
                template = base / "template"
                attempt = base / "attempt"
                task = panel.cases()[key]
                with clean_root(template) as work:
                    prepare(task, work)
                    work.rename(template)
                attempt.mkdir()
                save(attempt / "initial.json", snapshot(template)[0])
                file = Path(task["edits"][0][0])
                _, layout = (template / file).read_text().split(MARK)
                module = (
                    file.with_suffix("") / "tests.rs" if layout.strip() == ";" else file
                )
                tests = (
                    DEVELOPMENT / f"{key}.rs"
                ).read_text() + "\n#[test]\nfn unaffected_control() {}\n"
                # Neither replay can compile if it imports the proposed implementation.
                broken = 'compile_error!("copied the submitted fix");\n' + MARK
                if module != file:
                    candidate = {
                        file: broken + layout,
                        module: (template / module).read_text() + "\n" + tests,
                    }
                else:
                    candidate = {
                        file: broken + layout.rstrip().removesuffix("}") + tests + "}\n"
                    }
                turn = attempt / "turn-1"
                delta = {}
                for name, content in candidate.items():
                    path = turn / "files" / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(content)
                    delta[str(name)] = {"mode": 0o600, "sha256": sha(path)}
                save(turn / "delta.json", delta)
                dest = output / key
                dest.mkdir()
                ref, bad = [
                    replay(template, task, attempt, dest, healthy)
                    for healthy in (True, False)
                ]
                self.assertEqual(ref["module"], bad["module"])
                self.assertEqual(ref["names"], bad["names"])
                self.assertEqual(len(ref["names"]), 2)
                self.assertEqual(ref["failed"], [])
                prefix, probe = panel.CHECKS[key][2].rsplit("::", 1)
                self.assertEqual(bad["failed"], [f"{prefix}::tests::{probe}"])
                save(dest / "receipt.json", {"reference": ref, "fault": bad})
