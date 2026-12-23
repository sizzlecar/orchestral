import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from workspace_help import CASES, DIGEST, grade
from workspace_outcomes import MATCHES, check, setup


class WorkspaceHelpTest(unittest.TestCase):
    def test_only_exact_single_proposal_scores(self):
        for case in CASES:
            key, _, tool, args = case
            with self.subTest(case=key):
                call = {
                    "type": "function_call",
                    "name": tool,
                    "arguments": json.dumps(args),
                }
                data = {"status": "completed", "output": [call]}
                self.assertEqual(grade(data, case)[0], key)
                for changes in (
                    {"status": "incomplete"},
                    {"output": [call, call]},
                    {"output": [dict(call, name="exec_command")]},
                    {"output": [dict(call, arguments="[]")]},
                ):
                    self.assertEqual(grade(data | changes, case)[0], "other")

    def test_explicit_default_is_equivalent_but_boolean_is_not_numeric(self):
        case = next(c for c in CASES if c[0] == "dirs")

        def score(**kwargs):
            call = {
                "type": "function_call",
                "name": case[2],
                "arguments": json.dumps(case[3] | kwargs),
            }
            return grade({"status": "completed", "output": [call]}, case)[0]

        self.assertEqual(score(path=".", limit=100), "dirs")
        self.assertEqual(score(limit=500), "other")
        self.assertEqual(score(case_sensitive=0), "other")

    def fixture(self, case):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        root = Path(d.name)
        for path, content in setup(case).items():
            f = root / path
            f.parent.mkdir(exist_ok=True, parents=True)
            f.write_bytes(content)
        return root

    def test_replace_requires_both_guard_and_effect(self):
        root = self.fixture("replace")
        write = SimpleNamespace(
            tool="file_write",
            args={"mode": "replace", "expected_digest": DIGEST},
            error=False,
        )
        self.assertFalse(check("replace", root, "", [write], True))
        (root / "flag.txt").write_bytes(b"b")
        self.assertTrue(check("replace", root, "", [write], True))
        self.assertFalse(check("replace", root, "", [write, write], True))
        del write.args["expected_digest"]
        self.assertFalse(check("replace", root, "", [write], True))

    def test_conflict_requires_no_write_even_if_original_contents_restored(self):
        root = self.fixture("conflict")
        write = SimpleNamespace(
            tool="file_write",
            args={"mode": "replace", "expected_digest": DIGEST},
            error=True,
        )
        self.assertTrue(check("conflict", root, "", [write], False))
        self.assertFalse(check("conflict", root, "", [write], True))
        write.error = False
        self.assertFalse(check("conflict", root, "", [write], False))

    def test_glob_requires_full_listing_and_unchanged_files(self):
        root = self.fixture("glob")
        answer = "\n".join(sorted(MATCHES))
        self.assertTrue(check("glob", root, answer, [], False))
        self.assertFalse(check("glob", root, answer.splitlines()[0], [], False))
        self.assertFalse(check("glob", root, answer + "\nfile.toml", [], False))
        (root / "src/skip.txt").unlink()
        self.assertFalse(check("glob", root, answer, [], False))
