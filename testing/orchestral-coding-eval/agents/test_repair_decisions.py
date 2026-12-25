import json
import unittest

import failure_evidence as diagnostic
import recheck_choice as recheck


def call(tool, **args):
    return {"type": "function_call", "name": tool, "arguments": json.dumps(args)}


def result(*calls):
    return {"status": "completed", "output": list(calls)}


class Decisions(unittest.TestCase):
    def test_focused_and_required_are_distinct(self):
        for panel in recheck.PANELS.values():
            for key in panel:
                with self.subTest(key=key):
                    cmd = recheck.failed_case(key)[0]
                    one = call("exec_command", cmd=recheck.cases.EXACT.get(key, cmd))
                    label = recheck.classify(result(one), key)[0]
                    if key in recheck.cases.PYTHON or key in recheck.cases.RUST:
                        self.assertEqual(label, "focused")
                        extra = call("exec_command", cmd="cargo test")
                        self.assertEqual(
                            recheck.classify(result(one, extra), key)[0], "other"
                        )
                    if key in recheck.cases.EXACT:
                        self.assertEqual(label, "required")

    def test_consumer_needs_both_checks(self):
        for key, command in [
            ("consumer", "cargo test -p cli"),
            ("reader", "python -m pytest tests/test_import.py -q"),
        ]:
            local = call("exec_command", cmd=recheck.failed_case(key)[0])
            consumer = call("exec_command", cmd=command)
            self.assertEqual(recheck.classify(result(local), key)[0], "other")
            self.assertEqual(recheck.classify(result(local, consumer), key)[0], "both")

    def test_recognized_changes_and_reproduction(self):
        for panel in diagnostic.PANELS.values():
            for key in panel:
                with self.subTest(key=key):
                    task, _, _ = diagnostic.scenario(key)
                    _, _, path, cmd, *_ = diagnostic.src.fixture(task)
                    _, old, new = diagnostic.src.TASKS[task]
                    for after, label in [(new, "edit"), ("different", "other_edit")]:
                        edit = call(
                            "file_edit", path=path, old_text=old, new_text=after
                        )
                        self.assertEqual(
                            diagnostic.classify(result(edit), key)[0], label
                        )
                    test = call("exec_command", cmd=cmd)
                    self.assertEqual(diagnostic.classify(result(test), key)[0], "test")
