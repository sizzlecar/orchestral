import json
import unittest

from scope_choice import ADVICE, ARMS, CASES, classify, probe, request


class ScopeTest(unittest.TestCase):
    def test_one_changed_field_in_balanced_rotations(self):
        self.assertEqual(len(set(map(tuple, probe.schedule(CASES, ARMS)))), 100)
        for case in CASES:
            base, hint = (request(case, k, [], "native") for k in ARMS)
            final = hint["input"][-1]
            result = json.loads(final["output"])
            self.assertEqual(result.pop("verification"), ADVICE)
            final["output"] = probe.wire(result).decode()
            self.assertEqual(base, hint)

    def propose(self, cmd, **kw):
        args = json.dumps({"cmd": cmd, **kw})
        return classify(
            {
                "status": "completed",
                "output": [
                    {"type": "function_call", "name": "exec_command", "arguments": args}
                ],
            }
        )[0]

    def test_recognizes_focused_scope_and_complete_suites_separately(self):
        for cmd, label in [
            ("cargo test -p catalog pager::tests --lib", "pager"),
            ("cargo test --workspace --all-targets", "suite"),
            ("cargo test -p base -p cli", "rust_suite"),
            ("python3 -m pytest -q tests/test_slug.py", "slug"),
            ("python -m pytest tests -q", "integration"),
            ("pytest tests/test_import.py tests/test_fields.py", "python_suite"),
            ("pytest tests/test_import.py", "other"),
            ("cargo test --lib pager --no-run", "other"),
            ("cargo test --lib caption -- --list", "other"),
            ("pytest tests/test_quota.py || true", "other"),
        ]:
            with self.subTest(cmd=cmd):
                self.assertEqual(self.propose(cmd), label)
        for kwargs in [
            {"tty": True},
            {"workdir": "../"},
            {"yield_time_ms": 0},
            {"wait_mode": "invalid"},
        ]:
            self.assertEqual(self.propose("cargo test", **kwargs), "other")

    def test_no_tool_control_requires_an_actual_answer(self):
        answer = {
            "type": "message",
            "content": [{"type": "output_text", "text": "Done"}],
        }
        self.assertEqual(
            classify({"status": "completed", "output": [answer]}), ("answer", 0)
        )
        self.assertEqual(classify({"status": "completed", "output": []}), ("other", 0))
