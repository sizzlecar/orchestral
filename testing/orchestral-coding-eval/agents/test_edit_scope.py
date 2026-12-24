import json
import unittest

from edit_modules import NEW
from edit_scope import decide, scope, stable_read


def call(name, **args):
    return {"type": "function_call", "name": name, "arguments": json.dumps(args)}


class EditScopeTest(unittest.TestCase):
    def test_nonce_normalization_preserves_source_and_metadata(self):
        source = "a" * 64

        def record(char):
            return (
                json.dumps({"result": {"revision": char * 64, "path": "doc"}})
                + "\n"
                + source
            )

        actual = stable_read(record("a"), source)
        self.assertEqual(actual, stable_read(record("b"), source))
        self.assertTrue(actual.endswith(source))
        self.assertEqual(json.loads(actual.splitlines()[0])["result"]["path"], "doc")
        with self.assertRaises(ValueError):
            stable_read(record("z"), source)
        with self.assertRaises(ValueError):
            stable_read(record("a"), "missing")

    def test_requires_whole_module_and_matching_package(self):
        case = NEW[0]
        self.assertEqual(
            scope(case, "cargo test -p calendar --lib leap::tests"), "module"
        )
        self.assertEqual(scope(case, "cargo test -p calendar"), "broad")
        for cmd in [
            "cargo test skipped_century",
            "cargo test -p other leap",
            "cargo test leap && true",
            "cargo test leap -- --skip skipped_century",
            "cargo test leap\ntrue",
            "cargo test leap --no-run",
            "cargo test leap::tests::skipped_century",
            "cargo test 'leap",
        ]:
            self.assertNotEqual(scope(case, cmd), "module")

    def test_native_names_and_batch_policy(self):
        for arm, cmd in [
            ("orch_pi", call("exec_command", cmd="cargo test leap")),
            ("pi_orch", call("bash", command="cargo test leap")),
        ]:
            for label, actions in [
                ("module", [cmd]),
                ("mixed", [cmd, cmd]),
                ("mixed", [call("read", path="example"), cmd]),
                ("other", []),
            ]:
                self.assertEqual(
                    decide({"status": "completed", "output": actions}, NEW[0], arm)[0],
                    label,
                )
        self.assertEqual(
            decide({"status": "incomplete", "output": [cmd]}, NEW[0], "pi_pi")[0],
            "incomplete",
        )
