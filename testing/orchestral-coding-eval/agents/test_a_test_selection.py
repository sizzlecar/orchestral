import unittest

from a_test_selection import inspect, selections, snippets
from action_trace import Action

CHECKS = [{"package": "example", "fail_to_pass": ["entry::tests::addition"]}]


def cmd(text):
    return Action(
        "exec_command", {"cmd": text}, 2, 2, {"stdout": "", "exit_code": 0}, False
    )


def turn(*batches):
    actions = [a for batch in batches for a in batch]
    rows = [{"reserved_usd": 1, "calls": [a.tool for a in batch]} for batch in batches]
    return rows, actions, actions


class TestSelection(unittest.TestCase):
    def test_exclude_same_batch_reads_and_accept_prior_turn(self):
        read = Action(
            "file_read", {}, 1, 1, {"content": "#[test] fn addition() {}"}, False
        )
        test = cmd("cargo test -p example entry")
        self.assertFalse(inspect([turn([read, test])], "orch", CHECKS)[1])
        self.assertTrue(inspect([turn([read]), turn([test])], "orch", CHECKS)[1])
        read.result = {
            "kind": "artifact",
            "summary": "fn addition()",
            "media_type": "application/json",
        }
        self.assertFalse(inspect([turn([read]), turn([test])], "orch", CHECKS)[1])

    def test_scope_is_for_the_declared_package_only(self):
        full = cmd("cargo test --locked -p example")
        filtered = cmd("cargo test -p example --lib entry::tests")
        for batch, label in [
            ([full], "package"),
            ([filtered], "filter"),
            ([full, filtered], "mixed"),
            ([cmd("cargo test -p other")], "other"),
            ([cmd("cargo test -p example --bin sample")], "other"),
            ([cmd("cargo test -p example -p child")], "other"),
        ]:
            self.assertEqual(selections(batch, {"example"}), label)

    def test_matching_passing_line_does_not_count_as_a_declaration(self):
        output = cmd("cat test.log")
        output.start = 1
        output.result["stdout"] = "test entry::tests::addition ... ok"
        observed = inspect(
            [turn([output], [cmd("cargo test -p example")])], "orch", CHECKS
        )
        self.assertFalse(observed[1])
        self.assertEqual(observed[2]["direct_commands"], 1)

    def test_named_snippets_include_only_returned_source(self):
        a = Action(
            "text_search",
            {},
            1,
            1,
            {
                "matches": [
                    {
                        "path": "f",
                        "preview": "value",
                        "context_before": ["fn addition() {"],
                        "nearby_test": {"name": "ignored"},
                    }
                ]
            },
            False,
        )
        self.assertEqual(list(snippets(a, "orch")), ["value", "fn addition() {"])
