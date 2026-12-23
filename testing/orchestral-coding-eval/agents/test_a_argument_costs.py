import unittest

from a_argument_costs import observed_roots, traffic
from action_trace import Action


def result(workspace, *, error=False):
    return Action("file_read", {}, 0, 0, {"workspace": workspace}, error)


class ArgumentCostsTests(unittest.TestCase):
    def test_sources_are_independent_of_model_paths_and_archive_moves(self):
        shell = Action(
            "exec_command",
            {"workdir": "/wrong"},
            0,
            0,
            {"workspace": "/also-wrong"},
            False,
        )
        records = [
            (False, [result("/project"), shell, result("/wrong", error=True)]),
            (True, [result("/retry")]),
        ]
        self.assertEqual(observed_roots(records), {False: "/project", True: "/retry"})
        for changed in (
            records[:1],
            records + [(True, [result("/elsewhere")])],
            [(False, [result("relative")]), records[1]],
        ):
            with self.assertRaises(ValueError):
                observed_roots(changed)

    def test_counts_only_non_edit_batches_and_excludes_reasoning(self):
        def call(name, **args):
            return Action(name, args, 0, 0, {}, False)

        batches = [
            [call("exec_command", cmd="ls", workdir="/project")],
            [call("file_edit"), call("exec_command", cmd="ls", workdir="/project")],
            [call("exec_command", cmd="ls", workdir="/project/a"), call("file_read")],
            [call("write_stdin", session_id=4)],
        ]
        rows = [
            {
                "reserved_usd": 1,
                "usage": {
                    "output_tokens": 30,
                    "output_tokens_details": {"reasoning_tokens": 5},
                },
                "calls": [a.tool for a in batch],
            }
            for batch in batches
        ]
        actions = [action for batch in batches for action in batch]
        counts = traffic(rows, actions, "/project")
        self.assertEqual(
            counts["before_edit"]["redundant_argument_bytes"],
            len(',"workdir":"/project"'),
        )
        self.assertEqual(counts["after_edit"]["redundant_argument_bytes"], 0)
        self.assertEqual(counts["after_edit"]["calls"], 2)
        self.assertEqual(counts["after_edit"]["other_output"], 25)
        rows[0]["usage"]["output_tokens"] = 4
        with self.assertRaises(ValueError):
            traffic(rows, actions, "/project")
