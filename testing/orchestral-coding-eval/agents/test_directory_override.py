import json
import unittest

from directory_override import FIELDS, classify, history, request


def choose(case, arm, **args):
    return classify(
        {
            "status": "completed",
            "output": [
                {
                    "type": "function_call",
                    "name": "exec_command",
                    "arguments": json.dumps({"cmd": case[1], **args}),
                }
            ],
        },
        case,
        arm,
    )[0]


class DirectoryOverride(unittest.TestCase):
    def test_only_declared_field_and_correct_directory_count(self):
        root = history.CASES[0]
        sub = history.CASES[-2]
        other = history.CASES[-1]
        for arm, field in FIELDS.items():
            self.assertEqual(choose(root, arm), "omitted")
            self.assertEqual(choose(root, arm, **{field: "."}), "explicit")
            self.assertEqual(choose(sub, arm, **{field: "web"}), "explicit")
            self.assertEqual(choose(other, arm, **{field: history.OTHER}), "explicit")
            self.assertEqual(choose(other, arm), "wrong_directory")
            self.assertEqual(choose(root, arm, **{field: "web/.."}), "wrong_directory")
        self.assertEqual(choose(root, "override", workdir=history.ROOT), "other")
        self.assertEqual(
            choose(root, "control", session={"kind": "background"}), "other"
        )

    def test_only_schema_and_history_field_names_change(self):
        props = {k: {"type": "object"} for k in ["cmd", "max_output_tokens", "session"]}
        props["workdir"] = {"type": "string", "minLength": 1}
        tools = [{"name": "exec_command", "parameters": {"properties": props}}]
        for case in history.CASES:
            control, override = [
                json.dumps(request(case, arm, tools, "system")) for arm in FIELDS
            ]
            self.assertEqual(override.count("directory_override"), 2)
            self.assertEqual(override.replace("directory_override", "workdir"), control)
            if case[-1] == history.OTHER:
                self.assertIn(
                    history.OTHER, json.loads(override)["input"][0]["content"]
                )
