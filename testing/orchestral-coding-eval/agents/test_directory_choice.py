import json
import unittest

import directory_choice as choice


class DirectoryTests(unittest.TestCase):
    def test_location_is_only_change(self):
        schemas = [
            {
                "name": "exec_command",
                "parameters": {
                    "properties": {"workdir": {"type": "string", "minLength": 1}}
                },
            }
        ]
        for case in choice.CASES:
            left, right = (
                choice.request(case, arm, schemas, "stock") for arm in choice.HINTS
            )
            right["tools"][0]["parameters"]["properties"]["workdir"].pop("description")
            self.assertEqual(left, right)
            self.assertEqual(left["tools"], schemas)

    def test_command_and_root_are_both_required(self):
        def classify(case, **args):
            return choice.classify(
                {
                    "status": "completed",
                    "output": [
                        {
                            "type": "function_call",
                            "name": "exec_command",
                            "arguments": json.dumps({"cmd": case[1], **args}),
                        }
                    ],
                }
            )

        for case in choice.CASES:
            self.assertEqual(classify(case, workdir=case[3]), ("explicit", case[0]))
            implicit = "omitted" if case[3] == choice.ROOT else "wrong_directory"
            self.assertEqual(classify(case), (implicit, case[0]))
            self.assertEqual(classify(case, workdir="/etc")[0], "wrong_directory")
            self.assertEqual(classify(case, cmd="unexpected")[0], "other")
            self.assertEqual(classify(case, tty=True)[0], "other")
            self.assertEqual(classify(case, workdir="")[0], "wrong_directory")
        self.assertEqual(
            classify(choice.CASES[-2], workdir="./web/"), ("explicit", "subdir")
        )
