import unittest

from foreground_arguments import command_delta
from search_lines import wire


class CommandDeltaTests(unittest.TestCase):
    def test_only_exact_root_argument_changes(self):
        def size(value):
            return len(wire(value))

        args = {
            "cmd": "cat /workspace/path",
            "workdir": "/workspace",
            "max_output_tokens": 200,
        }
        counts = command_delta(args, "/workspace", size)
        self.assertEqual(counts["omit_delta"], len(',"workdir":"/workspace"'))
        self.assertEqual(counts["short_root_overhead"], len(',"workdir":"/repo"'))
        self.assertEqual(counts["dot_delta"], len("/workspace") - 1)
        self.assertEqual(args["workdir"], "/workspace")
        for path in ["/workspace/test", "/other", "./", "/workspace/"]:
            different = command_delta(dict(args, workdir=path), "/workspace", size)
            self.assertEqual(different["other"], 1)
            self.assertEqual(different["omit_delta"], 0)
        self.assertEqual(
            command_delta({"cmd": "pwd"}, "/workspace", size)["implicit"], 1
        )
