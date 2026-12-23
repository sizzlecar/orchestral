import json
import unittest
from pathlib import Path

from action_trace import Action
from command_costs import directories


class CommandCostTests(unittest.TestCase):
    def test_only_count_explicit_exact_root_without_assuming_other_paths(self):
        root = Path("/tmp/项目")
        command = {"cmd": "pwd"}
        explicit = {**command, "workdir": str(root)}
        items = [
            Action("exec_command", args, 0)
            for args in (
                command,
                explicit,
                {**command, "workdir": "."},
                {**command, "workdir": str(root / "sub")},
            )
        ]
        items.append(Action("write_stdin", explicit, 0))
        expected = len(
            json.dumps(explicit, ensure_ascii=False, separators=(",", ":")).encode()
        ) - len(b'{"cmd":"pwd"}')
        self.assertEqual(
            directories(items, root),
            {
                "exact_root": 1,
                "redundant_argument_bytes": expected,
                "implicit": 1,
                "other": 2,
                "launches": 4,
            },
        )
