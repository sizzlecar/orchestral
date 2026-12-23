import json
import unittest
from pathlib import Path
from unittest.mock import patch

from action_trace import Action
from command_costs import directories, observed_workspace, stage


class CommandCostTests(unittest.TestCase):
    def test_archived_workspace_comes_from_observations_not_proposals(self):
        def read(root, error=False):
            return Action("file_read", {}, 0, result={"workspace": root}, error=error)

        actions = [
            Action("exec_command", {"cmd": "pwd", "workdir": "/original"}, 0),
            read("/other", True),
        ]
        self.assertEqual(
            directories(actions, observed_workspace(actions)),
            {"launches": 1, "unbound": 1},
        )
        actions.append(read("/original"))
        self.assertEqual(
            directories(actions, observed_workspace(actions))["exact_root"], 1
        )
        for records in ([read("relative")], actions + [read("/other")]):
            with self.assertRaises(ValueError):
                observed_workspace(records)

    @patch("command_costs.collect", return_value={"attempts": {"orch": []}})
    @patch("command_costs.sha", return_value="frozen")
    @patch("command_costs.read", return_value={"tasks": ["work"], "clients": ["orch"]})
    def test_incomplete_prefix_without_incident_is_rejected(
        self, _read, _sha, _collect
    ):
        with self.assertRaisesRegex(ValueError, "missing or unmeasured"):
            stage(Path("root"), Path("plan"), None, 1)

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
