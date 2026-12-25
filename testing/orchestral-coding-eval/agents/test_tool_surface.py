import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from tool_surface_replay import possible_session, replay


class ToolSurfaceTests(unittest.TestCase):
    def test_only_a_confirmed_exit_keeps_process_input_deferred(self):
        def launch(result, error=False):
            return possible_session(
                SimpleNamespace(tool="exec_command", result=result, error=error)
            )

        self.assertFalse(launch({"exit_code": 1}))
        self.assertTrue(launch({"exit_code": 1}, True))
        for other in (
            {"exit_code": True},
            {"exit_code": 0, "kind": "artifact"},
            {"exit_code": 0, "session_id": 7},
            {"alive": True},
            {"alive": None, "exit_code": 0},
        ):
            self.assertTrue(launch(other))

    def test_same_batch_is_early_and_only_artifacts_survive_a_turn(self):

        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root / "session-journals").mkdir()
            records = []
            steps = []
            for n, names in enumerate(
                (
                    ["exec_command", "artifact_read"],
                    ["write_stdin"],
                    ["artifact_read", "write_stdin"],
                )
            ):
                records.append(
                    {
                        "payload": {
                            "type": "tool_exchange_committed",
                            "retained_artifacts": ["ref"] if n == 0 else [],
                            "assistant": {
                                "content": [
                                    {"type": "tool_call", "name": name}
                                    for name in names
                                ]
                            },
                        }
                    }
                )
                batch = [
                    SimpleNamespace(
                        tool=name,
                        args={},
                        result={"alive": True},
                        error=False,
                        start=n,
                        end=n,
                    )
                    for name in names
                ]
                steps.append(({"reserved_usd": 1, "calls": names}, batch))
            (root / "session-journals/session-demo.json").write_text(
                json.dumps(records)
            )
            source = [((0, "task", 1, "orch"), root, None, None, 2)]
            with (
                patch("tool_surface_replay.cases", return_value=source),
                patch(
                    "tool_surface_replay.load",
                    side_effect=[steps[0][1] + steps[1][1], steps[2][1]],
                ),
                patch(
                    "tool_surface_replay.calls_in_order",
                    side_effect=[[steps[0][0], steps[1][0]], [steps[2][0]]],
                ),
            ):
                observed = replay(None, None, None, Path(__file__))
            self.assertEqual(
                observed["calls_before_visible"], {"artifact_read": 1, "write_stdin": 1}
            )
            self.assertEqual(
                observed["requests_deferring"], {"artifact_read": 1, "write_stdin": 2}
            )
