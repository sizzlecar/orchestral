import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from native import CLIENTS, checked_steps, client, native_steps
from score import comparison_identity
from turn_budget_replay import tool_window


class NativeStepsTest(unittest.TestCase):
    def test_budget_notice_must_be_a_single_trailing_system_message(self):
        user = {"role": "user", "content": "Read the notes"}
        notice = {"role": "system", "content": "last opportunity to request tools"}
        early = {
            "role": "system",
            "content": "At most three more responses can request tools",
        }
        self.assertIsNone(tool_window([user]))
        self.assertEqual(tool_window([user, notice]), 1)
        self.assertEqual(tool_window([user, early]), 3)
        for invalid in (
            [user, early, notice],
            [notice, user],
            [user, notice, notice],
            [user, dict(notice, role="assistant")],
        ):
            with self.assertRaises(ValueError):
                tool_window(invalid)

    def test_compare_registered_hints_without_ignoring_actual_limits(self):
        settings = {"requests_per_turn": 12}
        common = {"limits": [12, 2048], "model": "example"}
        for arm in (*CLIENTS, "baseline"):
            peer = "orch" if arm == "baseline" else arm
            hint = None if peer == "pi" else 12
            identity = dict(common, client=peer, native_step_limit=hint, binary=peer)
            self.assertEqual(comparison_identity(arm, identity, settings), common)
            self.assertIn("native_step_limit", identity)
            for mutation in (
                {"native_step_limit": 12 if hint is None else None},
                {"native_step_limit": 12.0},
                {"limits": [11, 2048]},
                {"client": "other"},
            ):
                with self.assertRaises(ValueError):
                    comparison_identity(arm, identity | mutation, settings)
            with self.assertRaises(ValueError):
                comparison_identity(arm, identity, {})
            identity.pop("native_step_limit")
            with self.assertRaises(ValueError):
                comparison_identity(arm, identity, settings)
            self.assertEqual(comparison_identity(arm, identity, {}), common)

    def test_mismatch_rejected_even_if_client_has_no_step_option(self):
        with patch.dict(os.environ, ORCH_EVAL_REQUESTS_PER_TURN="7"):
            for name in CLIENTS:
                with self.assertRaisesRegex(ValueError, "runner and meter"):
                    checked_steps(name, 8)
            self.assertEqual(checked_steps("orch", 7), 7)
            self.assertEqual(checked_steps("opencode", 7), 7)
            self.assertIsNone(checked_steps("pi", 7))
        for bad in [True, "7", 0, -1, 3.5]:
            with self.assertRaises(ValueError):
                native_steps("orch", bad)

    def test_opencode_preserves_config_and_resume_while_receiving_budget(self):
        with tempfile.TemporaryDirectory() as folder:
            home = Path(folder)

            def prepare(hint):
                argv = client(
                    "opencode",
                    "binary",
                    home,
                    "http://localhost/v1",
                    None,
                    "id",
                    "request",
                    "model",
                    True,
                    {},
                    2048,
                    steps=hint,
                )
                self.assertEqual(argv[-2:], ["--continue", "request"])
                return json.loads((home / "opencode.json").read_text())

            original = prepare(None)
            aligned = prepare(12)
            self.assertEqual(aligned["agent"].pop("build"), {"steps": 12})
            self.assertEqual(aligned, original)

    def test_opencode_keeps_project_plugins_off_with_only_the_workspace_rules(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp).resolve()
            home = base / "home"
            home.mkdir()
            workspace = base / "workspace"
            workspace.mkdir()

            def prepare(resume):
                env = {}
                client(
                    "opencode",
                    "opencode",
                    home,
                    "http://localhost/v1",
                    None,
                    "id",
                    "request",
                    "model",
                    resume,
                    env,
                    2048,
                    steps=12,
                    workspace=workspace,
                )
                self.assertEqual(env["OPENCODE_DISABLE_PROJECT_CONFIG"], "1")
                self.assertEqual(env["OPENCODE_DISABLE_DEFAULT_PLUGINS"], "1")
                self.assertEqual(env["OPENCODE_DISABLE_CLAUDE_CODE"], "1")
                config = json.loads(Path(env["OPENCODE_CONFIG"]).read_text())
                self.assertEqual(config["permission"]["skill"], "deny")
                self.assertEqual(config["permission"]["task"], "deny")
                return config.get("instructions")

            (base / "AGENTS.md").write_text("unrelated parent")
            self.assertIsNone(prepare(False))
            guide = workspace / "AGENTS.md"
            guide.write_text("project rules")
            for resume in (False, True):
                self.assertEqual(prepare(resume), [str(guide)])
            guide.unlink()
            guide.symlink_to(base / "AGENTS.md")
            with self.assertRaises(ValueError):
                prepare(True)
