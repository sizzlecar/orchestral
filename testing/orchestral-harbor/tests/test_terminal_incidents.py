import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import terminal_incidents as inc
from terminal_trials import write
from verifier_wheels import pins, select, tags


class IncidentTests(unittest.TestCase):
    def test_zero_is_not_automatically_an_agent_failure_or_retry(self):
        text = "Everything's installed!\nfailed to download\nfailed to extract\nnetwork timeout"
        zero = {"reward": 0.0}
        kind = lambda log: inc.classify(None, zero, False, log, uv_installer=True)
        self.assertEqual(kind(text), "wheel-network")
        self.assertEqual(kind("test session starts\n" + text), "review")
        self.assertEqual(kind("error"), "review")
        self.assertEqual(
            inc.classify(None, zero, True, text, uv_installer=True), "tests"
        )
        self.assertEqual(
            inc.classify("AgentTimeoutError", zero, False, text, uv_installer=True),
            "agent-timeout",
        )
        with self.assertRaises(ValueError):
            inc.classify(None, {"reward": 1.0}, False, text, uv_installer=True)

    def test_timeout_after_test_start_is_not_proof_of_setup_failure(self):
        cases = {
            "Get:8 http://example.invalid": "apt-stall",
            "Downloading example (3.1MiB)": "archive-stall",
            "Everything's installed!\nsource env.fish": "post-install-stall",
            "Everything's installed!\nInstalled 3 packages\nsource env.fish": "review",
            "unknown stall": "review",
        }
        for log, expected in cases.items():
            self.assertEqual(
                inc.classify(
                    "VerifierTimeoutError", None, False, log, uv_installer=True
                ),
                expected,
            )
            self.assertEqual(
                inc.classify(
                    "VerifierTimeoutError",
                    None,
                    False,
                    "collected 1 item\n" + log,
                    uv_installer=True,
                ),
                "review",
            )

    def test_remote_matching_requires_full_panel_and_preserves_agent_timeouts(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            key = "0" * 64
            meta = {
                "inventory": {"qualified": {"example": {}}},
                "order": [
                    ["example", r, a]
                    for r in (1, 2)
                    for a in ("orch", "pi", "opencode")
                ],
            }
            report = {
                "trials": {},
                "partial": False,
                "classifier": inc.sha256(Path(inc.__file__)),
                "plan": key,
            }
            for i, order in enumerate(meta["order"]):
                job, _, _ = inc.identify(meta, key, i)
                (root / job).mkdir()
                row = {
                    "receipt": str(i),
                    "lock": str(i),
                    "reward": {"reward": 0.0},
                    "exception": "AgentTimeoutError" if i == 0 else None,
                }
                write(
                    root / job / "result.json",
                    {**row, "order": order, "plan": key, "index": i, "job": job},
                )
                report["trials"][str(i)] = {
                    **row,
                    "classification": "agent-timeout"
                    if i == 0
                    else "wheel-network"
                    if i == 4
                    else "tests",
                    "log": "log",
                    "ctrf": None if i in (0, 4) else "ctrf",
                }
            self.assertEqual(inc.affected(root, meta, key, report), [3, 4, 5])
            for change in [
                {"receipt": "changed"},
                {"classification": "review"},
                {"classification": "wheel-network", "ctrf": "present"},
            ]:
                with (
                    patch.dict(report["trials"]["4"], change),
                    self.assertRaises(ValueError),
                ):
                    inc.affected(root, meta, key, report)
            with self.assertRaises(ValueError):
                inc.affected(root, meta, key, {**report, "partial": True})

    def test_wheel_selection_rejects_foreign_origin_abi_or_unlocked_digest(self):
        name = "demo-1.0.0-py3-none-any.whl"
        row = {
            "filename": name,
            "url": "https://files.pythonhosted.org/x/" + name,
            "packagetype": "bdist_wheel",
            "yanked": False,
            "digests": {"sha256": "a" * 64},
        }

        def pick(info):
            return select([info], "demo", "1.0.0", {"a" * 64}, tags(13, 36))

        self.assertEqual(pick(row)[0], name)
        abi = "demo-1.0.0-cp311-cp311-linux_x86_64.whl"
        for change in [
            {"url": "https://other.invalid/" + name},
            {"digests": {"sha256": "b" * 64}},
            {"yanked": True},
            {"filename": abi, "url": "https://files.pythonhosted.org/x/" + abi},
        ]:
            with self.assertRaises(ValueError):
                pick({**row, **change})
        with tempfile.TemporaryDirectory() as tmp:
            lock = Path(tmp) / "lock"
            lock.write_text("demo==1.0.0 --hash=sha256:" + "a" * 64 + "\n")
            self.assertEqual(pins(lock), {"demo": ("1.0.0", {"a" * 64})})
            lock.write_text("demo==1.0.0\n")
            with self.assertRaises(ValueError):
                pins(lock)
