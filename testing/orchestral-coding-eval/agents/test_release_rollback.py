"""Verify the published upgrade results against both installable archives."""

import unittest

from release_rollback import HERE, INSTALLER, REPORTS, STABLE, read, sha


class UpgradeTest(unittest.TestCase):
    def test_upgrade_and_recovery(self):
        stable = read(STABLE)
        receipt = REPORTS / "2026-12-26-stdlib-imports.json"
        data = read(REPORTS / "2026-12-26-package-rollback.json")
        self.assertEqual(data["candidate"], read(receipt)["archive"])
        self.assertEqual(data["receipt"], sha(receipt))
        self.assertEqual(data["prior_archive"], stable["sha256"])
        self.assertEqual(data["installer"], INSTALLER)
        self.assertEqual(data["config"], stable["official"]["base_config"])
        self.assertEqual(
            data["drivers"],
            {
                name: sha(HERE / name)
                for name in (
                    "release_rollback.py",
                    "upgrade_probe.py",
                    "archive_continuity.py",
                )
            },
        )
        old, new = "0.5.0", "0.6.0"
        self.assertEqual(
            [
                (s["requested"], s["wrong_checksum"], s["exit"], s["active"])
                for s in data["install"]
            ],
            [
                (old, False, 0, old),
                (new, True, 1, old),
                (new, False, 0, new),
                (old, False, 0, old),
            ],
        )
        source = data["sessions"]["published"]
        self.assertEqual(source["sha256"], stable["official"]["binaries"][0])
        self.assertEqual(len(source["trials"]), 5)
        for trial in source["trials"]:
            trace = trial["roundtrip"]
            self.assertEqual(trace["writes"], 1)
            steps = trace["steps"]
            self.assertEqual(
                [s["session"] for s in steps],
                [
                    "mixed",
                    "legacy",
                    "mixed",
                    "modern",
                    "mixed",
                    "modern",
                    "legacy",
                    "fresh",
                    "fresh",
                    "mixed",
                    "modern",
                    "modern",
                ],
            )
            for index, step in enumerate(steps):
                rejected = index in (4, 5)
                self.assertEqual(step["unknown_backend"], rejected)
                self.assertEqual(step["prior"], index in (0, 1, 4, 5, 6, 7))
                self.assertEqual(step["latest"], index in (8, 11))
                self.assertEqual(step["exit"], int(rejected))
                self.assertEqual(
                    step["calls"], 0 if rejected else (2 if index == 0 else 1)
                )
            self.assertEqual([t["pinned"] for t in trial["interrupted"]], [False, True])
            for t in trial["interrupted"]:
                self.assertTrue(t["interrupted"] and t["restored_with_prior"])
                self.assertEqual(
                    (t["first_exit"], t["exit"], t["executions"]), (1, 0, 1)
                )

    def test_long_command_takes_one_followup_on_the_current_package(self):
        from packaged_wait import ARMS, LONG_FAILURE

        data = read(REPORTS / "2026-12-26-package-long-wait.json")
        self.assertEqual(
            data["binaries"],
            [
                read(STABLE)["official"]["binaries"][0],
                read(REPORTS / "2026-12-26-stdlib-imports.json")["archive"][
                    "executable_sha256"
                ],
            ],
        )
        self.assertEqual(data["driver"], sha(HERE / "packaged_wait.py"))
        self.assertEqual(data["fixture"], sha(HERE / "archive_continuity.py"))
        self.assertEqual(data["failure"], LONG_FAILURE)
        expected = {(arm, i) for arm in ARMS for i in range(1, 6)}
        for row in data["rows"]:
            expected.remove((row["arm"], row["repetition"]))
            polls = 1 if row["arm"] == "0.6.0" else 2
            self.assertEqual(row["mode"], "failure_250ms")
            self.assertEqual(row["polls"], polls)
            self.assertEqual(row["requests"], polls + 2)
            self.assertEqual((row["writes"], row["exit"]), (1, 7))
            self.assertEqual("".join(row["output"]), "startedfinished")
            self.assertEqual(len(row["output"]), polls + 1)
            self.assertGreaterEqual(sum(row["between_requests_ms"]), 34000)
        self.assertFalse(expected)

    def test_default_command_observations(self):
        import json

        from packaged_wait import LONG_FAILURE

        data = read(REPORTS / "2026-12-26-peer-wait.json")
        self.assertEqual(
            data["clients"], read(REPORTS / "2026-12-26-service.json")["clients"]
        )
        self.assertEqual(data["command"], LONG_FAILURE)
        for file, digest in data["drivers"].items():
            self.assertEqual(sha(HERE / file), digest)
        expected = {(peer, n) for peer in data["clients"] for n in range(1, 6)}
        for row in data["rows"]:
            peer = row["peer"]
            expected.remove((peer, row["rep"]))
            self.assertEqual((row["cli_exit"], row["writes"]), (0, 1))
            action, result = row["requests"]
            self.assertEqual(
                action["tool"], "exec_command" if peer == "orch" else "bash"
            )
            self.assertGreaterEqual(result["ms"], 34000)
            output = result["output"]
            if peer == "orch":
                observation = json.loads(output)["result"]
                self.assertFalse(observation["alive"] or observation["truncated"])
                self.assertEqual(observation["exit_code"], 7)
                self.assertEqual(observation["stdout"], "startedfinished")
            elif peer == "pi":
                self.assertEqual(
                    output, "startedfinished\n\nCommand exited with code 7"
                )
            else:
                self.assertEqual(output, "startedfinished")
        self.assertFalse(expected)
