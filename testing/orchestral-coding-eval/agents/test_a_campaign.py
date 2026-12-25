import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import a_campaign
from a_campaign import CLIENTS, MODEL, design, run, sha


class ACampaignTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.runner = self.root / "runner"
        self.runner.write_bytes(b"program")
        self.current = self.root / "new.json"
        self.old = self.root / "old.json"
        self.opts = {
            "tools": dict.fromkeys(CLIENTS, str(self.runner)),
            "identities": {arm: {"sha256": sha(self.runner)} for arm in CLIENTS},
            "limits": [12, 2048],
            "cap": 2,
            "model": MODEL,
        }
        self.current.write_text(json.dumps(self.opts))
        exe = self.root / "before"
        exe.write_bytes(b"old")
        self.opts["tools"]["orch"] = str(exe)
        self.opts["identities"]["orch"] = {"sha256": sha(exe)}
        self.old.write_text(json.dumps(self.opts))

    def test_selected_repair_diagnostics_are_separate_from_stage_and_fail_closed(self):
        from a_receipts import worker_assignment

        options = {"selected_repairs": self.runner, "task_workers": 3}
        plan = design(self.runner, self.current, self.old, **options)
        self.assertEqual(plan["scope"], a_campaign.SELECTED_SCOPE)
        self.assertEqual(
            (len(plan["order"]), plan["turns"], plan["max_requests"]), (12, 16, 192)
        )
        self.assertEqual({entry[1] for entry in plan["order"]}, {1})
        self.assertEqual(list(worker_assignment(plan).values()), [0, 1, 2])
        for altered in (
            {"order": plan["order"][1:]},
            {"wall_seconds": 1801},
            {"max_requests": 193},
            {"tasks": plan["tasks"][::-1]},
            {"usd_cap": 5},
            {"clients": {"orch": {}}},
        ):
            with self.assertRaises(ValueError):
                worker_assignment({**plan, **altered})
        for altered in ({"launch": True}, {"task_workers": 1}):
            with self.assertRaises(ValueError):
                design(self.runner, self.current, self.old, **{**options, **altered})
        with self.assertRaises(ValueError):
            design(self.runner, self.current, None, **options)

    def test_selected_repairs_launch_exactly_one_repetition_per_task(self):
        plan = design(
            self.runner, self.current, self.old, selected_repairs=True, task_workers=3
        )
        self.assertNotIn("precondition", plan)
        record = self.root / "plan"
        record.write_text(json.dumps(plan))
        args = SimpleNamespace(
            runner=self.runner,
            settings=self.current,
            baseline=self.old,
            launch=False,
            selected_repairs=True,
            task_workers=3,
            live=record,
            repo=self.root,
            output=self.root / "jobs",
        )
        with (
            patch("a_campaign.subprocess.check_output", return_value=plan["suite"]),
            patch("a_campaign.check_upstream"),
            patch(
                "a_campaign.subprocess.run", return_value=SimpleNamespace(returncode=0)
            ) as launch,
            self.assertRaises(SystemExit) as done,
        ):
            run(args)
        self.assertEqual(done.exception.code, 0)
        cmd = launch.call_args.args[0]
        self.assertEqual(cmd[cmd.index("--repetitions") + 1], "1")
        self.assertEqual(
            [cmd[i + 1] for i, v in enumerate(cmd) if v == "--task"],
            list(a_campaign.SELECTED_TASKS),
        )

    def test_development_and_stage_use_separate_fixed_schedules(self):
        plan = design(self.runner, self.current, self.old)
        self.assertEqual(
            plan["native_step_limits"],
            {"baseline": 12, "orch": 12, "pi": None, "opencode": 12},
        )
        self.assertEqual(
            (len(plan["order"]), plan["turns"], plan["max_requests"]), (80, 100, 1200)
        )
        starts = [arm for _, _, arm in plan["order"][::4]]
        self.assertEqual(
            {arm: starts.count(arm) for arm in set(starts)},
            dict.fromkeys(plan["clients"], 5),
        )
        self.current.write_text(json.dumps(dict(self.opts, cap=5)))
        full = design(self.runner, self.current, None)
        self.assertEqual(
            (len(full["order"]), full["turns"], full["max_requests"]), (300, 330, 3960)
        )
        self.assertEqual(full["wall_seconds"], 36 * 3600)

    def test_parallel_repair_requires_the_isolated_catalog_and_pinned_clients(self):
        from a_receipts import worker_assignment

        catalog = a_campaign.HERE.parent / "development/verify-repair.json"
        self.assertEqual(sha(catalog), a_campaign.VERIFY_CATALOG)
        tasks = json.loads(catalog.read_text())["tasks"]
        self.assertEqual(
            tasks[0], json.loads(a_campaign.CATALOG.read_text())["tasks"][3]
        )
        paths = {t["mutations"][0]["path"] for t in tasks[1:]}
        self.assertEqual(len(paths), 3)
        for other in [a_campaign.CATALOG, *catalog.parent.glob("*.json")]:
            if other != catalog:
                self.assertTrue(
                    paths.isdisjoint(
                        m["path"]
                        for task in json.loads(other.read_text())["tasks"]
                        for m in task["mutations"]
                    )
                )
        with self.assertRaisesRegex(ValueError, "wrong catalog"):
            design(self.runner, self.current, self.old, verify_repair=True)
        with (
            patch.object(a_campaign, "CATALOG", catalog),
            patch.object(a_campaign, "SUITE", a_campaign.SUITES[sha(catalog)]),
        ):
            with self.assertRaisesRegex(ValueError, "separate"):
                design(self.runner, self.current, None, verify_repair=True)
            serial = design(self.runner, self.current, self.old, verify_repair=True)
            for n in (2, 4):
                plan = design(
                    self.runner,
                    self.current,
                    self.old,
                    verify_repair=True,
                    task_workers=n,
                )
                self.assertEqual({k: plan[k] for k in serial}, serial)
                self.assertEqual(len(set(map(tuple, plan["order"]))), 80)
                self.assertEqual(plan["max_requests"], 960)
                self.assertEqual(
                    list(worker_assignment(plan).values()), [i % n for i in range(4)]
                )
                for broken in (
                    {"catalog": "other"},
                    {"clients": {"orch": {}}},
                    {"scope": "unregistered"},
                ):
                    with self.assertRaisesRegex(ValueError, "worker assignment"):
                        worker_assignment({**plan, **broken})

    def test_repair_behavior_catalog_is_isolated_from_both_stage_and_prior_probes(self):
        alternate = a_campaign.HERE.parent / "development/behavior-repair.json"
        self.assertEqual(sha(alternate), a_campaign.BEHAVIOR_CATALOG)
        with self.assertRaisesRegex(ValueError, "wrong catalog"):
            design(self.runner, self.current, self.old, behavior_repair=True)
        tasks = json.loads(alternate.read_text())["tasks"]
        self.assertEqual(
            tasks[0], json.loads(a_campaign.CATALOG.read_text())["tasks"][3]
        )
        transfer_paths = {m["path"] for t in tasks[1:] for m in t["mutations"]}
        self.assertEqual(len(transfer_paths), 3)
        self.assertEqual(
            len(
                {
                    (t["checks"][0]["package"], t["checks"][0]["target"])
                    for t in tasks[1:]
                }
            ),
            3,
        )
        for other in [a_campaign.CATALOG, *alternate.parent.glob("*.json")]:
            if other != alternate:
                previous = json.loads(other.read_text())["tasks"]
                self.assertTrue(
                    {t["id"] for t in tasks[1:]}.isdisjoint(t["id"] for t in previous)
                )
                self.assertTrue(
                    transfer_paths.isdisjoint(
                        m["path"] for t in previous for m in t["mutations"]
                    )
                )
        with (
            patch.object(a_campaign, "CATALOG", alternate),
            patch.object(a_campaign, "SUITE", a_campaign.SUITES[sha(alternate)]),
        ):
            with self.assertRaisesRegex(ValueError, "separate"):
                design(self.runner, self.current, None, behavior_repair=True)
            plan = design(self.runner, self.current, self.old, behavior_repair=True)
            self.assertEqual(plan["transfer"], [t["id"] for t in tasks[1:]])
            self.assertEqual(
                (
                    len(set(map(tuple, plan["order"]))),
                    plan["max_requests"],
                    plan["usd_cap"],
                    plan["wall_seconds"],
                ),
                (80, 960, 2, 14400),
            )

    def test_locations_cannot_replace_the_official_stage_or_reuse_its_catalog(self):
        alternate = a_campaign.HERE.parent / "development/search-locations.json"
        with self.assertRaisesRegex(ValueError, "wrong catalog"):
            design(self.runner, self.current, self.old, locations=True)
        digest = sha(alternate)
        self.assertEqual(digest, a_campaign.LOCATION_CATALOG)
        stage = json.loads(a_campaign.CATALOG.read_text())["tasks"]
        faults = json.loads(alternate.read_text())["tasks"]
        self.assertEqual([faults[0], faults[3]], [stage[3], stage[6]])
        self.assertTrue(
            {t["id"] for t in faults[1:3]}.isdisjoint({t["id"] for t in stage})
        )
        with (
            patch.object(a_campaign, "CATALOG", alternate),
            patch.object(a_campaign, "SUITE", a_campaign.SUITES[digest]),
        ):
            with self.assertRaisesRegex(ValueError, "wrong catalog"):
                design(self.runner, self.current, None)
            with self.assertRaisesRegex(ValueError, "separate"):
                design(self.runner, self.current, None, locations=True)
            plan = design(self.runner, self.current, self.old, locations=True)
            self.assertEqual(plan["transfer"], [x["id"] for x in faults[1:3]])
            self.assertEqual((len(plan["order"]), plan["max_requests"]), (80, 960))
            self.assertEqual(len(set(map(tuple, plan["order"]))), 80)

    def test_exit_comparison_requires_original_and_three_separate_transfer_faults(self):
        alternate = a_campaign.HERE.parent / "development/exit-policy.json"
        self.assertEqual(sha(alternate), a_campaign.EXIT_CATALOG)
        with self.assertRaisesRegex(ValueError, "wrong catalog"):
            design(self.runner, self.current, self.old, exit_policy=True)
        previous = {
            t["id"]: t
            for catalog in [
                a_campaign.CATALOG,
                alternate.with_name("search-locations.json"),
            ]
            for t in json.loads(catalog.read_text())["tasks"]
        }
        tasks = json.loads(alternate.read_text())["tasks"]
        self.assertEqual(tasks[0], previous["patch-final-newline"])
        self.assertTrue({t["id"] for t in tasks[1:]}.isdisjoint(previous))
        self.assertEqual(len({t["checks"][0]["package"] for t in tasks[1:]}), 3)
        with (
            patch.object(a_campaign, "CATALOG", alternate),
            patch.object(a_campaign, "SUITE", a_campaign.SUITES[sha(alternate)]),
        ):
            for extra in ({"launch": True}, {"locations": True}):
                with self.assertRaises(ValueError):
                    design(
                        self.runner, self.current, self.old, exit_policy=True, **extra
                    )
            with self.assertRaises(ValueError):
                design(self.runner, self.current, None, exit_policy=True)
            with self.assertRaises(ValueError):
                design(self.runner, self.current, None)
            plan = design(self.runner, self.current, self.old, exit_policy=True)
            self.assertEqual(plan["transfer"], [t["id"] for t in tasks[1:]])
            self.assertEqual(
                (len(set(map(tuple, plan["order"]))), plan["max_requests"]), (80, 960)
            )
            self.assertEqual(plan["cost_ratio_max"], 0.9)

    def test_last_step_uses_one_original_and_three_distinct_regressions(self):
        self.assert_repair_controls(
            "last-step", a_campaign.LAST_STEP_CATALOG, last_step=True
        )

    def test_silent_output_uses_the_original_and_three_distinct_regressions(self):
        self.assert_repair_controls(
            "silent-output", a_campaign.SILENT_CATALOG, silent_output=True
        )

    def test_foreground_transfer_binds_original_conditions_and_fresh_tasks(self):
        path = a_campaign.HERE.parent / "development/foreground-transfer.json"
        self.assertEqual(sha(path), a_campaign.FOREGROUND_CATALOG)
        tasks = json.loads(path.read_text())["tasks"]
        prior = [
            task
            for catalog in [a_campaign.CATALOG, *path.parent.glob("*.json")]
            if catalog != path
            for task in json.loads(catalog.read_text())["tasks"]
        ]
        self.assertEqual(len({t["checks"][0]["package"] for t in tasks}), 5)
        self.assertFalse({t["id"] for t in prior}.intersection(t["id"] for t in tasks))
        self.assertTrue(
            {m["path"] for t in prior for m in t["mutations"]}.isdisjoint(
                m["path"] for t in tasks for m in t["mutations"]
            )
        )
        with self.assertRaisesRegex(ValueError, "wrong catalog"):
            design(self.runner, self.current, self.old, foreground_transfer=True)
        with (
            patch.object(a_campaign, "CATALOG", path),
            patch.object(a_campaign, "SUITE", a_campaign.SUITES[sha(path)]),
        ):
            with self.assertRaisesRegex(ValueError, "match the original"):
                design(self.runner, self.current, self.old, foreground_transfer=True)
            with self.assertRaisesRegex(ValueError, "separate development"):
                design(self.runner, self.current, None, foreground_transfer=True)
            with self.assertRaisesRegex(ValueError, "separate development"):
                design(
                    self.runner,
                    self.current,
                    self.old,
                    foreground_transfer=True,
                    launch=True,
                )

    def test_resume_uses_two_turns_in_all_four_distinct_components(self):
        self.assert_repair_controls(
            "resume-transport", a_campaign.RESUME_CATALOG, resume_transport=True
        )

    def assert_repair_controls(self, catalog, expected, **flags):
        alternate = a_campaign.HERE.parent / "development" / (catalog + ".json")
        self.assertEqual(sha(alternate), expected)
        previous = {
            t["id"]: t
            for path in [a_campaign.CATALOG, *alternate.parent.glob("*.json")]
            if path != alternate
            for t in json.loads(path.read_text())["tasks"]
        }
        original, *new = json.loads(alternate.read_text())["tasks"]
        self.assertEqual(previous[original["id"]], original)
        self.assertFalse(set(previous).intersection(t["id"] for t in new))
        self.assertEqual(len({t["checks"][0]["package"] for t in new}), 3)
        self.assertTrue(
            {m["path"] for t in new for m in t["mutations"]}.isdisjoint(
                m["path"] for t in previous.values() for m in t["mutations"]
            )
        )
        with self.assertRaisesRegex(ValueError, "wrong catalog"):
            design(self.runner, self.current, self.old, **flags)
        with (
            patch.object(a_campaign, "CATALOG", alternate),
            patch.object(a_campaign, "SUITE", a_campaign.SUITES[sha(alternate)]),
        ):
            with self.assertRaises(ValueError):
                design(self.runner, self.current, None, **flags)
            with self.assertRaises(ValueError):
                design(
                    self.runner,
                    self.current,
                    self.old,
                    pending_exit=True,
                    **flags,
                )
            plan = design(self.runner, self.current, self.old, **flags)
            self.assertEqual(plan["original"], [original["id"]])
            self.assertEqual(plan["transfer"], [t["id"] for t in new])
            two_turns = flags.get("resume_transport", False)
            self.assertTrue(
                all(t["inspect_first"] is two_turns for t in [original, *new])
            )
            self.assertEqual(plan["turns"], 160 if two_turns else 80)
            self.assertEqual(
                (len(set(map(tuple, plan["order"]))), plan["max_requests"]),
                (80, 1920 if two_turns else 960),
            )
            self.assertEqual(
                plan["native_step_limits"]["baseline"],
                plan["native_step_limits"]["orch"],
            )

    def test_pending_exit_uses_two_originals_and_three_new_packages(self):
        alternate = a_campaign.HERE.parent / "development/pending-exit.json"
        prior = {
            t["id"]: t
            for path in [a_campaign.CATALOG, *alternate.parent.glob("*.json")]
            if path != alternate
            for t in json.loads(path.read_text())["tasks"]
        }
        tasks = json.loads(alternate.read_text())["tasks"]
        for t in tasks[:2]:
            self.assertEqual(t, prior[t["id"]])
        self.assertFalse(set(prior).intersection(t["id"] for t in tasks[2:]))
        self.assertEqual(len({t["checks"][0]["package"] for t in tasks[2:]}), 3)
        with self.assertRaises(ValueError):
            design(self.runner, self.current, self.old, pending_exit=True)
        with (
            patch.object(a_campaign, "CATALOG", alternate),
            patch.object(a_campaign, "SUITE", a_campaign.SUITES[sha(alternate)]),
        ):
            with self.assertRaises(ValueError):
                design(self.runner, self.current, None, pending_exit=True)
            with self.assertRaises(ValueError):
                design(
                    self.runner, self.current, self.old, pending_exit=True, launch=True
                )
            panel = design(self.runner, self.current, self.old, pending_exit=True)
            self.assertEqual(panel["original"], panel["tasks"][:2])
            self.assertEqual(panel["transfer"], panel["tasks"][2:])
            self.assertEqual(
                (len(set(map(tuple, panel["order"]))), panel["max_requests"]),
                (100, 1200),
            )

    def test_no_calls_after_drift_or_on_reusing_a_ledger(self):
        plan = design(self.runner, self.current, self.old)
        live = self.root / "registration"
        live.write_text(json.dumps(plan))
        args = SimpleNamespace(
            runner=self.runner,
            settings=self.current,
            baseline=self.old,
            launch=False,
            live=live,
            output=self.root / "study",
        )
        with patch("a_campaign.subprocess.run") as launch:
            (self.root / "ledger.jsonl").touch()
            with self.assertRaisesRegex(ValueError, "ledger"):
                run(args)
            self.runner.write_bytes(b"different")
            with self.assertRaisesRegex(ValueError, "binary"):
                run(args)
            launch.assert_not_called()

    def test_parallel_stage_pins_whole_tasks_without_changing_the_rotation(self):
        with self.assertRaisesRegex(ValueError, "serial schedule"):
            design(self.runner, self.current, self.old, task_workers=2)
        self.current.write_text(json.dumps(dict(self.opts, cap=5)))
        serial = design(self.runner, self.current, None)
        for n in (True, 0, 5):
            with self.assertRaisesRegex(ValueError, "worker count"):
                design(self.runner, self.current, None, task_workers=n)
        for n in (2, 3, 4):
            plan = design(self.runner, self.current, None, task_workers=n)
            self.assertEqual(
                plan["worker_tasks"], [plan["tasks"][i::n] for i in range(n)]
            )
            self.assertEqual({k: plan[k] for k in serial}, serial)
        registration = self.root / "registered"
        registration.write_text(json.dumps(plan))
        args = SimpleNamespace(
            runner=self.runner,
            settings=self.current,
            baseline=None,
            launch=False,
            live=registration,
            repo=self.root,
            output=self.root / "study",
            task_workers=2,
        )
        with (
            patch("a_campaign.subprocess.check_output", return_value=plan["suite"]),
            patch("a_campaign.check_upstream") as probe,
            patch(
                "a_campaign.subprocess.run", return_value=SimpleNamespace(returncode=0)
            ) as launch,
        ):
            with self.assertRaisesRegex(ValueError, "preregistration"):
                run(args)
            launch.assert_not_called()
            probe.assert_not_called()
            args.task_workers = 4
            probe.side_effect = TimeoutError
            with self.assertRaises(TimeoutError):
                run(args)
            launch.assert_not_called()
            self.assertFalse(args.output.exists())
            probe.side_effect = None
            with self.assertRaises(SystemExit):
                run(args)
            command = launch.call_args.args[0]
            self.assertEqual(command[command.index("--task-workers") + 1], "4")

    def test_launch_carries_registration_limit_to_every_invocation(self):
        plan = design(self.runner, self.current, self.old)
        registration = self.root / "registration"
        registration.write_text(json.dumps(plan))
        output = self.root / "study"
        args = SimpleNamespace(
            runner=self.runner,
            settings=self.current,
            baseline=self.old,
            launch=False,
            live=registration,
            repo=self.root,
            output=output,
        )
        with (
            patch(
                "a_campaign.subprocess.check_output", return_value=plan["suite"] + "\n"
            ) as suite_check,
            patch("a_campaign.check_upstream"),
            patch(
                "a_campaign.subprocess.run", return_value=SimpleNamespace(returncode=0)
            ) as launch,
            self.assertRaises(SystemExit) as done,
        ):
            run(args)
        self.assertEqual(done.exception.code, 0)
        suite_check.assert_called_once()
        launch.assert_called_once()
        for arm in plan["clients"]:
            config = json.loads((output / (arm + ".json")).read_text())
            self.assertEqual(config["requests_per_turn"], plan["limits"][1])

    def test_changed_embedded_suite_stops_both_registration_and_execution(self):
        record = self.root / "registration"
        record.write_text(json.dumps(design(self.runner, self.current, self.old)))
        for live in (None, record):
            args = SimpleNamespace(
                runner=self.runner,
                settings=self.current,
                baseline=self.old,
                launch=False,
                live=live,
                repo=self.root,
                output=self.root / "trial",
            )
            with (
                patch(
                    "a_campaign.subprocess.check_output", return_value="0" * 64 + "\n"
                ),
                patch("a_campaign.subprocess.run") as launch,
            ):
                with self.assertRaisesRegex(ValueError, "embedded suite"):
                    run(args)
                launch.assert_not_called()
                self.assertFalse(args.output.exists())

    def test_foreground_launch_is_a_separate_preregistered_rotation(self):
        plan = design(self.runner, self.current, self.old, launch=True)
        self.assertEqual(
            (len(plan["order"]), plan["turns"], plan["max_requests"]), (80, 80, 960)
        )
        first = design(self.runner, self.current, self.old)
        self.assertEqual(
            set(plan["tasks"]) & set(first["tasks"]), {"patch-final-newline"}
        )
        self.assertEqual(plan["cost_ratio_max"], 0.9)
        self.assertEqual(plan["p50_ratio_max"], 1.05)
        self.assertIn("cost", plan["primary"])
        self.assertEqual(plan["usd_cap"], first["usd_cap"])
        with self.assertRaisesRegex(ValueError, "baseline"):
            design(self.runner, self.current, None, launch=True)

    def test_no_separate_budget_for_the_old_client(self):
        self.opts["cap"] = 5
        self.old.write_text(json.dumps(self.opts))
        with self.assertRaisesRegex(ValueError, "ledger"):
            design(self.runner, self.current, self.old)
