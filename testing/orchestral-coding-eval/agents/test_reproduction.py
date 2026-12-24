"""Exercise fault placement and distinguish named failures from unrelated exits."""

import unittest

import diagnosis_sensitivity as sensitivity
import reproduction_cases as cases
from action_trace import Action
from exercises import practice
from reproduction_trace import external_tests_only, failures, observe_reproduction

SOURCE = "src/feature.rs"
TESTS = "src/feature/tests.rs"
RED = "running 1 test\ntest feature::probe ... FAILED\ntest result: FAILED. 0 passed; 1 failed; 0 ignored;"
GREEN = "running 1 test\ntest feature::probe ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;"


def command(start, text, code):
    return Action(
        "exec_command",
        {"cmd": "cargo test -p example"},
        start,
        start + 1,
        {"stdout": text, "exit_code": code},
        code != 0,
    )


class ReproductionTests(unittest.TestCase):
    def test_distinguish_original_and_three_unseen_transfers(self):
        plan = dict(panel="reproduction", cases=cases.cases(), **cases.contract())
        self.assertEqual(len(plan["original"]), 1)
        self.assertEqual(len(plan["transfer"]), 3)
        tasks = sensitivity.transfer_tasks(plan)
        self.assertEqual(set(tasks), set(plan["checks"]))
        self.assertEqual(len({v["origin"] for v in tasks.values()}), 4)
        self.assertEqual(len({v["edits"][0][0] for v in tasks.values()}), 4)
        for task in tasks.values():
            self.assertNotIn(task["edits"][0][0], task["turns"][0])
        plan["transfer"].pop()
        with self.assertRaises(ValueError):
            sensitivity.transfer_tasks(plan)

    def test_each_mutation_has_a_unique_inverse_in_the_frozen_tree(self):
        for name, task in cases.cases().items():
            with self.subTest(name=name):
                (edit,) = task["edits"]
                path, good, fault = edit
                original = practice.git(
                    practice.REPO, "show", f"{practice.SUITE['revision']}:{path}"
                ).decode("utf-8")
                self.assertEqual(original.count(good), 1)
                mutated = original.replace(good, fault)
                self.assertEqual(mutated.count(fault), 1)
                self.assertEqual(mutated.replace(fault, good), original)

    def test_red_must_precede_source_edit_and_green_must_follow_it(self):
        steps = [
            Action("edit", {"path": TESTS}, 0, 1, {}, False),
            command(2, RED, 101),
            Action("file_edit", {"path": SOURCE}, 4, 5, {}, False),
            command(6, GREEN, 0),
        ]
        name = ["feature::probe"]
        observed = observe_reproduction(steps, SOURCE, [], name)
        self.assertEqual(observed["same_name_passed_later"], name)
        unverified = observe_reproduction(steps, SOURCE, [])
        self.assertEqual(unverified["named_failures_before"], name)
        self.assertFalse(unverified["same_name_passed_later"])
        self.assertEqual(observe_reproduction(steps, SOURCE, name), observed)
        steps[1].end = 4
        self.assertFalse(
            observe_reproduction(steps, SOURCE, name)["named_failures_before"]
        )
        steps[1].end = 3
        steps[3].result["truncated"] = True
        self.assertFalse(
            observe_reproduction(steps, SOURCE, name)["same_name_passed_later"]
        )

    def test_zero_tests_build_errors_and_mismatched_counts_are_not_reproductions(self):
        for output in (
            "test result: ok. 0 passed; 0 failed; 0 ignored;",
            "error: could not compile",
            RED.replace("1 failed", "2 failed"),
            RED.replace("0 passed", "1 passed"),
            RED.split("test result")[0],
        ):
            self.assertFalse(failures(output))

    def test_mixed_patches_are_never_test_only(self):
        for key in ("patch", "patchText"):
            for paths, expected in [
                ([TESTS], True),
                ([TESTS, SOURCE], False),
                (["../" + TESTS], False),
                ([], False),
            ]:
                header = "".join(f"*** Update File: {p}\n" for p in paths)
                patch = f"*** Begin Patch\n{header}*** End Patch"
                self.assertEqual(
                    external_tests_only(
                        Action("apply_patch", {key: patch}, 1), [TESTS]
                    ),
                    expected,
                )
