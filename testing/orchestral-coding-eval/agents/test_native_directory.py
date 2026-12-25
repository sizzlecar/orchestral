import copy
import importlib.util
import json
import unittest
from unittest.mock import patch

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

import native_directory as subject
from native_directory import cases


def sample(client, config, agent, *, additional):
    field = {"type": "string", "minLength": 1}
    if additional:
        field["description"] = "Use the exact path"
    elif client == "guidance":
        field.update(default=".", description="Omit for root")
    tools = [
        {
            "name": "exec_command",
            "parameters": {
                "properties": {"workdir": field, "session": {"type": "object"}}
            },
        }
    ]
    roots = {
        "additional": ["/additional"] if additional else [],
        "os": "macos",
        "primary": "/workspace",
    }
    content = (
        "test\n\n<environment_context>\n  <cwd>/workspace</cwd>\n  <workspace_roots>"
        + subject.probe.wire(roots).decode()
        + "</workspace_roots>\n</environment_context>"
    )
    return {
        "tools": tools,
        "input": [{"role": "system", "content": content}],
        "model": subject.probe.MODEL,
    }


class NativeDirectoryTests(unittest.TestCase):
    def test_contract_requires_only_the_expected_single_workspace_suffix(self):
        before = {
            k: sample("control", None, "orch", additional=k) for k in (True, False)
        }
        after = copy.deepcopy(before)
        after[False]["input"][0]["content"] += subject.CONTRACT
        subject.compare(before, after, contract=True)
        for key in before:
            changed = copy.deepcopy(after)
            changed[key]["tools"].clear()
            with self.assertRaises(ValueError):
                subject.compare(before, changed, contract=True)
        with self.assertRaises(ValueError):
            subject.compare(before, before, contract=True)

    def test_primary_instructions_leave_explicit_history_and_multiple_roots_intact(
        self,
    ):
        def capture(*args, **kwargs):
            template = sample(*args, **kwargs)
            system = template["input"][0]
            system["content"] = subject.MULTIPLE + " " + system["content"]
            return template

        with patch.object(subject, "capture", side_effect=capture):
            prompts = subject.requests(
                dict.fromkeys(cases.ARMS, "control"), None, primary=True
            )
        for name, *_, target in cases.CASES:
            control = prompts[name, "control"]
            candidate = prompts[name, "guidance"]
            expected = copy.deepcopy(control)
            if target != cases.history.OTHER:
                system = expected["input"][0]
                self.assertEqual(system["content"].count(subject.MULTIPLE), 1)
                system["content"] = system["content"].replace(
                    subject.MULTIPLE, subject.PRIMARY
                )
            self.assertEqual(candidate, expected)
        with self.assertRaises(ValueError):
            subject.primary_only({"input": [{"role": "system", "content": "custom"}]})

    def test_name_probe_keeps_command_and_checks_new_name_on_current_calls(self):
        with patch.object(subject, "capture", sample):
            bodies = subject.requests(
                dict.fromkeys(cases.ARMS, "control"), None, rename=True
            )
        for key in cases.BY_NAME:
            baseline, treatment = [bodies[key, k] for k in cases.ARMS]
            self.assertEqual(subject.command_name(treatment), "run_command")
            self.assertEqual(
                subject.probe.wire(treatment).replace(b"run_command", b"exec_command"),
                subject.probe.wire(baseline),
            )
        case = cases.FIRST[0]
        call = {
            "name": "exec_command",
            "type": "function_call",
            "arguments": json.dumps({"cmd": case[1]}),
        }
        proposal = {"output": [call], "status": "completed"}
        self.assertNotEqual(
            subject.classify(proposal, case, "run_command")[0], "omitted"
        )
        call["name"] = "run_command"
        self.assertEqual(subject.classify(proposal, case, "run_command")[0], "omitted")
        self.assertNotEqual(subject.classify(proposal, case)[0], "omitted")
        call["arguments"] = json.dumps({"cmd": case[1], "session": {"kind": "pipe"}})
        self.assertEqual(subject.classify(proposal, case, "run_command")[0], "invalid")

    def test_relative_experiment_changes_only_the_single_workspace_location(self):
        before = {
            multi: sample("control", None, "orch", additional=multi)
            for multi in (True, False)
        }
        after = copy.deepcopy(before)
        system = after[False]["input"][0]
        system["content"] = (
            system["content"]
            .replace(">/workspace<", ">.<")
            .replace('"/workspace"', '"."')
        )
        subject.compare(before, after, relative=True)
        subject.directory(after[False])["description"] = "unrelated change"
        with self.assertRaises(ValueError):
            subject.compare(before, after, relative=True)

    def test_preserve_all_existing_cases_with_current_schema(self):
        old_tools = [
            {
                "name": "exec_command",
                "parameters": {
                    "properties": {
                        "workdir": {"minLength": 1, "type": "string"},
                        "yield_time_ms": {"type": "integer"},
                    }
                },
            }
        ]
        with patch.object(subject, "capture", sample):
            prompts = subject.requests({arm: arm for arm in cases.ARMS}, None)
        for case in cases.CASES:
            reference = cases.request(case, "control", old_tools, "test")
            for arm in cases.ARMS:
                actual = prompts[case[0], arm]
                self.assertEqual(actual["input"], reference["input"])
                self.assertIn("session", actual["tools"][0]["parameters"]["properties"])
                self.assertEqual(
                    "default" in subject.directory(actual),
                    arm == "guidance" and case[0] != "secondary",
                )

    def test_reject_other_differences(self):
        def bundle(arm):
            return {m: sample(arm, None, "orch", additional=m) for m in (False, True)}

        before = bundle("control")
        after = bundle("guidance")
        subject.compare(before, after)
        for multiple in (False, True):
            corrupted = copy.deepcopy(after)
            corrupted[multiple]["model"] = "different"
            with self.assertRaises(ValueError):
                subject.compare(before, corrupted)

    def test_do_not_credit_changed_directory_or_background_request(self):
        case = cases.BY_NAME["status"]

        def choose(**params):
            action = {
                "type": "function_call",
                "name": "exec_command",
                "arguments": json.dumps(dict(cmd=case[1], **params)),
            }
            return subject.classify({"status": "completed", "output": [action]}, case)[
                0
            ]

        self.assertEqual(choose(), "omitted")
        self.assertEqual(choose(workdir="."), "explicit")
        self.assertEqual(choose(workdir=cases.ROOT[:-1]), "wrong_directory")
        self.assertEqual(choose(yield_time_ms=50), "other_launch_options")
        self.assertEqual(choose(session={"kind": "pipe"}), "invalid")
