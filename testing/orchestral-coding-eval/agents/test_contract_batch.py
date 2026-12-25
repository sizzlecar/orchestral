"""Verify that contract evidence must actually reach the model as tool output."""

import unittest
from unittest.mock import patch

from boundary_repairs import project
from contract_batch import GUIDANCE, MARKERS, Observation, driver, tags


class ContractEvidence(unittest.TestCase):
    def setUp(self):
        for mapping in (driver.CASES, driver.CONTRACT, driver.EXTRA):
            changes = patch.dict(mapping)
            changes.start()
            self.addCleanup(changes.stop)
        driver.CASES["duration"] = project("duration")[0]
        self.metadata = tags()
        self.observer = object.__new__(Observation)

    def test_clauses_in_arguments_or_user_messages_do_not_count(self):
        text = MARKERS["tags"] + " def parse(text):"
        body = {
            "input": [
                {"role": "user", "content": text},
                {"type": "function_call", "arguments": text},
            ]
        }
        self.assertEqual(
            self.observer.observe(body), {"docs": [], "entry": [], "guidance": False}
        )

    def test_entry_and_docs_are_independent_and_task_specific(self):
        body = {
            "instructions": GUIDANCE,
            "input": [
                {"type": "function_call_output", "output": MARKERS["duration"]},
                {"type": "function_call_output", "output": "def parse(text):"},
            ],
        }
        self.assertEqual(
            self.observer.observe(body),
            {"docs": ["duration"], "entry": ["tags"], "guidance": True},
        )

    def test_vectors_reject_losing_original_case_or_normalizing_internal_space(self):
        files = driver.fixture("tags", True, True)
        self.assertEqual(self.metadata["vectors"], 9)
        for change in ("tag.lower()", "' '.join(tag.split())"):
            with self.subTest(change=change):
                altered = {
                    **files,
                    "logic.py": files["logic.py"].replace(
                        "result.append(tag)", f"result.append({change})"
                    ),
                }
                self.assertEqual(driver.behavior("tags", altered), [False, False])
