import unittest
from types import SimpleNamespace

from repair_evidence_cases import CASES, register
from repair_evidence_review import evidence


def result(tool, **data):
    return SimpleNamespace(tool=tool, result=data)


class RepairEvidence(unittest.TestCase):
    def test_registration_rejects_collisions(self):
        cases = {}
        register(cases)
        self.assertEqual(cases, CASES)
        with self.assertRaises(ValueError):
            register({"assignment": None})

    def test_observation_requires_the_body_and_caller_not_only_the_name(self):
        case = "assignment"
        _, source, signature, broken, *_ = CASES[case]
        first = [
            result("file_read", content=signature + " { " + broken + " }"),
            result("text_search", matches=[{"preview": source.splitlines()[0]}]),
            result("exec_command", stderr=source),
            result("file_edit", output=source),
        ]
        subsequent = result("read", content=[{"type": "text", "text": source}])
        self.assertEqual(
            evidence([(1, first), (2, [subsequent])], case),
            {"caller": 1, "definition": 2, "later_full_read": None},
        )

    def test_a_parallel_read_is_not_a_reread(self):
        case = "inventory"
        source = CASES[case][1]
        search = result("text_search", matches=[{"rows": [[1, 3, 2, 4, source]]}])
        read = result("file_read", content=source)
        self.assertEqual(evidence([(1, [search, read])], case)["later_full_read"], None)
        self.assertEqual(
            evidence([(1, [search]), (2, [read])], case)["later_full_read"], 2
        )
        self.assertEqual(
            evidence([(1, [result("bash", output=source)])], case)["definition"], 1
        )
