import json
import unittest

import page_choice as probe


def response(case, **kwargs):
    args = {"artifact_ref": probe.reference(case[0]), **kwargs}
    return {
        "status": "completed",
        "output": [
            {
                "type": "function_call",
                "name": "artifact_read",
                "arguments": json.dumps(args),
            }
        ],
    }


class ArtifactDecisionTests(unittest.TestCase):
    def test_only_page_description_changes(self):
        tools = [
            {
                "name": "artifact_read",
                "parameters": {"properties": {"max_bytes": {"description": probe.OLD}}},
            }
        ]
        for case in probe.CASES:
            a, b = [probe.build(case, arm, tools, "same") for arm in probe.ARMS]
            self.assertEqual(a["tools"], tools)
            self.assertEqual(json.dumps(a).replace(probe.OLD, probe.NEW), json.dumps(b))

    def test_default_covers_snapshot_and_invalid_offsets_fail(self):
        for case in probe.CASES[:4]:
            self.assertEqual(
                probe.classify(response(case), case), ("target", [0, None])
            )
            for args in [
                {"max_bytes": case[3]},
                {"offset": 1},
                {"offset": False},
                {"max_bytes": None},
                {"artifact_ref": "other"},
            ]:
                self.assertNotEqual(
                    probe.classify(response(case, **args), case)[0], "target"
                )
            many = response(case)
            many["output"] *= 2
            self.assertNotEqual(probe.classify(many, case)[0], "target")

    def test_range_cannot_be_satisfied_by_requesting_everything(self):
        for case in probe.CASES[4:]:
            start, count = probe.RANGES[case[0]]
            self.assertNotEqual(probe.classify(response(case), case)[0], "target")
            for n in [count - 1, count, count + 1]:
                data = response(case, offset=start, max_bytes=n)
                self.assertEqual(probe.classify(data, case)[0] == "target", n == count)

    def test_order_is_paired_and_balanced(self):
        rows = probe.probe.schedule(probe.CASES, probe.ARMS)
        self.assertEqual(len(set(map(tuple, rows))), 60)
        for a, b in zip(rows[::2], rows[1::2], strict=True):
            self.assertEqual(a[:2], b[:2])
            self.assertNotEqual(a[2], b[2])
