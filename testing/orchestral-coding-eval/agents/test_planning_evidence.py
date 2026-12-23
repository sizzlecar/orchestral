import unittest

from planning_evidence import evidence, output_trace, summarize


def request(index=1, status="completed", delivered=True, output=12, reasoning=3):
    return {
        "index": index,
        "status": status,
        "delivered": delivered,
        "calls": [],
        "current_prompt": True,
        "continuity": True,
        "usage": {
            "output_tokens": output,
            "output_tokens_details": {"reasoning_tokens": reasoning},
        },
    }


class PlanningEvidenceTests(unittest.TestCase):
    def test_only_visible_followup_and_unchanged_workspace_support_citations(self):
        first = {"answer": "first\nsecond\nthird"}
        second = {"answer": "one\n\ntwo"}
        packet = {"task": "D03", "turns": [first, second]}
        note = {
            "task": "D03",
            "core": "present",
            "core_lines": ["1"],
            "detail": "exact",
            "detail_lines": ["3"],
        }
        evidence(packet, note, True)
        for bad in (
            {"detail_lines": ["2"]},
            {"detail_lines": []},
            {"detail": "output_record"},
            {"core": "unclear_success_exit"},
        ):
            with self.assertRaises(ValueError):
                evidence(packet, {**note, **bad}, True)
        first["workspace_events"] = ["temporary change"]
        with self.assertRaises(ValueError):
            evidence(packet, note, True)
        del first["workspace_events"]
        second["answer"] = None
        with self.assertRaises(ValueError):
            evidence(packet, note, False)
        evidence(
            packet,
            dict(
                note,
                core="no_answer",
                detail="no_answer",
                core_lines=[],
                detail_lines=[],
            ),
            False,
        )

    def test_incomplete_at_limit_is_independent_of_later_delivery(self):
        first = request(status="incomplete", delivered=False, output=20)
        rows = output_trace([first, request(2)], 20, True)
        self.assertEqual([r["at_limit_incomplete"] for r in rows], [True, False])
        self.assertFalse(output_trace([first], 21, False)[0]["at_limit_incomplete"])
        self.assertFalse(output_trace([request()], 12, True)[0]["at_limit_incomplete"])
        for bad in (
            request(index=2),
            dict(request(), continuity=False),
            request(output=21),
            request(reasoning=13),
            request(delivered=False),
        ):
            with self.assertRaises(ValueError):
                output_trace([bad], 20, True)

    def test_failed_attempts_retained_and_duplicates_rejected(self):
        rows = []
        for n in range(1, 6):
            calls = [request(status="incomplete", delivered=False, output=20)]
            if n > 1:
                calls.append(request(2))
            rows.append(
                {
                    "order": ["D04", n, "orch"],
                    "delivered": n > 1,
                    "core": "present" if n > 1 else "no_answer",
                    "detail": "states_only" if n > 1 else "no_answer",
                    "calls": output_trace(calls, 20, n > 1),
                }
            )
        totals = summarize(rows, "D04", "orch")
        self.assertEqual(totals["delivered_after_incomplete_at_limit"], 4)
        self.assertEqual(totals["terminal_incomplete_at_limit"], 1)
        self.assertEqual(totals["detail"]["no_answer"], 1)
        with self.assertRaises(ValueError):
            summarize(rows[1:] + [rows[1]], "D04", "orch")
