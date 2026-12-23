import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from meter import digest, quoted_argument
from resume_evidence import message_evidence

PROMPTS = ["Keep the original text.", 'Add "status" to the view.']


def request(messages, size=100):
    return {
        "user_digests": list(map(digest, messages)),
        "tool_bytes": size,
        "calls": [],
        "continuity": True,
        "current_prompt": True,
    }


class ResumeEvidenceTests(unittest.TestCase):
    def test_middle_summary_is_counted_without_claiming_verbatim_history(self):
        auxiliary = request(["Shorten the prior exchange."], 2)
        auxiliary["continuity"] = False
        counts = message_evidence(
            "orch", PROMPTS, [request(PROMPTS), auxiliary, request(PROMPTS)]
        )
        self.assertEqual(counts["second_turn_requests"], 3)
        self.assertEqual(counts["both_in_request"], 2)
        self.assertEqual(counts["both_with_tool_definitions"], 2)
        self.assertEqual(counts["no_definitions_or_calls"], 1)
        self.assertEqual(counts["both_in_first_request"], 1)
        self.assertEqual(counts["both_in_last_request"], 1)

    def test_late_reappearance_does_not_repair_missing_first_prompt(self):
        rows = [request(PROMPTS[1:]), request(PROMPTS)]
        counts = message_evidence("pi", PROMPTS, rows)
        self.assertEqual(counts["both_in_first_request"], 0)
        self.assertEqual(counts["both_in_last_request"], 1)
        self.assertEqual(counts["with_tool_definitions"], 2)
        self.assertEqual(counts["both_with_tool_definitions"], 1)

    def test_only_opencode_accepts_known_argv_quoting(self):
        rows = [request([quoted_argument(p) for p in PROMPTS])]
        for arm in ["opencode", "pi", "orch"]:
            self.assertEqual(
                message_evidence(arm, PROMPTS, rows)["both_in_first_request"],
                int(arm == "opencode"),
            )

    def test_missing_or_ambiguous_evidence_cannot_pass(self):
        for prompts, rows in (
            (PROMPTS, []),
            (PROMPTS[:1], [request(PROMPTS)]),
            (["same", "same"], [request(["same"])]),
        ):
            with self.assertRaises(ValueError):
                message_evidence("orch", prompts, rows)
