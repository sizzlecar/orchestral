import unittest
from types import SimpleNamespace

from peer_continuity import (
    CHANGE,
    CONSTRAINT,
    VALUE,
    check_sessions,
    decide,
    order,
    summary_present,
)


class NativeContinuity(unittest.TestCase):
    def test_summarizer_only_copies_available_markers(self):
        state = SimpleNamespace(omit_value=False)
        row = {
            "bash": False,
            "rule": True,
            "value": False,
            "change": False,
            "other": False,
        }
        actions, summary = decide(state, row)
        self.assertFalse(actions)
        self.assertIn(CONSTRAINT, summary)
        self.assertNotIn(CHANGE, summary)
        self.assertNotIn(VALUE, summary)
        self.assertTrue(summary_present("opencode", summary))
        self.assertFalse(summary_present("orch", summary))
        self.assertIn(VALUE, decide(state, {**row, "value": True})[1])
        state.omit_value = True
        self.assertNotIn(VALUE, decide(state, {**row, "value": True})[1])

    def test_cannot_write_from_old_state_or_absent_result(self):
        row = {
            "bash": True,
            "rule": True,
            "value": True,
            "change": True,
            "other": False,
        }
        for peer in ("orch", "pi", "opencode"):
            for field in row.keys() - {"bash"}:
                state = SimpleNamespace(peer=peer, phase="resume", resumed=False)
                self.assertFalse(decide(state, {**row, field: not row[field]})[0])
                self.assertFalse(decide(state, row)[0])
            state = SimpleNamespace(peer=peer, phase="resume", resumed=False)
            self.assertEqual(len(decide(state, row)[0]), 1)
            self.assertFalse(decide(state, row)[0])

    def test_resume_must_change_only_the_intended_session(self):
        a = {
            "initial": True,
            "change": False,
            "other": False,
            "summary": True,
            "digest": "v1",
        }
        b = {
            "initial": False,
            "change": False,
            "other": True,
            "summary": False,
            "digest": "v2",
        }
        final = {"a": {**a, "change": True, "digest": "v3"}, "b": b}
        check_sessions({"a": a}, {"a": a, "b": b}, final)
        for changed in [{"b": {**b, "digest": "bad"}}, {"c": a}, {"a": a}]:
            with self.assertRaises(ValueError):
                check_sessions({"a": a}, {"a": a, "b": b}, {**final, **changed})

    def test_balanced_trials(self):
        trials = list(order(5))
        self.assertEqual(len(trials), 30)
        self.assertEqual(
            set(trials),
            {
                (i, peer, omit)
                for i in range(1, 6)
                for peer in ("pi", "opencode", "orch")
                for omit in (True, False)
            },
        )
