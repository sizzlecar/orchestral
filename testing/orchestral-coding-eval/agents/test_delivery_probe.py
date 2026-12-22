import importlib.util
import json
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("use the Harbor virtualenv for the study driver")

from delivery_probe import position, with_prior


def exchange(key):
    return [
        {"type": "function_call", "call_id": key},
        {"type": "function_call_output", "call_id": key, "output": "完整输出"},
    ]


class DeliveryTests(unittest.TestCase):
    def test_position_does_not_change_evidence_or_role(self):
        messages = [{"role": "user", "content": "request"}, *exchange("a")]
        front = position(messages, "note", True)
        back = position(messages, "note", False)
        self.assertEqual(front[0], {"role": "system", "content": "note"})
        self.assertEqual(front[0], back[-1])
        self.assertEqual(front[1:], back[:-1])
        self.assertEqual(front[1:], messages)
        self.assertEqual(len(messages), 3)

    def test_keeps_contiguous_complete_pairs_before_the_prior_answer(self):
        current = ["first", "answer", "second", "observations"]
        a, b, c = (exchange(key) for key in ("a", "b", "c"))
        width = len(json.dumps(a, ensure_ascii=False).encode())
        self.assertEqual(
            with_prior(current, a + b + c, 2 * width),
            ["first", *b, *c, "answer", "second", "observations"],
        )
        with self.assertRaises(ValueError):
            with_prior(current, a, width - 1)
        self.assertEqual(current, ["first", "answer", "second", "observations"])

    def test_refuse_mismatched_or_partial_exchanges(self):
        a, b = exchange("a"), exchange("b")
        for bad in [[], a[:1], [a[0], b[1]], list(reversed(a))]:
            with self.assertRaises(ValueError):
                with_prior(["first", "answer"], bad)
