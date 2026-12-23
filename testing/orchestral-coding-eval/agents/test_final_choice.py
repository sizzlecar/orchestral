import unittest

from final_choice import LAST, NAMES, ORDER, prompt, scrub


class LastStep(unittest.TestCase):
    def test_only_final_policy_differs(self):
        for case in NAMES:
            args = (
                [{"role": "user", "content": "sample"}],
                [{"type": "function", "name": "example"}],
                "native",
            )
            base = prompt(case, "control", *args)
            final = prompt(case, "final", *args)
            self.assertEqual(final.pop("tool_choice"), "none")
            self.assertEqual(final["input"].pop(), {"role": "system", "content": LAST})
            self.assertEqual(final, base)
        self.assertEqual(len(ORDER), 40)
        self.assertEqual(len(set(ORDER)), 40)

    def test_substitute_known_root_only_and_reject_private_data(self):
        root = "/private/sandbox/sample-workspace"
        self.assertEqual(scrub([root + "/pkg"], root), ["/workspace/pkg"])
        for data in (
            "/private/other",
            "/Users/other",
            "api_key=abc",
            "https://example.test/",
        ):
            with self.assertRaises(ValueError):
                scrub([root, data], root)
