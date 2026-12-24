import unittest

from empty_suites import END, PREFIX, restore


class EmptySuites(unittest.TestCase):
    def test_restores_suffix_without_rewriting_other_text(self):
        first = "test α ... ok\n" + PREFIX + "4" + END
        view = {
            "stdout": first,
            "stderr": "test result: FAILED.",
            "exit_code": 0,
            "stdout_suffix": {"repeat_last_empty_suite_with_filtered_out": [0, 9, 0]},
        }
        output = restore(view)
        self.assertEqual(
            output["stdout"], first + "".join(PREFIX + n + END for n in "090")
        )
        self.assertEqual(view["stdout"], first)
        self.assertEqual(output["stderr"], view["stderr"])
        self.assertNotIn("stdout_suffix", output)

    def test_rejects_inexact_reports_or_counts(self):
        good = PREFIX + "12" + END
        for text, counts in [
            (good, [1, False]),
            (good, [1]),
            (good, [0, 2**32]),
            (good + "\n", [0, 0]),
            (good.replace("12", "012"), [0, 1]),
            (good.replace("0 failed", "1 failed"), [0, 0]),
        ]:
            with self.assertRaises(ValueError):
                restore(
                    {
                        "stdout": text,
                        "stdout_suffix": {
                            "repeat_last_empty_suite_with_filtered_out": counts
                        },
                    }
                )
