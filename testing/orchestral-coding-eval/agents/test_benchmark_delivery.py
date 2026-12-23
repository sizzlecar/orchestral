import unittest

from action_trace import Action
from benchmark_delivery import benchmark
from window_expectations import example, mistakes


def request(expected, *, failed=False, line=3, change=False):
    values = "[0,1,1,-2]" if not change else "[0,1,-2,1]"
    command = (
        "python3 - <<'PY'\n"
        f"events = {values}\n"
        "windows = [(-2,1), (1,2), (4,1)]\n"
        f"assert run(events, windows) == reference(events, windows) == {expected}\nPY"
    )
    trace = f'File "<stdin>", line {line}, in <module>\nAssertionError\n'
    result = {"exit_code": int(failed), "stdout": "", "stderr": trace if failed else ""}
    return (
        "other",
        {"estimated_usd": 0.1, "usage": {"output_tokens": 7}},
        [Action("exec_command", {"cmd": command}, 1, 1, result, False)],
    )


class DeliveryChecks(unittest.TestCase):
    def test_separate_delivered_benchmark_from_one_off_measurement(self):
        files = {"workload.py": {"text": "pass\n"}}
        self.assertEqual(benchmark(files, "ran once"), (None, None))
        snippet = "```python\nprint(1)\n```"
        self.assertEqual(benchmark(files, snippet), ("answer", "print(1)\n"))
        files["other.py"] = {"text": "print(2)\n"}
        self.assertEqual(benchmark(files, "done"), ("other.py", "print(2)\n"))
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            benchmark(files, snippet)

    def test_literal_recount_preserves_duplicates_and_excludes_upper_bound(self):
        first = request([4, 2, 0], failed=True)
        fixed = request([2, 2, 0])
        (obs,) = mistakes([first, fixed])
        self.assertEqual(obs["changed_counts"], [[0, 4, 2]])
        self.assertEqual(obs["corrected"]["request"], 2)
        self.assertEqual(obs["intervening_edit_tools"], 0)

    def test_requires_trace_and_same_inputs_followed_by_success(self):
        first = request([4, 2, 0], failed=True)
        fixed = request([2, 2, 0])
        for rows in (
            [first],
            [first, request([2, 2, 0], change=True)],
            [request([2, 2, 0], failed=True), fixed],
            [request([4, 2, 0], failed=True, line=2), fixed],
            [first, request([2, 2, 0], failed=True)],
        ):
            with self.assertRaises(ValueError):
                list(mistakes(rows))

    def test_rejects_dynamic_inputs_without_evaluating_them(self):
        cmd = request([4, 2, 0])[2][0].args["cmd"]
        with self.assertRaises(ValueError):
            example(cmd.replace("-2]", "unknown()]"))
        self.assertIsNone(example(cmd + "\nexit 0"))
