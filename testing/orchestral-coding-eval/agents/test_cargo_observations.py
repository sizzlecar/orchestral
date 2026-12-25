import unittest
from dataclasses import replace

from action_trace import Execution
from cargo_observations import durations

SAMPLE = Execution(
    command="cargo test -p sample",
    start=0,
    end=1,
    stdout="test result: FAILED. 0 passed; 1 failed; finished in 0.13s\n",
    stderr="    Finished `test` profile [unoptimized] target(s) in 1m 03s\n",
    exit_code=101,
    tool_error=True,
)


class TestCargoTimes(unittest.TestCase):
    def test_reproduction_and_multiple_suites(self):
        second = replace(
            SAMPLE,
            command=SAMPLE.command + " suite",
            stderr=SAMPLE.stderr.replace("1m 03s", "2.5s"),
            stdout=("test result: ok. 1 passed; 0 failed; finished in 0.004s\n" * 2),
            exit_code=0,
            tool_error=False,
        )
        c = durations([SAMPLE, second])
        self.assertEqual((c["build_ms"], c["suite_ms"]), (65500, 138))
        self.assertEqual((c["package"], c["package_suite_ms"]), (1, 130))

    def test_missing_and_indirect_times(self):
        c = durations(
            [
                replace(SAMPLE, complete_output=False),
                replace(SAMPLE, exit_code=None),
                replace(SAMPLE, stdout=SAMPLE.stdout + "test result: cut"),
                replace(SAMPLE, command=SAMPLE.command + " && cargo test"),
                replace(SAMPLE, command=SAMPLE.command + " | cat"),
            ]
        )
        self.assertEqual(dict(c), {"proposed": 4, "unmeasured": 4})
