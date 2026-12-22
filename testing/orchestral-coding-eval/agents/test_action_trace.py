import unittest

from action_trace import decode, executions, verification_evidence
from repair_review import summarize


def exchange(*calls, turn="second"):
    return {
        "run_id": turn,
        "payload": {
            "type": "tool_exchange_committed",
            "assistant": {
                "content": [
                    {
                        "type": "tool_call",
                        "name": name,
                        "arguments": args,
                        "call_id": key,
                    }
                    for key, name, args, result in calls
                ]
            },
            "tool": {
                "content": [
                    {
                        "type": "tool_result",
                        "result": result,
                        "is_error": False,
                        "call_id": key,
                    }
                    for key, name, args, result in reversed(calls)
                ]
            },
        },
    }


def user(run):
    return {"run_id": run, "payload": {"type": "run_input_committed"}}


EDIT = ("a", "file_edit", {"path": "src/lib.rs"}, {"changed_files": 1})
COMMAND = (
    "b",
    "exec_command",
    {"cmd": "cargo test -p parser"},
    {"alive": True, "session_id": 1, "stdout": "test pars"},
)
EXIT = (
    "c",
    "write_stdin",
    {"session_id": 1},
    {
        "exit_code": 0,
        "stdout": "e ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n",
    },
)
OK = "test parse ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n"


def analyze(arm, rows, turn=1):
    return verification_evidence(decode(arm, rows, turn), {"parse"})


class TraceTests(unittest.TestCase):
    def test_initial_check_cannot_substitute_for_final_turn_evidence(self):
        initial = analyze(
            "orch", [user("second"), exchange(EDIT), exchange(COMMAND), exchange(EXIT)]
        )
        self.assertTrue(initial["direct_target_pass"])
        no_check = analyze("orch", [user("second"), exchange(EDIT)])
        for traces in [
            [initial],
            [initial, None],
            [initial, no_check],
            [None, initial],
        ]:
            meta = {
                "eligible_for_review": True,
                "turns": [{"proposed": 3, "trace": t} for t in traces],
            }
            counts = summarize([({"expected_turns": 2}, meta)])
            self.assertEqual(counts["eligible_with_direct_target_pass"], 0)

    def test_wait_joins_only_the_actual_process_and_the_resumed_turn(self):
        rows = [
            user("first"),
            exchange(EDIT, turn="first"),
            user("second"),
            exchange(EDIT),
            exchange(COMMAND),
            exchange(EXIT),
        ]
        result = analyze("orch", rows, 2)
        self.assertTrue(result["direct_target_pass"])
        self.assertEqual(result["commands"], 1)
        self.assertEqual(result["tool_results"], 3)
        self.assertFalse(analyze("orch", rows[:-1], 2)["direct_target_pass"])
        with self.assertRaises(ValueError):
            executions(decode("orch", rows[:-2] + [exchange(EXIT)], 2))

    def test_overlap_and_input_are_not_evidence_after_last_edit(self):
        for seq in [
            [exchange(COMMAND), exchange(EDIT), exchange(EXIT)],
            [exchange(EDIT, COMMAND), exchange(EXIT)],
            [
                exchange(EDIT),
                exchange(COMMAND),
                exchange((*EXIT[:2], {"session_id": 1, "chars": "other"}, EXIT[3])),
            ],
        ]:
            self.assertFalse(
                analyze("orch", [user("second"), *seq])["direct_target_pass"]
            )

    def test_pi_requires_an_execution_end_matching_the_start(self):
        start = {
            "type": "tool_execution_start",
            "toolCallId": "a",
            "toolName": "edit",
            "args": {},
        }
        end = {
            "type": "tool_execution_end",
            "toolCallId": "a",
            "toolName": "edit",
            "isError": False,
            "result": {},
        }
        run = {
            **start,
            "toolCallId": "b",
            "toolName": "bash",
            "args": {"command": "cargo test"},
        }
        done = {
            **end,
            "toolCallId": "b",
            "toolName": "bash",
            "result": {
                "structuredContent": {"output": OK, "exit_code": 0, "truncated": False}
            },
        }
        self.assertTrue(analyze("pi", [start, end, run, done])["direct_target_pass"])
        for rows in [
            [start, end, run],
            [start, run, end, done],
            [start, end, run, {**done, "isError": True}],
        ]:
            self.assertFalse(analyze("pi", rows)["direct_target_pass"])
        for rows in [[done], [start, end, end], [start, {**end, "toolName": "read"}]]:
            with self.assertRaises(ValueError):
                analyze("pi", rows)

    def test_opencode_completion_does_not_prove_a_command_passed(self):
        def event(key, name, start, out="", code=0, cmd="cargo test", cut=False):
            return {
                "type": "tool_use",
                "part": {
                    "callID": key,
                    "tool": name,
                    "state": {
                        "status": "completed",
                        "input": {"command": cmd},
                        "output": out,
                        "time": {"start": start, "end": start + 2},
                        "metadata": {"exit": code, "output": out, "truncated": cut},
                    },
                },
            }

        edit = event("a", "apply_patch", 1)

        def audit(*args, **kwargs):
            return analyze("opencode", [edit, event("b", "bash", *args, **kwargs)])

        self.assertTrue(audit(4, OK)["direct_target_pass"])
        self.assertTrue(
            audit(
                4,
                OK + OK.replace("parse", "other"),
                cmd="cargo test -p a && cargo test -p b",
            )["direct_target_pass"]
        )
        for invalid in [
            audit(3, OK),
            audit(4, OK, 101),
            audit(4, OK, None),
            audit(4, OK, cut=True),
            audit(4, OK, cmd="echo cargo test"),
            audit(4, OK, cmd="cargo test || true"),
            audit(4, OK, cmd="cargo test && echo ok"),
            audit(4, OK, cmd="cargo test # && cargo test"),
            audit(4, OK, cmd="cargo test && cargo test --no-run"),
            audit(4, OK, cmd="cargo test && cargo test | cat"),
            audit(4, OK, cmd="cargo test & cargo test"),
            audit(4, OK.replace("1 passed", "0 passed")),
            audit(4, OK.replace("parse", "unrelated")),
        ]:
            self.assertFalse(invalid["direct_target_pass"])
