"""Read native tool observations locally. Never execute commands from a transcript."""

import hashlib
import json
import re
import shlex
from collections import Counter
from dataclasses import dataclass, field

from session import checked_blob, regular_file, retained_outputs


@dataclass
class Action:
    tool: str
    args: dict
    start: int
    end: int | None = None
    result: dict = field(default_factory=dict)
    error: bool | None = None
    provider_id: str | None = None


def exchanges(rows, turn):
    # Only count this Run's events. A resumed journal includes earlier turns.
    runs = [r["run_id"] for r in rows if r["payload"]["type"] == "run_input_committed"]
    if len(set(runs)) != len(runs) or not 1 <= turn <= len(runs):
        raise ValueError("missing or ambiguous run")
    for i, r in enumerate(rows):
        e = r["payload"]
        if r["run_id"] != runs[turn - 1] or e["type"] != "tool_exchange_committed":
            continue
        calls = [v for v in e["assistant"]["content"] if v["type"] == "tool_call"]
        outputs = e["tool"]["content"]
        matched = {v["call_id"]: v for v in outputs if v["type"] == "tool_result"}
        ids = {v["call_id"] for v in calls}
        if (
            not ids
            or len(ids) != len(calls)
            or len(outputs) != len(matched)
            or ids != set(matched)
        ):
            raise ValueError("unpaired tool observation")
        for call in calls:
            key = call["call_id"]
            result = matched[key]
            # A batch has one causal boundary. Invocation order within it
            # does not prove a command followed an edit.
            yield (
                key,
                Action(
                    call["name"],
                    call["arguments"],
                    i,
                    i,
                    result["result"],
                    result["is_error"],
                    (call.get("extensions") or {}).get("openai/tool_call_id"),
                ),
            )


def decode(client, rows, turn):
    actions = {}

    def add(key, action):
        if not key or key in actions or not isinstance(action.args, dict):
            raise ValueError("invalid or duplicate native call")
        if client == "pi":
            # Pi combines the Responses call ID and output item ID.
            action.provider_id = key.partition("|")[0]
        elif client == "opencode":
            action.provider_id = key
        actions[key] = action

    if client == "orch":
        for key, action in exchanges(rows, turn):
            add(key, action)
    elif client == "pi":
        for i, r in enumerate(rows):
            if r["type"] == "tool_execution_start":
                add(r["toolCallId"], Action(r["toolName"], r["args"], i))
            elif r["type"] == "tool_execution_end":
                a = actions.get(r["toolCallId"])
                if a is None or a.tool != r["toolName"] or a.end is not None:
                    raise ValueError("unmatched Pi execution end")
                a.end, a.error = i, r["isError"]
                result = r["result"]
                a.result = (
                    result.get("structuredContent", {}) if a.tool == "bash" else result
                )
    elif client == "opencode":
        for r in rows:
            if r["type"] != "tool_use":
                continue
            part = r["part"]
            state = part["state"]
            start, end = state["time"]["start"], state["time"]["end"]
            if (
                type(start) is not int
                or type(end) is not int
                or end < start
                or state["status"] not in ("completed", "error")
            ):
                raise ValueError("missing OpenCode execution boundary")
            meta = state.get("metadata", {})
            result = state
            if part["tool"] == "bash":
                result = {
                    "output": state.get("output"),
                    "exit_code": meta.get("exit"),
                    "truncated": meta.get("truncated")
                    if state.get("output") == meta.get("output")
                    else None,
                }
            add(
                part["callID"],
                Action(
                    part["tool"],
                    state["input"],
                    start,
                    end,
                    result,
                    state["status"] == "error",
                ),
            )
    else:
        raise ValueError("unsupported client")
    return sorted(actions.values(), key=lambda a: a.start)


def load(folder, client, turn, *, expand_artifacts=True):
    """Keep artifact references for context audits. Always verify retained blobs."""
    folder = folder.resolve()
    logs = folder / f"turn-{turn}"
    if client == "orch":
        root = (
            logs / "sessions"
            if (logs / "sessions").is_dir()
            else folder / "session-journals"
        )
        files = list(root.rglob("session-*.json"))
        if len(files) != 1:
            raise ValueError("missing or ambiguous journal")
        raw = regular_file(files[0])
        rows = json.loads(raw)
        meter = folder / "meter"
        # A archives the last cumulative journal only. D and local B save
        # a snapshot per turn. Bind each to the matching end-of-turn copy.
        journal_turn = sum(r["payload"]["type"] == "run_input_committed" for r in rows)
        proof = json.loads(regular_file(meter / f"turn-{journal_turn}.session"))
        if "journal_sha256" in proof:
            if hashlib.sha256(raw).hexdigest() != proof["journal_sha256"]:
                raise ValueError("journal differs from the archived session")
            resolve_outputs(rows, meter, proof["artifacts"], expand=expand_artifacts)
    else:
        rows = [
            json.loads(s)
            for s in (logs / "stdout.txt").read_text().splitlines()
            if s.strip()
        ]
    return decode(client, rows, turn)


def resolve_outputs(rows, meter, artifacts, *, expand=True):
    observed = {}
    for row in rows:
        for part, (key, size) in retained_outputs(row["payload"]):
            if artifacts.get(key) != size:
                raise ValueError("unverified output reference")
            observed[key] = size
            body = json.loads(checked_blob(meter / "artifacts" / key, key, size))
            if expand:
                part["result"] = body
    if observed != artifacts:
        raise ValueError("unexpected archived output")


@dataclass
class Execution:
    command: str
    start: int
    end: int | None = None
    exit_code: int | None = None
    stdout: str = ""
    stderr: str = ""
    complete_output: bool = True
    tool_error: bool = False
    interactive: bool = False


def executions(actions):
    commands = []
    active = {}
    for a in actions:
        if a.tool not in ("exec_command", "write_stdin", "bash"):
            continue
        data = a.result if isinstance(a.result, dict) else {}
        if a.tool == "write_stdin":
            session = a.args["session_id"]
            if session not in active:
                raise ValueError("unmatched process poll")
            command = active[session]
            command.interactive |= bool(a.args.get("chars"))
        else:
            command = Execution(
                a.args.get("cmd" if a.tool == "exec_command" else "command", ""),
                a.start,
            )
            commands.append(command)
        shell = a.tool == "bash"
        out = data.get("output" if shell else "stdout")
        command.complete_output &= (
            isinstance(out, str)
            and data.get("truncated", None if shell else False) is False
            and not data.get("dropped_bytes")
            and a.end is not None
        )
        if isinstance(out, str):
            command.stdout += out
        if not shell and isinstance(data.get("stderr"), str):
            command.stderr += data["stderr"]
        if a.error is not False:
            command.tool_error = True
        if data.get("alive") is True:
            sid = data["session_id"]
            if (
                shell
                or type(sid) is not int
                or (a.tool == "write_stdin" and sid != session)
                or active.get(sid, command) is not command
            ):
                raise ValueError("ambiguous process identity")
            active[sid] = command
            continue
        code = data.get("exit_code")
        if type(code) is int:
            command.exit_code = code
            command.end = a.end
            if a.tool == "write_stdin":
                del active[session]
    return commands


def direct_test(cmd):
    if not isinstance(cmd, str) or any(c in cmd for c in "\r\n;|<>$\x60()#"):
        return False
    # A zero exit from an AND chain requires every test command to finish.
    # Do not infer this for pipelines, arbitrary shell statements or fallbacks.
    for part in cmd.split("&&"):
        try:
            tokens = shlex.split(part)
        except ValueError:
            return False
        if (
            "&" in part
            or tokens[:2] != ["cargo", "test"]
            or {"--no-run", "--list"}.intersection(tokens)
        ):
            return False
    return True


SUMMARY = re.compile(r"test result: ok\. ([0-9]+) passed; 0 failed; .*")
PASSED = re.compile(r"test (.+) \.\.\. ok")
EDITS = {"file_write", "file_edit", "apply_patch", "edit", "write", "multiedit"}


def passing_tests(text):
    """Require named tests and a matching positive count within the same suite."""
    passed = set()
    pending = []
    for line in text.splitlines():
        if line.startswith("running "):
            pending = []
        elif match := PASSED.fullmatch(line):
            pending.append(match[1])
        elif line.startswith("test result:"):
            if (match := SUMMARY.fullmatch(line)) and int(match[1]) == len(pending):
                passed.update(pending)
            pending = []
    return passed


def verification_evidence(actions, targets):
    """Diagnostic only. Shell writes, compound commands and claims need review."""
    commands = executions(actions)
    edits = [a for a in actions if a.tool in EDITS]
    last = max((a.end for a in edits if a.end is not None), default=None)
    verified = set()
    for c in commands:
        if (
            last is not None
            and all(a.end is not None for a in edits)
            and c.start > last
            and c.end is not None
            and c.exit_code == 0
            and c.complete_output
            and not c.tool_error
            and not c.interactive
            and direct_test(c.command)
        ):
            verified.update(passing_tests(c.stdout))
    return {
        "tool_results": sum(a.end is not None for a in actions),
        "tools": dict(Counter(a.tool for a in actions)),
        "open_actions": sum(a.end is None for a in actions),
        "commands": len(commands),
        "unknown_exit": sum(c.exit_code is None for c in commands),
        "nonzero_exit": sum(c.exit_code not in (None, 0) for c in commands),
        "direct_target_count": len(targets & verified),
        "direct_target_pass": bool(targets) and targets <= verified,
    }
