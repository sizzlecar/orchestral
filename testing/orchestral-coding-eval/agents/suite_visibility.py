"""Locate earlier named passes inside failed whole-package checks on public A."""

import argparse
import re
from collections import Counter
from dataclasses import replace
from pathlib import Path

from action_trace import decode, direct_test, executions, load
from exercises import HERE, save, sha
from response_rounds import matched, read
from score import calls_in_order
from verification_rounds import summarize

START = re.compile(r"running (\d+) tests?")
CASE = re.compile(r"test (\S+) \.\.\. (ok|ignored(?:, .*)?|FAILED)")
END = re.compile(
    r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; "
    r"0 measured; \d+ filtered out; finished in [0-9]+(?:\.[0-9]+)?s"
)


def earlier_passes(text):
    """Accept complete consecutive libtest suites, ending with one failure."""
    passed = set()
    cases = {}
    size = None
    failed = False
    for line in text.splitlines():
        if match := START.fullmatch(line):
            if size is not None or failed:
                return set()
            size = int(match[1])
            cases = {}
        elif match := CASE.fullmatch(line):
            name, outcome = match.groups()
            if size is None or name in cases:
                return set()
            cases[name] = outcome.split(",")[0]
        elif line.startswith("test result:"):
            match = END.fullmatch(line)
            counts = Counter(cases.values())
            if (
                not match
                or size != len(cases)
                or [counts[k] for k in ("ok", "FAILED", "ignored")]
                != list(map(int, match.groups()[1:]))
                or (match[1] == "FAILED") != bool(counts["FAILED"])
            ):
                return set()
            size = None
            failed = match[1] == "FAILED"
            if not failed:
                passed.update(
                    name for name, outcome in cases.items() if outcome == "ok"
                )
    return passed if failed else set()


def pages(original, actions, command, targets):
    # Identify both startup and poll chunks using the same session matching
    # as the command parser. Never attribute concurrent output by time alone.
    commands = executions(actions)
    indices = [i for i, c in enumerate(commands) if c == command]
    if len(indices) != 1:
        raise ValueError("ambiguous process stream")
    tagged = [
        replace(a, result={**a.result, "stdout": f"{i} "})
        if a.tool in ("exec_command", "write_stdin")
        else a
        for i, a in enumerate(actions)
    ]
    chunks = {int(x) for x in executions(tagged)[indices[0]].stdout.split()}
    refs = {}
    inline = []
    for i, (raw, full) in enumerate(zip(original, actions, strict=True)):
        if (raw.tool, raw.args, raw.provider_id) != (
            full.tool,
            full.args,
            full.provider_id,
        ):
            raise ValueError("native call mismatch")
        if i in chunks:
            if raw.result.get("kind") == "artifact":
                refs[raw.result["artifact"]["artifact_ref"]] = raw.result["summary"]
            else:
                inline.append(raw.result.get("stdout", ""))
    reads = [
        a.result["content"]
        for a in actions
        if a.start > command.end
        and a.tool == "artifact_read"
        and a.error is False
        and a.args["artifact_ref"] in refs
        and a.result["artifact_ref"] == a.args["artifact_ref"]
    ]
    names = [f"test {name} ... ok" for name in targets]
    return {
        "archived": bool(refs),
        "inline_names": all(any(line in text for text in inline) for line in names),
        "summary_names": all(
            any(line in summary for summary in refs.values()) for line in names
        ),
        "reads": len(reads),
        "page_names": all(any(line in page for page in reads) for line in names),
    }


def inspect(folder, row, case):
    arm = row["client"]
    turn = 1 + int(case.get("inspect_first", False))
    journal = folder / "meter" / f"turn-{turn}.jsonl"
    if sha(journal) != row["meter"] or sha(folder / "result.json") != row["result"]:
        raise ValueError("attempt changed")
    rounds = list(matched(calls_in_order(journal), load(folder, arm, turn)))
    actions = [
        replace(a, start=i, end=i)
        for i, (_, _, batch) in enumerate(rounds, 1)
        for a in batch
    ]
    commands = executions(actions)
    packages = {check["package"] for check in case["checks"]}
    targets = {test for check in case["checks"] for test in check["fail_to_pass"]}
    whole = {
        f"cargo test -p {pkg}{option}"
        for pkg in packages
        for option in ("", " --all-targets")
    }
    for cmd in sorted(commands, key=lambda c: c.end or len(rounds) + 1):
        if (
            row["last_edit"] is None
            or cmd.start <= row["last_edit"]
            or cmd.end is None
            or cmd.exit_code != 101
            or cmd.interactive
            or cmd.command not in whole
            or len(packages) != 1
            or not targets
            or not targets <= earlier_passes(cmd.stdout)
        ):
            continue
        result = {
            "end": cmd.end,
            "intact": cmd.complete_output,
            "tool_error": cmd.tool_error,
            "later_requests": len(rounds) - cmd.end,
            "later_direct_tests": sum(
                c.start > cmd.end and direct_test(c.command) for c in commands
            ),
            "later_target": (row["target_at"] or 0) > cmd.end,
            "bind_denied": any(
                "bind local HTTP fixture:" in line and "PermissionDenied" in line
                for line in cmd.stdout.splitlines()
            ),
        }
        if arm == "orch":
            (file,) = (folder / "session-journals").rglob("session-*.json")
            if (
                sha(file)
                != read(folder / "meter" / f"turn-{turn}.session")["journal_sha256"]
            ):
                raise ValueError("journal changed")
            result.update(pages(decode(arm, read(file), turn), actions, cmd, targets))
        return result
    return None


def report(root, registration, count):
    baseline = summarize(root, registration, None, count)
    clients = read(registration)["clients"]
    cases = {c["id"]: c for c in read(HERE.parent / "tasks.json")["tasks"]}
    rows = []
    totals = {arm: Counter() for arm in clients}
    for row in baseline["rows"]:
        task, rep, arm = row["task"], row["rep"], row["client"]
        folder = (
            root
            / "jobs"
            / f"client-{list(clients).index(arm)}"
            / task
            / f"attempt-{rep}"
        )
        result = inspect(folder, row, cases[task])
        if result is None:
            continue
        rows.append(
            {k: row[k] for k in ("task", "rep", "client", "meter", "result")} | result
        )
        totals[arm].update({k: int(v) for k, v in result.items() if k != "end"})
        totals[arm].update(observations=1, read_attempts=int(bool(result.get("reads"))))
    return {
        "scope": "Public A only. First matching exit 101 after final dedicated edit per attempt. Literal earlier suite evidence only. Tool errors and uncertain completeness flagged separately. Orch summary/page matches describe stored tool content, not provider delivery. No credit or score changes.",
        "sources": baseline["sources"]
        | {
            "suite_visibility.py": sha(Path(__file__)),
            "tasks.json": sha(HERE.parent / "tasks.json"),
        },
        "checkpoint": baseline["checkpoint"],
        "totals": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "output"):
        cli.add_argument(name, type=Path)
    cli.add_argument("count", type=int)
    args = cli.parse_args()
    if args.output.exists():
        cli.error("new output required")
    save(args.output, report(args.root, args.registration, args.count))
