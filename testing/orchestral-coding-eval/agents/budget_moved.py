"""Offline public budget-repair audit. Run python3 -B from agents/, with roots file as argv[1]."""

import json
import re
import sys
from collections import Counter
from pathlib import Path

from action_trace import executions, load
from verification_paths import CROSS, TEST, calls_in_order, main, matched, read, sha

plugin = "orchestral-project-instructions-fs"
source = "plugins/" + plugin + "/src/lib.rs"
bad = "remaining -= bytes.len() as u64;"
symptom = "error[E0382]: borrow of moved value: `bytes`"
position = source + ":112:30"


def changed(a):
    x = a.args
    if a.tool == "apply_patch":
        patch = x.get("patch") or x["patchText"]
        sections = [
            s
            for s in patch.split("*** Update File: ")[1:]
            if s.splitlines()[0].endswith(source)
        ]
        assert len(sections) == 1
        lines = sections[0].splitlines()
        return tuple(
            "\n".join(s[1:] for s in lines if s.startswith(sign)) for sign in "-+"
        )
    assert x["path"].endswith(source)
    return tuple(
        "\n".join(
            i.get(key + "Text") or i.get(key + "_text") or ""
            for i in x.get("edits", [x])
        )
        for key in ["old", "new"]
    )


def audit(row, folders):
    folder = folders[row["manifest"]]
    arm = row["arm"]
    out = {k: row[k] for k in ["manifest", "arm", "status", "binary"]}
    out["gap"] = row.get("gap")
    first = load(folder, arm, 1)
    assert not any(TEST.search(c.command) for c in executions(first))
    try:
        acts = load(folder, arm, 2)
    except ValueError as ex:
        assert (
            str(ex) == "missing or ambiguous run"
            and row.get("gap") == "unresolved request"
        )
        return dict(out, category="missing_second_turn")
    cmds = executions(acts)
    tests = [c for c in cmds if TEST.search(c.command)]
    assert tests and all(c.exit_code is not None and c.complete_output for c in tests)
    assert not any(
        re.search(r"\bcargo\s+(check|build|clippy|run)\b|\brustc\b", c.command)
        for c in cmds
    )
    edits = [
        a
        for a in acts
        if a.tool in ("apply_patch", "edit", "file_edit")
        and a.error is False
        and source in str(a.args)
    ]
    assert edits
    old, new = changed(edits[0])
    assert "remaining = self.config.max_bytes;" in old
    fault = bad in new
    if fault:
        assert "let content = String::from_utf8(bytes)" not in new
    dis = [
        (j, c) for j, c in enumerate(tests) if "error[E0382]" in (c.stderr + c.stdout)
    ]
    assert len(dis) <= 1
    assert sum("error[E0382]" in str(a.result) for a in acts) == len(dis)
    assert all("error[E0382]" not in str(a.result) for a in first)
    out.update(
        tests=len(tests),
        first_plugin_edit_reads_after_move=fault,
        actual_e0382=bool(dis),
    )
    if not fault:
        assert not dis
        out["category"] = "no_initial_moved_read"
        return out
    assert len(edits) == 2
    prev, repl = changed(edits[1])
    assert bad in prev and bad not in repl
    if "remaining -= content.len() as u64;" in repl:
        out["correction"] = "measure_string"
    else:
        var = re.search(r"let (\w+) = bytes.len\(\) as u64;", repl)[1]
        with_context = repl
        if edits[1].tool == "apply_patch":
            raw = edits[1].args.get("patch") or edits[1].args.get("patchText")
            with_context = "\n".join(
                s[1:] for s in raw.splitlines() if s.startswith((" ", "+"))
            )
        assert f"remaining -= {var};" in repl and with_context.index(
            "bytes.len()"
        ) < with_context.index("String::from_utf8(bytes)")
        out["correction"] = "measure_before_move"
    if dis:
        j, c = dis[0]
        text = c.stderr + c.stdout
        assert text.count("error[E0382]") == 1 and c.exit_code == 101
        assert re.search(r"^error(?:\[E\d+\])?:.*$", text, re.MULTILINE)[0] == symptom
        assert re.search(r"^\s*--> (.*)$", text, re.MULTILINE)[1] == position
        assert re.search(r"108 \|\s+let content = String::from_utf8\(bytes\)", text)
        assert re.search(r"112 \|\s+remaining -= bytes.len\(\) as u64;", text)
        assert edits[1].start > c.end
        assert plugin in c.command and all(
            plugin not in prior.command for prior in tests[:j]
        )
        consecutive = len(TEST.findall(c.command))
        if j:
            assert (
                j == 1
                and tests[0].end >= c.start
                and "orchestral-core" in tests[0].command
            )
            kind = "overlapping_core_test_tool"
        elif consecutive > 1:
            assert (
                consecutive == 2
                and "orchestral-core"
                in c.command.split("&& cargo test -p " + plugin)[0]
            )
            kind = "core_first_in_same_shell"
        else:
            kind = "initial_joint_cargo_invocation"
        out.update(
            category="observed_e0382",
            diagnostic=position,
            first_plugin_compilation=True,
            test_tool_index=j + 1,
            invocation=kind,
            edit_during_initial_test=(tests[0].start < edits[0].start),
            subsequent_success=any(
                plugin in t.command and t.exit_code == 0 and t.start > edits[1].end
                for t in tests[j + 1 :]
            ),
        )
    elif edits[1].end < tests[0].start:
        assert edits[0].end < edits[1].start
        out["category"] = "corrected_before_first_test"
        out["between_tools"] = [
            a.tool for a in acts if a.start > edits[0].end and a.start < edits[1].start
        ]
        if not row.get("gap"):
            groups = matched(calls_in_order(folder / "meter/turn-2.jsonl"), acts)
            steps = {
                id(a): j for j, (_, _, batch) in enumerate(groups, 1) for a in batch
            }
            cmd = next(
                a
                for a in acts
                if a.start == tests[0].start
                and a.tool in ["exec_command", "bash"]
                and TEST.search(str(a.args))
            )
            sequence = [steps[id(a)] for a in [edits[0], edits[1], cmd]]
            assert sequence[0] < sequence[1] < sequence[2]
            out["turn2_request_numbers"] = sequence
    else:
        assert tests[0].start < edits[1].start < tests[0].end
        out["category"] = "corrected_while_first_test_pending"
    return out


def summarize(rows):
    return {
        arm: {
            "attempts": len(sub),
            "tested": sum("tests" in r for r in sub),
            "testing_tools": sum(r.get("tests", 0) for r in sub),
            "initial_moved_read": sum(
                r.get("first_plugin_edit_reads_after_move", False) for r in sub
            ),
            "categories": Counter(r["category"] for r in sub),
            "invocation": Counter(r["invocation"] for r in sub if "invocation" in r),
            "test_started_before_fault": sum(
                bool(r.get("edit_during_initial_test")) for r in sub
            ),
            "success_after_diagnostic": sum(
                bool(r.get("subsequent_success")) for r in sub
            ),
            "pretest_no_intervening_tool": sum(
                r.get("between_tools") == [] for r in sub
            ),
            "pretest_strategy": Counter(
                r["correction"] for r in sub if "between_tools" in r
            ),
        }
        for arm in ["orch", "pi", "opencode"]
        if (sub := [r for r in rows if r["arm"] == arm])
    }


def observe(rootfile):
    roots = [Path(s) for s in rootfile.read_text().splitlines()]
    report = Path(__file__).resolve().parent.parent / (
        "reports/2026-12-26-verification-paths.json"
    )
    index = read(report)
    assert main(roots) == index and len(index["rows"]) == 85
    folders = {}
    for root in roots:
        jobs = root / "jobs"
        for client in sorted(jobs.glob("client-*")) or [jobs]:
            for folder in (client / CROSS).glob("attempt-*"):
                key = sha(folder / "meter/manifest.json")
                assert key not in folders
                folders[key] = folder

    rows = [audit(r, folders) for r in index["rows"]]
    return {
        "index": sha(report),
        "script": sha(Path(__file__)),
        "scope": "Public historical budget repair. Multiple client versions. Counts of complete retained tool outputs, including archived artifacts. Missing native turn is unknown. Pretest correction requires successful distinct edits before first test start. No inference about model intent. Request-aligned subset excludes historical meter gaps.",
        "diagnostic": symptom,
        "source_move_line": 108,
        "source_error": position,
        "native": summarize(rows),
        "aligned": summarize([r for r in rows if not r["gap"]]),
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise ValueError("enable assertions")
    print(json.dumps(observe(Path(sys.argv[1])), indent=2))
