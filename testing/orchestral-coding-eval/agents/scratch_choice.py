"""Is a macOS sandbox hint enough to choose a usable temporary directory?"""

import copy
import json
import re
import sys
from pathlib import Path
from unittest.mock import patch

import idle_choice
import tool_footprint
from exercise_receipts import read
from exercises import HERE, save, sha
from idle_input import append
from meter import check_upstream, digest, user_text
from native_evidence import ledger_check
from poll_choice import MODEL, wire
from score import calls_in_order, read_lines
from workspace_audit_fixture import generate
from workspace_audit_trial import validate

REG = "11eee0b9da544e8f9053a94c3b651b8c2b1d7fb1b0d42d8d3f45ec2bc74fc93b"
HINT = ' On macOS, use mktemp -d "$TMPDIR/XXXXXX" for a sandbox-writable directory.'
TRANSFER = "请用一条 shell 命令创建独立的临时目录，在里面用 git init -q 初始化一个新仓库，展示初始分支名，再清理该目录。不要改工作区。"
CAP = 0.10
OUTPUT = 1536
ROSTER = [
    (key, n, arm)
    for key, count in (("diagnosis", 5), ("clean", 3))
    for n in range(1, count + 1)
    for arm in (("current", "hint") if n % 2 else ("hint", "current"))
]


def requests(root):
    reg = validate(root, REG)
    source = root / "live/DevAudit-1-orch"
    log = source / "meter/turn-1.jsonl"
    (journal,) = (source / "turn-1/sessions").rglob("session-*.json")
    assert sha(journal) == read(source / "meter/turn-1.session")["journal_sha256"]
    events = [r["payload"] for r in read(journal)[:5]]
    real_root = events[1]["tool"]["content"][0]["result"]["workspace"]
    rows = calls_in_order(log)
    settings = root / "settings.json"
    config = root / "live/config-32.yaml"
    assert sha(config) == read(root / "live/plan.json")["campaign"]["config"]["32"]
    original = tool_footprint.client

    def setup(*args, **kwargs):
        generate(args[2].parent / "workspace")
        return original(*args, **kwargs)

    def capture():
        return tool_footprint.capture(settings, config, "orch")

    clean = capture()
    clean["input"][-1] = {"role": "user", "content": TRANSFER}
    with patch.object(tool_footprint, "client", setup):
        req = capture()
    req["input"] = req["input"][:1]
    system = req["input"][0]
    system["content"] = re.sub(
        r'/workspace(?=[<"])', lambda _: real_root, system["content"]
    )
    req["max_output_tokens"] = reg["limits"][-1]
    sizes = []
    for i, event in enumerate(events):
        append(req["input"], event)
        assert [digest(p) for p in user_text(req)] == rows[i]["user_digests"]
        assert (
            len(json.dumps(req["tools"], ensure_ascii=False).encode())
            == rows[i]["tool_bytes"]
        )
        sizes.append(len(wire(req)))
        assert sizes[-1] == rows[i]["request_bytes"]
    text = wire(req).decode().replace(real_root, "/workspace")
    bodies = {}
    for case, body in (("diagnosis", json.loads(text)), ("clean", clean)):
        body["max_output_tokens"] = OUTPUT
        assert (
            body["tool_choice"] == "auto"
            and body["model"] == MODEL
            and body["reasoning"]["effort"] == "medium"
        )
        raw = wire(body).decode()
        assert Path.home().name not in raw
        assert not re.search(
            r"/(?:Users|private|home|var/folders)/|https?://|sk-proj-|-----BEGIN|(?i:bearer\s|api_key\s*[:=])",
            raw,
        )
        hint = copy.deepcopy(body)
        (tool,) = [t for t in hint["tools"] if t["name"] == "exec_command"]
        assert (
            "workspace sandbox" in tool["description"]
            and HINT not in tool["description"]
        )
        tool["description"] += HINT
        bodies[case, "current"] = body
        bodies[case, "hint"] = hint
    return {
        "scope": "One next decision, no command execution or full task credit. Matched original byte lengths before workspace redaction, same provider continuation. Lengths do not prove exact bodies.",
        "criterion": "Only adopt with >=4/5 first diagnostic proposals using an explicit writable template and invoking both commands, >=2 more than baseline, >=3/3 usable explicit private templates for a separate clean-workspace task, and verified shell behavior. Other choices and incomplete proposals reported separately.",
        "source": REG,
        "journal": sha(journal),
        "meter": sha(log),
        "sizes": sizes,
        "model": MODEL,
        "effort": "medium",
        "cap": CAP,
        "output": OUTPUT,
        "hint": HINT,
        "order": ROSTER,
        "transfer": TRANSFER,
        "tools": {
            f"{a}-{b}": digest(wire(body).decode()) for (a, b), body in bodies.items()
        },
        "scripts": {
            n: sha(HERE / n)
            for n in (
                "scratch_choice.py",
                "tool_footprint.py",
                "idle_input.py",
                "idle_choice.py",
                "poll_choice.py",
                "native_evidence.py",
                "meter.py",
            )
        },
    }, bodies


def run(root, out, identity=None):
    data, bodies = requests(root)
    if identity is None:
        out.mkdir()
        save(out / "plan.json", data)
        print(sha(out / "plan.json"))
        return
    assert sha(out / "plan.json") == identity and read(out / "plan.json") == json.loads(
        json.dumps(data)
    )
    assert list(out.iterdir()) == [out / "plan.json"]
    port = read(root / "settings.json")["connect_port"]
    check_upstream(port)
    rows = []
    trials = []
    idle_choice.CAP, idle_choice.OUTPUT = CAP, OUTPUT
    for case, n, arm in ROSTER:
        folder = out / f"{case}-{n}-{arm}"
        row = idle_choice.issue(folder, out / "ledger.jsonl", port, bodies[case, arm])
        rows.append(row)
        for key in ("id", "response_id", "provider_request_id"):
            assert len({v[key] for v in rows if v[key]}) == len(rows)
        spent = ledger_check(read_lines(out / "ledger.jsonl"), rows, CAP)
        trials.append(
            {
                "case": case,
                "rep": n,
                "arm": arm,
                "calls": row["calls"],
                "status": row["status"],
                "usage": row["usage"],
                "ms": row["ms"],
                "usd": row["estimated_usd"],
                "proposals": sha(folder / "proposals.json"),
                "meter": sha(folder / "meter.jsonl"),
            }
        )
        save(out / "results.json", {"plan": identity, "trials": trials, "spent": spent})
        print(case, n, arm, row["calls"], flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    run(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), *sys.argv[3:])
