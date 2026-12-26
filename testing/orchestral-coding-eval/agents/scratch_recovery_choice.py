"""Compare one proposed recovery after an observed macOS creation error."""

import copy
import json
import re
import sys
from pathlib import Path
from unittest.mock import patch

import scratch_choice
import tool_footprint
from exercise_receipts import read
from exercises import HERE, sha
from idle_input import append
from meter import digest, user_text
from poll_choice import MODEL, wire
from score import calls_in_order
from workspace_audit_fixture import generate

ORDER = [
    ("failure", i, k)
    for i in range(1, 5)
    for k in (("prior", "notice") if i in {1, 4} else ("notice", "prior"))
]
CAP = 0.06
OUTPUT = 2048
BASIS = "d1c0adafc5c390197fb796c68298355995080603668da67d9fdc78420de6540e"


def requests(root):
    source = root / "DevAudit-1-orch"
    assert sha(root / "plan.json") == BASIS
    assert sha(root / "settings.json") == read(root / "plan.json")["settings"]
    log = source / "meter/turn-1.jsonl"
    rows = calls_in_order(log)
    (journal,) = (source / "turn-1/sessions").rglob("session-*.json")
    assert sha(journal) == read(source / "meter/turn-1.session")["journal_sha256"]
    events = [x["payload"] for x in read(journal)[:5]]
    real = events[1]["tool"]["content"][0]["result"]["workspace"]
    config = root.parent / "first/live/config-32.yaml"
    assert sha(config) == read(root / "plan.json")["config"]
    original = tool_footprint.client

    def setup(*args, **kwargs):
        generate(args[2].parent / "workspace")
        return original(*args, **kwargs)

    with patch.object(tool_footprint, "client", setup):
        req = tool_footprint.capture(root / "settings.json", config, "orch")
    req["input"] = req["input"][:1]
    system = req["input"][0]
    system["content"] = re.sub(r'/workspace(?=[<"])', lambda _: real, system["content"])
    req["max_output_tokens"] = 4096
    sizes = []
    for i, e in enumerate(events):
        append(req["input"], e)
        assert [digest(t) for t in user_text(req)] == rows[i]["user_digests"]
        assert (
            len(json.dumps(req["tools"], ensure_ascii=False).encode())
            == rows[i]["tool_bytes"]
        )
        sizes.append(len(wire(req)))
        assert sizes[-1] == rows[i]["request_bytes"], (
            i,
            sizes[-1],
            rows[i]["request_bytes"],
        )
    after = root.parent / "scratch-recovery/after.json"
    proof = read(after)
    assert proof["cli"] == read(root.parent / "recovery/plan.json")["binary"]
    notices = {row["notice"] for row in proof["rows"] if row["case"] == "directory"}
    (notice,) = notices
    assert notice and req["model"] == MODEL and req["reasoning"]["effort"] == "medium"
    req["max_output_tokens"] = OUTPUT
    event = events[-1]
    (obs,) = event["tool"]["content"]
    result = obs["result"]
    assert (
        result["sandbox_backend"] == "macos_seatbelt"
        and result["exit_code"] == 1
        and not result["truncated"]
    )
    assert re.fullmatch(
        r"mktemp: mkdtemp failed on /var/folders/[^\n]+: Operation not permitted\n",
        result["stderr"],
    )
    result["stderr"] = (
        "mktemp: mkdtemp failed on /system-temp/tmp.example: Operation not permitted\n"
    )
    data = {}
    for arm in ("prior", "notice"):
        body = copy.deepcopy(req)
        del body["input"][
            -1
            - len(
                next(
                    b["value"]
                    for b in event["assistant"]["content"]
                    if b["type"] == "continuation"
                )
            ) :
        ]
        sample = copy.deepcopy(event)
        if arm == "notice":
            sample["tool"]["content"][0]["result"]["temp_notice"] = notice
        append(body["input"], sample)
        raw = (
            wire(body)
            .decode()
            .replace(real, "/workspace")
            .replace(Path.home().name, "local-user")
        )
        assert Path.home().name not in raw
        assert not re.search(
            r"/(?:Users|private|home|var/folders)/|https?://|sk-proj-|-----BEGIN|(?i:bearer\s|api_key\s*[:=])",
            raw,
        )
        data["failure", arm] = json.loads(raw)
    a, b = data.values()
    assert a["input"][:-1] == b["input"][:-1]
    assert a["input"][-1]["output"] == b["input"][-1]["output"].replace(
        ',"temp_notice":' + json.dumps(notice), ""
    )
    return {
        "scope": "One next action after a real failed mkdir through mktemp. Rebuilt from the same provider history, redacted local user, workspace and failed temp path. Equal byte lengths only check consistency. Never execute proposals, no end-to-end or ranking credit.",
        "criterion": "4 paired blocks. A hit requires a completed exec_command using an explicit private directory under TMPDIR or Python tempfile.TemporaryDirectory, both list and audit --json, and no explicit deletion or persistent workspace scratch. Count incomplete/alternative actions separately as misses. Evidence of directional improvement only if >=3/4 notice hits and >=2 more than prior. Report exact notice template use separately.",
        "source": BASIS,
        "meter": sha(log),
        "journal": sha(journal),
        "sizes": sizes,
        "evidence": sha(after),
        "notice": notice,
        "model": MODEL,
        "effort": "medium",
        "output": OUTPUT,
        "cap": CAP,
        "order": ORDER,
        "requests": {k: digest(wire(v).decode()) for (_, k), v in data.items()},
        "scripts": {
            k: sha(HERE / k)
            for k in (
                "scratch_recovery_choice.py",
                "scratch_choice.py",
                "idle_choice.py",
                "idle_input.py",
                "meter.py",
                "tool_footprint.py",
                "poll_choice.py",
                "native_evidence.py",
            )
        },
    }, data


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root, out, *args = sys.argv[1:]
    with patch.multiple(
        scratch_choice, requests=requests, ROSTER=ORDER, CAP=CAP, OUTPUT=OUTPUT
    ):
        scratch_choice.run(Path(root).resolve(), Path(out).resolve(), *args)
