"""Compare the unpacked CLI and peers on the registered long cleanup variant."""

import os
import sys
import time
from pathlib import Path

import preview_repair as task
import preview_review as audit
from exercises import save, sha
from meter import digest
from native_evidence import ledger_check
from page_repair import prepare
from score import read_lines

ORDER = ["pi", "candidate", "opencode"]


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    previous = task.read(Path("page-report.json"))
    fixtures = prepare("long_cleanup")
    assert fixtures == previous["plan"]["fixtures"]["long_cleanup"]
    assert previous["plan"]["prompt"] == digest(task.PROMPT)
    assert previous["plan"]["config"] == sha(task.CONFIG)
    settings = task.read(Path("settings.json"))
    assert previous["plan"]["settings"] == sha(Path("settings.json"))
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    package = task.read(Path("verified.json"))
    assert package["executable_sha256"] == sha(Path("candidate"))
    assert settings["model"] == task.MODEL
    peers = {a: settings["identities"][a] for a in ("pi", "opencode")}
    for a, info in peers.items():
        assert sha(tools[a]) == info["sha256"]
    sources = {n: sha(Path(__file__).with_name(n)) for n in previous["plan"]["sources"]}
    assert sources == previous["plan"]["sources"]
    plan = {
        "scope": "One development observation per client, no speed ranking or release credit. No retries.",
        "previous": sha(Path("page-report.json")),
        "order": ORDER,
        "peers": {
            a: {k: v[k] for k in ("sha256", "version")} for a, v in peers.items()
        },
        "candidate": package,
        "fixtures": fixtures,
        "prompt": digest(task.PROMPT),
        "model": task.MODEL,
        "effort": "medium",
        "config": sha(task.CONFIG),
        "limits": list(task.LIMITS),
        "cap_usd": task.CAP,
        "wall_seconds": 420,
        "sources": {**sources, Path(__file__).name: sha(Path(__file__))},
        "criteria": "Initial failing check, final passing check, independent targets and guards, protected files unchanged, report the original ticket, cause and check result, deliver within 90 seconds. Include all attempts.",
    }
    path = Path("comparison-plan.json")
    if sys.argv[1:] == ["--register"] and not path.exists():
        save(path, plan)
        print(sha(path))
        return
    if len(sys.argv) != 3 or sys.argv[2] != sha(path) or plan != task.read(path):
        raise ValueError("check registration")
    live = Path("live")
    if sys.argv[1] == "--live":
        port = settings["connect_port"]
        task.check_upstream(port)
        key = task.provider_key()
        live.mkdir()
        start = time.monotonic()
        for arm in ORDER:
            if time.monotonic() - start > plan["wall_seconds"] - 90:
                raise TimeoutError(arm)
            task.trial(arm, tools, port, key)
        return
    assert sys.argv[1] == "--audit"
    seen = set()
    assert {p.name for p in live.iterdir()} == set(ORDER) | {"ledger.jsonl"}
    rows = {}
    calls = []
    for arm in ORDER:
        rows[arm], batch = audit.review(live / arm, arm, seen)
        calls.extend(batch)
    save(
        Path("comparison.json"),
        {
            "registration": sha(path),
            "plan": plan,
            "rows": rows,
            "requests": len(calls),
            "usd": ledger_check(read_lines(live / "ledger.jsonl"), calls, task.CAP),
        },
    )


if __name__ == "__main__":
    main()
