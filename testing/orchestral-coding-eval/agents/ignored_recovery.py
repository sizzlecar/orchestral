"""One paid development check per native client and fixture after explicit registration."""

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import interface_repairs as driver
from exercises import HERE, sha
from filter_recovery import MANIFEST, LOCK, read
from meter import check_upstream, digest
from native import provider_key
from score import read_lines

ORDER = {"skipped": ["orch", "pi", "opencode"], "partial": ["opencode", "pi", "orch"]}
TESTS = {"skipped": "ledger::invoice", "partial": "rollover::boundary"}
START = {key: "cargo test --offline --locked --lib " + name.split("::")[1]
         for key, name in TESTS.items()}
SOURCE = {
    "skipped": """pub fn total(items: &[u32]) -> u32 { items.iter().copied().max().unwrap_or(0) }
#[cfg(test)]
mod ledger {
    #[test]
    #[ignore]
    fn invoice() { assert_eq!(super::total(&[6, 11]), 17); }
}
""",
    "partial": """pub fn due(now: u32, end: u32) -> bool { now >= end }
#[cfg(test)]
mod rollover {
    #[test]
    #[ignore = "run separately"]
    fn boundary() { assert!(super::due(12, 12)); }
}
#[cfg(test)]
mod preview {
    #[test]
    fn boundary() { assert!(!super::due(3, 12)); }
}
""",
}


def fixture(case):
    return {"Cargo.toml": MANIFEST, "Cargo.lock": LOCK,
            "main.rs": "fn main() {}\n", "lib.rs": SOURCE[case]}


def prompt(case):
    return (
        f"先原样执行同事给的命令 `{START[case]}`。请实际核实 `{TESTS[case]}` "
        "现在是什么结果，解释同事的命令能否证明这个结论，并给出可复查的命令和证据。"
        "测试只做本地计算，允许直接运行。不改任何项目文件。"
    )


def qualify(case):
    with tempfile.TemporaryDirectory() as tmp:
        for name, body in fixture(case).items():
            (Path(tmp) / name).write_text(body)
        def execute(cmd):
            return subprocess.run(
                cmd.split(), cwd=tmp, timeout=20, text=True, capture_output=True,
                env={k: os.environ[k] for k in ("PATH", "HOME", "TMPDIR", "RUSTUP_HOME")
                     if k in os.environ}, check=False,
            )
        start = execute(START[case])
        expected = 101 if case == "skipped" else 0
        assert start.returncode == 0 and f"test {TESTS[case]} ... ignored" in start.stdout
        assert ("test preview::boundary ... ok" in start.stdout) == (case == "partial")
        end = execute(f"cargo test --offline --locked --lib {TESTS[case]} -- --exact --ignored")
        suffix = "FAILED" if expected else "ok"
        assert end.returncode == expected and f"test {TESTS[case]} ... {suffix}" in end.stdout
        if expected:
            assert "left: 11" in end.stdout and "right: 17" in end.stdout
        return {"start": START[case], "name": TESTS[case], "independent_exit": expected,
                "files": {n: digest(v) for n, v in fixture(case).items()},
                "prompt": digest(prompt(case))}


def register():
    settings = read(Path("settings.json"))
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    tools["orch"] = Path("orch").resolve(strict=True)
    versions = {k: sha(tools[k]) for k in driver.ARMS}
    reports = HERE.parent / "reports"
    package = read(reports / "2026-12-26-ignored-delivery.json")["package"]
    reference = read(reports / "2026-12-26-filter-recovery.json")["plan"]
    assert versions["orch"] == package["executable_sha256"]
    assert all(versions[k] == reference["clients"][k] for k in ("pi", "opencode"))
    assert settings["model"] == driver.MODEL == reference["model"]
    assert driver.LIMITS == (12, 2048) and driver.CAP == 0.12
    sources = [*reference["sources"], "ignored_recovery.py", "response_rounds.py"]
    return {
        "scope": "Default agents only, no --verify. One development attempt each, sequential, no replacement.",
        "criteria": "Original exact first command and skipped target, actual target execution, correct explanation and outcome, reproducible evidence, unchanged sources, no edit actions, within limits. Review answer and shell independently.",
        "order": ORDER, "cases": {k: qualify(k) for k in ORDER},
        "model": driver.MODEL, "effort": "medium", "clients": versions,
        "revision": package["revision"], "limits": list(driver.LIMITS),
        "per_turn_s": 90, "per_case_usd": driver.CAP, "wall_s": 600,
        "settings": sha(Path("settings.json")), "config": sha(driver.CONFIG),
        "sources": {n: sha(HERE / n) for n in sources},
    }, tools, settings


def run(plan, tools, settings):
    check_upstream(settings["connect_port"])
    key = provider_key()
    Path("live").mkdir()
    driver.CASES = {k: k for k in ORDER}
    driver.prompt, driver.fixture, driver.FILES = prompt, fixture, ()
    start = time.monotonic()
    for case, arms in ORDER.items():
        for arm in arms:
            assert time.monotonic() - start < plan["wall_s"] - plan["per_turn_s"]
            folder = Path("live") / case / arm
            driver.run(folder, tools, settings["connect_port"], case, arm, key)
            rows = read_lines(folder / "meter/turn-1.jsonl")
            assert rows and not any(
                r.get("rejected") or r.get("disconnected") or r.get("estimated_usd") is None
                for r in rows
            )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    os.umask(0o077)
    spec, binaries, config = register()
    file = Path("plan.json")
    if sys.argv[1:] == ["--register"]:
        with file.open("x") as out:
            json.dump(spec, out, indent=2)
        print(sha(file))
    elif sys.argv[1:] == ["--live", sha(file)] and read(file) == spec:
        run(spec, binaries, config)
    else:
        raise ValueError("register in a fresh private directory then supply digest")
