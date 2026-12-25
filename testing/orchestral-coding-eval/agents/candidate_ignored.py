"""Run just the two opt-in Unix command probes with the shipped CLI, in a disposable build."""

import argparse
import importlib.util
import json
import os
import shutil
import subprocess
import tarfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from c_replay_audit import DRIVER, REFERENCE, confirm, inventory, read, save, sha

REPORTS = REFERENCE.parent
CASES = ("C01", "C03")


def run(package, work):
    record = read(REPORTS / "2026-12-26-candidate-discovery.json")
    meta = record["package"]
    prior = read(REFERENCE)
    assert sha(DRIVER) == prior["driver"] == record["selected"]["driver"]
    tests = inventory(prior["rows"])
    spec = importlib.util.spec_from_file_location("frozen_replay", DRIVER)
    replay = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(replay)
    replay.ROOT = work / "src"
    source = package / "orchestral-0.6.0-source.tar.gz"
    assert sha(source) == record["source"]
    with tarfile.open(source) as archive:
        for item in archive:
            if item.isfile():
                path = replay.ROOT / item.name
                assert path.resolve().is_relative_to(replay.ROOT)
                assert archive.extractfile(item).read() == path.read_bytes(), item.name
    prod = package / meta["archive"].removesuffix(".tar.gz") / "orchestral"
    assert sha(prod) == meta["executable_sha256"]
    (binary,) = [
        Path(r["executable"]).resolve()
        for r in map(json.loads, (work / "cli.jsonl").read_text().splitlines())
        if r.get("executable")
        and r["profile"]["test"]
        and r["target"]["name"] == "agent_live_e2e"
    ]
    target = work / "target/debug"
    assert binary.parent == target / "deps" and not target.is_symlink()
    cli = target / "orchestral"
    assert str(cli).encode() in binary.read_bytes() and not cli.is_symlink()

    def names(*flags):
        return [
            s.removesuffix(": test")
            for s in subprocess.check_output(
                [binary, "--list", *flags], text=True
            ).splitlines()
            if s.endswith(": test")
        ]

    all_tests = names()
    ignored = names("--ignored")
    for case in CASES:
        (name,) = tests[case]
        assert ignored.count(name) == 1
        assert replay.CASES[case] == [(replay.CLI, name.split("::")[-1])]
    backup = target / "orchestral.before-replay"
    assert cli.is_file() and not backup.exists() and not backup.is_symlink()
    initial = sha(cli)
    logs = work / "ignored"
    logs.mkdir()

    def check(key):
        case, i = key
        (name,) = tests[case]
        path = logs / f"{case}-{i}.log"
        result = replay.run(binary, all_tests, name.split("::")[-1], path)
        verified = (
            result["ok"] and result["test"] == name and confirm(path.read_text(), name)
        )
        return dict(case=case, repetition=i, verified=verified, log=sha(path), **result)

    cli.rename(backup)
    try:
        shutil.copy2(prod, cli)
        assert sha(cli) == meta["executable_sha256"]
        with ThreadPoolExecutor(max_workers=5) as workers:
            rows = list(workers.map(check, [("C03", i) for i in range(1, 6)]))
        rows[:0] = [check(("C01", i)) for i in range(1, 6)]
        assert sha(cli) == meta["executable_sha256"]
    finally:
        os.replace(backup, cli)
    assert sha(cli) == initial
    return {
        "scope": "C01 and C03 only. Fixed local responses, one CLI workspace per Rust process. No peer or task credit.",
        "source": meta["revision"],
        "source_archive": sha(source),
        "package": sha(prod),
        "harness": sha(binary),
        "replay": sha(DRIVER),
        "driver": sha(Path(__file__)),
        "rg": sha(Path(shutil.which("rg"))),
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("work", type=Path)
    args = parser.parse_args()
    result = run(args.package.resolve(), args.work.resolve())
    save(args.work / "ignored.json", result)
    assert all(r["verified"] for r in result["rows"])
