"""Exercise a selected half of the C scenarios with a packaged CLI, then independently verify each exact test receipt."""

import argparse
import importlib.util
import os
import shutil
import subprocess
import tarfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from candidate_ci_coverage import DRIVER, REPORTS, confirm, names, read, sha
from exercises import save

COMMANDS = ("C01", "C02", "C03", "C04", "C05", "C06")
GROUPS = ("C07", "C08", "C09", "C10", "C11", "C12")
DELIVERY = REPORTS / "2026-12-26-ignored-delivery.json"


def identify(package, work):
    meta = read(DELIVERY)
    manifest = package / "SHA256SUMS"
    assert sha(manifest) == meta["manifest_sha256"]
    subprocess.run(
        ["shasum", "-a", "256", "-c", manifest.name], cwd=package, check=True
    )
    identity = read(package / "results/verified.json")
    assert identity == meta["package"]
    prod = package / identity["archive"].removesuffix(".tar.gz") / "orchestral"
    assert sha(prod) == identity["executable_sha256"]
    source = package / "orchestral-0.6.0-source.tar.gz"
    root = work / "src"
    with tarfile.open(source) as archive:
        files = {m.name: m for m in archive if m.isfile()}
        assert files.keys() == {
            "orchestral-0.6.0/" + p.relative_to(root).as_posix()
            for p in root.rglob("*")
            if p.is_file()
        }
        for name, member in files.items():
            path = root / name.split("/", 1)[1]
            assert path.resolve() == path
            assert archive.extractfile(member).read() == path.read_bytes()
    return prod, {
        "revision": identity["revision"],
        "cli": sha(prod),
        "source": sha(source),
        "driver": sha(DRIVER),
        "audit": sha(Path(__file__)),
        "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
    }


def inventory(groups=GROUPS):
    return {n: v for n, v in names().items() if v[0] in groups}


def run(prod, work, groups):
    targets = work / "target"
    assert targets.resolve() == targets
    os.environ["CARGO_TARGET_DIR"] = str(targets)
    spec = importlib.util.spec_from_file_location("replay", DRIVER)
    replay = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(replay)
    replay.ROOT = work / "src"
    selected = inventory(groups)
    builds = {}
    for case in groups:
        for key, short in replay.CASES[case]:
            if key not in builds:
                builds[key] = replay.build(*key)
    binaries = {}
    for (package, target), (binary, tests) in builds.items():
        label = package.replace("-", "_") if target in ("lib", "bin") else target
        assert Path(binary).resolve().parent == targets / "debug/deps"
        binaries[label] = (Path(binary), tests)
    assert set(binaries) == {target for _, target in selected.values()}
    cli = targets / "debug/orchestral"
    assert str(cli).encode() in binaries["agent_live_e2e"][0].read_bytes()
    assert cli.is_file() and cli.resolve() == cli and not cli.samefile(prod)
    logs = work / "logs"
    logs.mkdir()
    backup = logs / "original"
    cli.rename(backup)
    rows = []
    try:
        shutil.copy2(prod, cli)

        def execute(job):
            case, rep, name, target = job
            assert sha(cli) == sha(prod)
            short = name.split("::")[-1]
            log = logs / f"{case}-{rep}-{short}.log"
            check = replay.run(*binaries[target], short, log)
            print(case, rep, name, check["ok"], flush=True)
            return {"case": case, "rep": rep, **check}

        for case in groups:
            jobs = [
                (case, rep, name, target)
                for rep in range(1, 6)
                for name, (group, target) in selected.items()
                if group == case
            ]
            if case == "C03":
                # Each sleep uses its own process, workspace and local server.
                with ThreadPoolExecutor(max_workers=5) as pool:
                    rows.extend(pool.map(execute, jobs))
            else:
                rows.extend(map(execute, jobs))
    finally:
        backup.replace(cli)
    save(
        work / "receipt.json",
        {"harnesses": {k: sha(v[0]) for k, v in binaries.items()}, "rows": rows},
    )


def audit(logs, receipt, groups=GROUPS):
    tests = inventory(groups)
    keys = {
        (case, rep, name) for name, (case, _) in tests.items() for rep in range(1, 6)
    }
    rows = []
    expected = set()
    for row in receipt["rows"]:
        case, rep, name = row["case"], row["rep"], row["test"]
        assert type(rep) is int and type(row["ms"]) is int and row["ms"] >= 0
        if case == "C01":
            assert row["ms"] <= 2000
        keys.remove((case, rep, name))
        path = logs / f"{case}-{rep}-{name.split('::')[-1]}.log"
        assert path not in expected and not path.is_symlink()
        expected.add(path)
        text = path.read_text()
        assert row["ok"] is True and confirm(text, name)
        rows.append({**row, "sha256": sha(path), "output": text})
    assert not keys and expected == set(logs.iterdir())
    assert set(receipt["harnesses"]) == {target for _, target in tests.values()}
    return {"harnesses": receipt["harnesses"], "rows": rows}


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("work", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--run", action="store_true")
    parser.add_argument(
        "--commands", action="store_true", help="select C01–06 instead of C07–12"
    )
    args = parser.parse_args()
    groups = COMMANDS if args.commands else GROUPS
    label = "C01–06" if args.commands else "C07–12"
    work = args.work.resolve(strict=True)
    prod, meta = identify(args.package.resolve(strict=True), work)
    if args.run:
        run(prod, work, groups)
        save(work / "identity.json", meta)
    assert read(work / "identity.json") == meta
    save(
        args.output,
        {
            "scope": f"Orch local named {label} only. No other scenario, peer or live-model credit.",
            **meta,
            **audit(work / "logs", read(work / "receipt.json"), groups),
        },
    )
