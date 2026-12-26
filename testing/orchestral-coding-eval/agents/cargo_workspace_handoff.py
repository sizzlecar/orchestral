"""Warm the public workspace in two clean directories and hand it to separate CLIs."""

import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

import cargo_handoff as probe
from exercises import HERE, save, sha
from verification_sensitivity import BASE

CHECK = "cargo test --offline --locked -p orchestral-project-instructions-fs --test discovery"


def run(cli, folder):
    folder.mkdir()
    root, env = probe.prepare(folder, probe.SETTINGS)
    (root / "src/lib.rs").unlink()
    (root / "src").rmdir()
    (root / "Cargo.toml").unlink()
    archive = folder / "source.tar"
    subprocess.run(
        ["git", "archive", "--format=tar", "--output", archive, BASE],
        cwd=HERE.parents[2],
        check=True,
    )
    subprocess.run(["tar", "-xf", archive], cwd=root, check=True)
    (root / "target/cargo-home/registry").symlink_to(Path.home() / ".cargo/registry")

    def terminal():
        result = subprocess.run(
            CHECK.split(),
            cwd=root,
            env=env,
            check=True,
            capture_output=True,
            text=True,
            timeout=150,
        )
        assert "5 passed; 0 failed" in result.stdout
        return len(re.findall(r"Compiling ", result.stderr))

    warm = terminal()
    assert warm > 1 and terminal() == 0
    exe = folder / "orchestral"
    shutil.copy2(cli, exe)
    cfg = folder / "configs/orchestral.cli.yaml"
    cfg.parent.mkdir()
    settings = yaml.safe_load((cli.parent / "configs/orchestral.cli.yaml").read_bytes())
    settings["tools"]["max_inline_output_bytes"] = 16384
    cfg.write_text(yaml.safe_dump(settings))

    def artifacts():
        return {
            p.name: sha(p)
            for p in (root / "target/debug/deps").glob("discovery-*")
            if p.suffix == ""
        }

    before = artifacts()
    assert len(before) == 1
    text, ms = probe.invoke(exe, root, env, CHECK)
    after = artifacts()
    assert (
        "5 passed; 0 failed" in text
        and len(re.findall(r"test \S+ \.\.\. ok", text)) == 5
    ), text[:400]
    return {
        "source": sha(archive),
        "config": sha(cfg),
        "binary": sha(exe),
        "ms": ms,
        "before": before,
        "after": after,
        "warm": warm,
        "compiled": len(re.findall("Compiling ", text)),
        "test_status": re.search(
            r"test result: ok. 5 passed; 0 failed; [^\n]+", text
        ).group(),
        "cargo": re.search(r"Finished [^\n]+? in [0-9.]+s", text).group(),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    old, new, out = map(Path, sys.argv[1:])
    results = []
    for cli in [old, new]:
        with tempfile.TemporaryDirectory() as tmp:
            results.append(run(cli.resolve(), Path(tmp).resolve() / "case"))
    save(
        out,
        {
            "driver": sha(Path(__file__)),
            "helper": sha(Path(probe.__file__)),
            "base": BASE,
            "check": CHECK,
            "scope": "Two independent archives. Each warmed twice by the terminal with exported settings. Same five discovery tests, no model calls. One trial per CLI, not a stage score.",
            "rows": results,
        },
    )
