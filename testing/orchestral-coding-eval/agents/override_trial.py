import json
import os
import subprocess
import sys
from pathlib import Path

from a_campaign import A_LIMITS, CATALOG, NATIVE, STAGE_CATALOG, SUITE
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import check_upstream, route
from native import native_steps, provider_key

if not __debug__:
    raise RuntimeError("assertions required")
os.umask(0o077)
runner, goal, cli = map(Path, sys.argv[1:4])
two_turn = sys.argv[4:-1] == ["--resume"]
assert two_turn or not sys.argv[4:-1]
old = read(goal / "155net-a-settings/settings.json")
stage = read(goal / "formal-a-155/plan.json")
suite = read(CATALOG)
name = "instruction-budget-contract" if two_turn else "instructions-empty-override"
(task,) = [t for t in suite["tasks"] if t["id"] == name]
assert task["inspect_first"] is two_turn and suite["base_commit"] == stage["base"]
assert (
    subprocess.check_output([runner, "suite-digest"], text=True).strip()
    == SUITE
    == stage["suite"]
    and sha(CATALOG) == stage["catalog"] == STAGE_CATALOG
)
assert (
    list(A_LIMITS) == stage["limits"]
    and old["limits"] == list(A_LIMITS[1:])
    and old["model"] == stage["model"] == "gpt-6-luna"
)
assert old["identities"] == stage["clients"]
order = ["orch", "pi", "opencode"] if two_turn else ["opencode", "orch", "pi"]

old["cap"] = 0.18
new = json.loads(json.dumps(old))
package = read(cli.parents[1] / "results/verified.json")
assert sha(cli) == package["executable_sha256"]
new["tools"]["orch"] = str(cli)
new["identities"]["orch"] = {
    "sha256": sha(cli),
    "version": subprocess.check_output([cli, "--version"], text=True).strip(),
}
cwd = Path.cwd()
assert not any((p / ".git").exists() for p in [cwd, *cwd.parents])
# Admission reserves 31 seconds of meter drain per turn in addition to the
# client deadline. Leave room for prebuild and both independent controls.
wall = 1500 if two_turn else 1200
configs = {}
args = [
    runner,
    "run",
    "--repo",
    HERE.parents[2],
    "--output",
    cwd / "jobs",
    "--timeout-secs",
    "165",
    "--warm-dependencies",
    "--repetitions",
    "1",
    "--metered-stage-seconds",
    str(wall),
    "--task",
    name,
]
for arm in order:
    client = "orch" if arm == "baseline" else arm
    opts = old if arm == "baseline" else new
    assert sha(Path(opts["tools"][client])) == opts["identities"][client]["sha256"]
    settings = cwd / (arm + ".settings.json")
    config = cwd / (arm + ".json")
    definition = {
        "name": arm,
        "model": old["model"],
        "requests_per_turn": 12,
        "argv": [
            sys.executable,
            "-B",
            str(HERE / "native.py"),
            "launch",
            str(settings),
            client,
            "{config}",
            "{session_id}",
            "{prompt}",
        ],
    }
    for file, content in ((settings, opts), (config, definition)):
        if sys.argv[-1] == "--register":
            assert not file.exists()
            save(file, content)
        assert read(file) == content
    configs[arm] = {
        "config": sha(config),
        "settings": sha(settings),
        "client": opts["identities"][client],
        "steps": native_steps(client, 12),
    }
    args.extend(["--agent-config", config])
plan = {
    "scope": "Two-turn A diagnostic. One attempt per client. Inspect only before restart, then verify both modules by independent F2P/P2P and check claims against actual commands. No replacements or stage credit."
    if two_turn
    else "One shared A repair per client. Check prior workspace denials, Git retries, direct named validation after edit and accurate answer, independent F2P/P2P and scope. No replacements, no stage credit.",
    "tasks": [name],
    "order": order,
    "configs": configs,
    "base": stage["base"],
    "catalog": sha(CATALOG),
    "suite": SUITE,
    "runner": sha(runner),
    "driver": sha(Path(__file__)),
    "revision": package["revision"],
    "sources": {k: sha(HERE / k) for k in NATIVE},
    "limits": list(A_LIMITS),
    "model": old["model"],
    "reasoning": "medium",
    "budget_usd": old["cap"],
    "wall": wall,
    "requests": 72 if two_turn else 36,
    "route": route(old.get("connect_port")),
    "original": sha(goal / "formal-a-155/plan.json"),
}
p = cwd / "plan.json"
if sys.argv[-1] == "--register":
    assert not p.exists()
    save(p, plan)
    print(sha(p))
else:
    assert (
        sha(p) == sys.argv[-1]
        and read(p) == plan
        and not (cwd / "jobs").exists()
        and not (cwd / "ledger.jsonl").exists()
    )
    assert provider_key()
    check_upstream(old.get("connect_port"))
    ret = subprocess.run(args, check=False)
    save(cwd / "exit.json", {"runner_exit": ret.returncode})
    sys.exit(ret.returncode)
