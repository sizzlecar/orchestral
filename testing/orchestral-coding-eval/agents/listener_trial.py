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
runner, goal, cli, baseline = map(Path, sys.argv[1:5])
old = read(goal / "155net-a-settings/settings.json")
stage = read(goal / "formal-a-155/plan.json")
suite = read(CATALOG)
name = "instructions-empty-override"
(task,) = [t for t in suite["tasks"] if t["id"] == name]
assert not task["inspect_first"] and suite["base_commit"] == stage["base"]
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
order = ["orch", "pi", "baseline", "opencode"]

old["cap"] = 0.20
package = read(baseline.parents[1] / "results/verified.json")
assert sha(baseline) == package["executable_sha256"]
assert (
    package == read(HERE.parent / "reports/2026-12-26-ignored-delivery.json")["package"]
)
old["tools"]["orch"] = str(baseline)
old["identities"]["orch"] = {
    "sha256": sha(baseline),
    "version": subprocess.check_output([baseline, "--version"], text=True).strip(),
}
new = json.loads(json.dumps(old))
assert sha(cli) != sha(baseline)
new["tools"]["orch"] = str(cli)
new["identities"]["orch"] = {
    "sha256": sha(cli),
    "version": subprocess.check_output([cli, "--version"], text=True).strip(),
}
cwd = Path.cwd()
assert not any((p / ".git").exists() for p in [cwd, *cwd.parents])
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
    "1200",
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
    "scope": "One shared A repair each, no replacement or stage credit. Contrast last release and an isolated macOS network description. Require on-time delivery, independent target and regression, post-edit named execution and accurate scope. Check whether the old extra listener failures recur, with no lost required verification. Compare total time only as a diagnostic.",
    "tasks": [name],
    "order": order,
    "configs": configs,
    "base": stage["base"],
    "catalog": sha(CATALOG),
    "suite": SUITE,
    "runner": sha(runner),
    "driver": sha(Path(__file__)),
    "base_release": package["revision"],
    "patch": sha(Path("notice.patch")),
    "sources": {k: sha(HERE / k) for k in NATIVE},
    "limits": list(A_LIMITS),
    "model": old["model"],
    "reasoning": "medium",
    "budget_usd": old["cap"],
    "wall": 1200,
    "requests": 48,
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
