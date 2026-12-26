"""Run only the registered D20 case, with the same harness and a different executable."""

import sys
from pathlib import Path

from exercises import HERE, Campaign, attempt, limits, practice, save, sha, tally
from meter import check_upstream
from report_triplet import REG, read

orig, repo, binary = map(Path, sys.argv[1:4])
assert sha(orig / "registration.json") == REG
base = read(orig / "registration.json")
settings = read(orig / "settings.json")
assert sha(orig / "settings.json") == base["settings"]
cfg = orig / "live/config-32.yaml"
assert sha(cfg) == read(orig / "live/plan.json")["campaign"]["config"]["32"]
for name, identity in base["sources"].items():
    assert sha(HERE / name) == identity
s = Path("settings.json").resolve()
settings["tools"]["orch"] = str(binary)
settings["identities"]["orch"]["sha256"] = sha(binary)
settings["cap"] = 0.10
case = practice.TASKS["D20"]
if len(sys.argv) == 4:
    assert not s.exists()
    save(s, settings)
assert read(s) == settings
campaign = Campaign({32: s}, 2150)
campaign.verify_binaries()
plan = {
    "scope": "One follow-up with changed Orch binary. No new peer attempts or stage credit. Require all turns to pass independent checks, submitted tests to detect the timeout fault, and preserved user changes. Record any shift in time and first-request uncached input. No retries.",
    "prior": REG,
    "settings": sha(s),
    "roster": settings["identities"],
    "model": settings["model"],
    "config": sha(cfg),
    "limits": limits(case),
    "seconds": 2150,
    "cap": 0.10,
    "driver": sha(Path(__file__)),
    "patch": sha(repo),
}
if len(sys.argv) == 4:
    save(Path("plan.json"), plan)
    print(sha(Path("plan.json")))
    sys.exit()
assert (
    sha(Path("plan.json")) == sys.argv[4]
    and read(Path("plan.json"))["settings"] == plan["settings"]
)
assert read(Path("plan.json")) == {**plan, "limits": list(limits(case))}
check_upstream(None)
campaign.admit(600, 3, 1)
folder = Path("D20-1-orch").resolve()
result = attempt(case, None, folder, s, "orch", cfg, campaign=campaign)
result["usage"] = tally(folder / "meter", len(result["turns"]), campaign.model, set())
save(folder / "result.json", result)
print(result["status"], result["usage"]["issues"], campaign.spent)
