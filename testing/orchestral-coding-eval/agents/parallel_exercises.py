"""Run independent B or D tasks concurrently under a single registered campaign cap."""

import argparse
import fcntl
import json
import os
import shutil
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import exercises
from exercise_stage import Campaign, Stop, match_registration, reconcile, stage_contract
from exercises import holdout, limits, practice, save, sha, verify_stage_files
from meter import reservation
from parallel_schedule import streams
from score import read_lines, tally


def repository_revision(repo, revision):
    # git archive silently scopes the output to the current subdirectory.
    prefix = practice.git(repo, "rev-parse", "--show-prefix").strip()
    commit = (
        practice.git(repo, "rev-parse", "--verify", revision + "^{commit}")
        .decode()
        .strip()
    )
    if prefix or commit != revision:
        raise ValueError(
            "the source checkout must be the root of the pinned repository"
        )
    return commit


def prior_exposure(folder, registered, spec):
    old = json.loads((folder / "plan.json").read_text())
    if (
        match_registration(old, registered) != spec["registration"]
        or not (folder / "parallel-stop.json").is_file()
    ):
        raise ValueError("missing stopped campaign or mismatched registration")
    calls = [
        r
        for f in folder.glob("*/meter/turn-*.jsonl")
        for r in read_lines(f)
        if "reserved_usd" in r
    ]
    ledger = folder / "ledger.jsonl"
    reservations = [r["id"] for r in read_lines(ledger) if r["phase"] == "reserve"]
    index = {c["id"]: c for c in calls}
    if len(calls) != len(index) or set(index) != set(reservations):
        raise ValueError("unmatched prior charges")
    cost = reconcile(ledger, [index[k] for k in reservations], spec["usd_cap"])
    return {
        "ledger": sha(ledger),
        "requests": len(calls),
        "usd": cost,
        "started": old["campaign"]["started"],
    }


class Worker:
    """Delegate admission and client execution to the original driver."""

    def __init__(self, campaign, prior=None, headroom=0, limit=0):
        self.campaign = campaign
        self.prior, self.headroom, self.limit = prior, headroom, limit

    def before(self, settings, seconds, turns):
        self.campaign.before(settings, seconds, turns)
        if self.prior:
            # Allow the worst case for every in-flight worker before admitting
            # another turn. The native meter also enforces its shared hard cap.
            charges = {}
            if self.campaign.ledger.exists():
                with self.campaign.ledger.open() as stream:
                    fcntl.flock(stream, fcntl.LOCK_SH)
                    charges = {r["id"]: r["usd"] for r in map(json.loads, stream)}
            if (
                self.prior["requests"] + len(charges) + self.headroom > self.limit
                or self.prior["usd"]
                + sum(charges.values())
                + self.headroom * reservation(self.campaign.model, 4096)
                > self.campaign.cap
            ):
                raise Stop(
                    "insufficient remaining campaign budget after infrastructure loss"
                )

    def settle(self, meter, turn):
        # The native meter locks the shared ledger for every admission. Other
        # processes may be streaming. Validate this turn's exact subledger here,
        # then validate the global sequence and exposure after the last worker.
        path = meter / f"turn-{turn}.jsonl"
        cleanup = json.loads(path.with_suffix(".cleanup").read_text())
        if (
            cleanup["campaign_exhausted"] is not False
            or cleanup["metering_complete"] is not True
        ):
            raise Stop("budget exhausted or incomplete metering")
        calls = sorted(read_lines(path), key=lambda r: r["index"])
        paid = [r for r in calls if "reserved_usd" in r]
        if not paid:
            raise Stop("no metered calls")
        ids = {r["id"] for r in paid}
        with self.campaign.ledger.open() as ledger:
            fcntl.flock(ledger, fcntl.LOCK_SH)
            events = [r for r in map(json.loads, ledger) if r["id"] in ids]
        from native_evidence import ledger_check

        ledger_check(events, paid, self.campaign.cap)
        for field in ("provider_request_id", "response_id"):
            if len({r[field] for r in paid if r.get(field)}) != len(paid):
                raise Stop("missing or duplicate upstream identity")


def execute(options):
    started, wall = time.monotonic(), time.time()
    root, registered = options.output.resolve(), options.registered.resolve()
    meta = json.loads(registered.read_text())
    spec = meta["campaign"]
    order = meta["order"]
    lanes = streams(order)
    if bool(options.holdout) != order[0][0].startswith("B"):
        raise ValueError("invalid panel")
    cases = holdout(options.holdout) if options.holdout else practice.TASKS
    tasks = [cases[name] for name in meta["limits"]]
    settings = {
        k: (
            options.settings / ("settings-long.json" if k == 96 else "settings.json")
        ).resolve()
        for k in {limits(t)[1] for t in tasks}
    }
    campaign = Campaign(settings, spec["seconds"], start=started)
    campaign.verify_binaries()
    from stage_budget import CAPS, MODEL

    cap, hours = CAPS["B_local" if options.holdout else "D"]
    recovery = spec.get("continuation")
    repair = spec.get("cache_replacement")
    retained = set()
    launch = exercises.run_client
    if repair or options.cache_replacement:
        import repair_panel

        if (
            not repair
            or not options.cache_replacement
            or options.resume
            or options.voided
            or recovery
            or repair_panel.amendment(
                *options.cache_replacement, options.holdout, options.stage_a
            )
            != meta
        ):
            raise ValueError("different repair replacement registration")
        launch = repair_panel.launch
    elif recovery:
        from observer_continuation import amendment, restore

        if not options.resume or options.voided:
            raise ValueError("missing original campaign")
        prior_root, original = options.resume
        amended, prefix = amendment(prior_root, original, options.stage_a)
        if amended != meta:
            raise ValueError("unexpected change in resumed registration")
        retained = set(map(int, recovery["retained"]))
    elif options.resume or spec["contract"] != stage_contract(options.stage_a, spec):
        raise ValueError("different stage A contract")
    if (
        meta["holdout"] != (exercises.HOLDOUT if options.holdout else None)
        or meta["tasks"] != sha(practice.HERE / "tasks.json")
        or spec["settings"] != {str(n): sha(path) for n, path in settings.items()}
        or spec["clients"] != campaign.identities
        or spec["client_cargo_sha256"] != campaign.profile
        or spec["model"] != campaign.model
        or campaign.model != MODEL
        or spec["usd_cap"] != campaign.cap
        or campaign.cap != cap
        or spec["seconds"] != hours * 3600
        or [list(t) for t in exercises.plan(tasks, 5)] != order
        or meta["limits"] != {t["id"]: list(limits(t)) for t in tasks}
        or spec["max_requests"]
        != sum(
            len(cases[name]["turns"]) * limits(cases[name])[1] for name, _, _ in order
        )
    ):
        raise ValueError("changed registration")
    verify_stage_files(meta, registered.parent)
    spec["registration"] = match_registration(meta, registered)
    layout = {
        "lanes": lanes,
        "registration": spec["registration"],
        "runner": sha(Path(__file__)),
        "schedule": sha(Path(__file__).with_name("parallel_schedule.py")),
    }
    if not options.holdout:
        layout["repository"] = repository_revision(
            practice.REPO, practice.SUITE["revision"]
        )
    if options.voided or recovery or repair:
        prior = (
            (recovery or repair)["exposure"]
            if recovery or repair
            else prior_exposure(options.voided, registered, spec)
        )
        if not 0 < prior["started"] <= wall:
            raise ValueError("invalid prior start")
        campaign.deadline -= wall - prior["started"]
        layout["voided_exposure"] = prior
    if not options.live:
        print(json.dumps(layout, indent=2))
        return
    if sys.platform != "darwin" or json.loads(options.live.read_text()) != layout:
        raise ValueError("unexpected host or task assignment")
    root.mkdir()
    if repair:
        repair_panel.claim(options.cache_replacement[0], spec["registration"])
    for n in settings:
        config = f"config-{n}.yaml"
        shutil.copyfile(registered.parent / config, root / config)
    spec["started"] = (
        (recovery or repair)["exposure"]["started"] if recovery or repair else wall
    )
    save(root / "plan.json", meta)
    save(root / "parallel.json", layout)
    if recovery:
        from exercise_receipts import collect

        restore(prior_root, root, campaign, meta, prefix)
        previous = collect(root, options.holdout, registered)
        if previous["recorded"] != len(retained) or any(
            r["usage"]["issues"] for r in previous["attempts"]
        ):
            raise ValueError("cannot reproduce prior receipts")
    stopped = threading.Event()

    def run_lane(positions):
        guard = Worker(
            campaign,
            layout.get("voided_exposure"),
            len(lanes) * max(settings),
            repair["overall_request_cap"] if repair else spec["max_requests"],
        )
        seen = set()
        try:
            for i in positions:
                if i in retained:
                    continue
                if stopped.is_set():
                    return
                verify_stage_files(meta, root)
                name, rep, client = order[i]
                task = cases[name]
                if task.get("fixture") == "repo":
                    repository_revision(practice.REPO, layout["repository"])
                seconds, requests, _ = limits(task)
                campaign.admit(seconds, len(task["turns"]), 3 - i % 3)
                output = root / f"{name}-{rep}-{client}"
                record = {
                    "position": i,
                    "order": order[i],
                    "start_ns": time.monotonic_ns(),
                    "wall": time.time(),
                    "load": os.getloadavg(),
                    "disk_free": shutil.disk_usage(root).free,
                }
                result = exercises.attempt(
                    task,
                    options.holdout,
                    output,
                    settings[requests],
                    client,
                    root / f"config-{requests}.yaml",
                    launch=launch,
                    campaign=guard,
                )
                record.update(end_ns=time.monotonic_ns(), load_end=os.getloadavg())
                save(output / "window.json", record)
                result["usage"] = tally(
                    output / "meter", len(result["turns"]), campaign.model, seen
                )
                save(output / "result.json", result)
                if result["usage"]["issues"]:
                    raise Stop("incomplete usage")
                print(name, rep, client, result["status"], flush=True)
        except BaseException:
            stopped.set()
            raise

    try:
        with ThreadPoolExecutor(max_workers=len(lanes)) as pool:
            list(pool.map(run_lane, lanes))
    except BaseException:
        save(
            root / "parallel-stop.json",
            {
                "planned": len(order),
                "finished": [
                    i
                    for i, (n, r, c) in enumerate(order)
                    if (root / f"{n}-{r}-{c}" / "window.json").exists()
                ],
            },
        )
        raise
    finally:
        if campaign.ledger.exists():
            shutil.copyfile(campaign.ledger, root / "ledger.jsonl")
    from exercise_receipts import collect

    report = collect(root, options.holdout, registered)
    if not report["metering_complete"]:
        raise Stop("unreconciled campaign")
    if repair:
        repair_panel.total_exposure(meta, report)
    save(root / "reconciled.json", report)


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("output", "registered", "stage_a", "settings"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--holdout", type=Path)
    parser.add_argument(
        "--cache-replacement",
        type=Path,
        nargs=3,
        metavar=("PRIOR_ROOT", "PRIOR_PLAN", "PRIVATE_CHECKS"),
    )
    parser.add_argument(
        "--resume", type=Path, nargs=2, metavar=("STOPPED_ROOT", "ORIGINAL_PLAN")
    )
    parser.add_argument(
        "--voided",
        type=Path,
        help="retain the charges and deadline of an independently confirmed infrastructure loss",
    )
    parser.add_argument(
        "--live", type=Path, help="previously generated task assignment"
    )
    execute(parser.parse_args())
