"""Reconcile restricted Oracle trial locks, original sources, rewards and exits."""

import argparse
import hashlib
import json
from pathlib import Path

from harbor.publisher.packager import Packager

from phase_network import SERVICE_VERIFIERS, archive_options, policy_for, service_policy
from qualification_report import check
from qualify_terminal import oracle_exit, tree_hash
from verifier_evidence import reference_tests


def read(path):
    return json.loads(path.read_text())


def failed_control(path, name):
    data = read(path)
    if data["task_name"] != name or data["agent_info"]["name"] != "oracle":
        raise ValueError("unidentified failure")
    return {
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "oracle_exit": oracle_exit(path)
        if (path.parent / "agent/oracle.txt").is_file()
        else None,
        "reward": (data.get("verifier_result") or {}).get("rewards"),
        "exception": (data.get("exception_info") or {}).get("exception_type"),
    }


def validate_lock(path, target, digest, cache=None, *, clients=None):
    lock = read(path.with_name("lock.json"))
    config = read(path)["config"]
    environment = config["environment"]
    verifier = config["verifier"]
    if cache is not None:
        if verifier.get("import_path") != "verifier_cache:CachedDownloads":
            raise ValueError("unexpected archive loader")
        _, expected = archive_options(Path(verifier["kwargs"]["cache"]))
        if cache != expected or set(verifier["kwargs"]) != {"cache"}:
            raise ValueError("unexpected archive inputs")
    elif verifier.get("import_path") or verifier.get("kwargs"):
        raise ValueError("unexpected custom verifier")
    if (
        lock["task"]["digest"] != digest
        or lock["task"]["name"] != target.name
        or lock["task"]["type"] != "local"
        or Path(config["task"]["path"]).resolve() != target
        or config["install_only"]
        or config["extra_instruction_paths"]
        or config["extra_instructions"]
        or verifier["disable"]
        or verifier["max_timeout_sec"] is not None
        or verifier["override_timeout_sec"] is not None
        or any(
            value not in (None, 1.0)
            for key, value in config.items()
            if key.endswith("_multiplier")
        )
        or environment["type"] != "docker"
        or environment["extra_allowed_hosts"]
        or environment["extra_docker_compose"]
        or (environment["mounts"] or [])
        != (
            [
                {
                    "type": "bind",
                    "source": str(clients),
                    "target": "/opt/clients",
                    "read_only": True,
                }
            ]
            if clients
            else []
        )
        or environment["kwargs"]
        or environment["force_build"]
        or any(
            key.startswith("override_") and value is not None
            for key, value in environment.items()
        )
    ):
        raise ValueError(f"unexpected configuration in {path.parent.name}")


def select_slots(original, reserves, clean):
    slots = {}
    for name in original:
        candidates = [t["name"] for t in reserves if t["replaces"] == name]
        if name in clean:
            slots[name] = name
        elif candidates and candidates[0] in clean:
            # Later alternatives require a recorded exclusion first.
            slots[name] = candidates[0]
    if len(set(slots.values())) != len(slots):
        raise ValueError("an environment cannot qualify two slots")
    return slots


def report(source, baseline, folders, variants, reserves=None):
    suite = Path(__file__).with_name("terminal-tasks.json")
    manifest = read(baseline)
    if manifest["suite_sha256"] != hashlib.sha256(suite.read_bytes()).hexdigest():
        raise ValueError("different task manifest")
    builds = [t["environment"] for t in manifest["tasks"]] + [read(p) for p in variants]
    definitions = {t["name"]: t for t in read(suite)[0]["tasks"]}
    reserved = Path(__file__).with_name("terminal-reserve.json")
    replacements = read(reserved)[0]["tasks"]
    extra = {t["name"]: t for t in replacements}
    rows, failures, pending = [], [], []
    seen = set()
    for root in folders:
        root = root.resolve()
        for name, control in read(root / "controls.json").items():
            target = root / "tasks" / name
            if name not in definitions and (not reserves or name not in extra):
                raise ValueError("unexpected terminal task")
            policy = policy_for(name)
            service = control.get("service") or {}
            if service and service != service_policy(name):
                raise ValueError("unexpected verifier or handoff policy")
            (build,) = [b for b in builds if b["built"] == control["source"]]
            trials = control["trials"]
            cache = control.get("verifier_cache")
            if (
                control["built"] != tree_hash(target)
                or control["agent"] != policy
                or not 1 <= len(trials) <= 3
                or [t["job"] for t in trials]
                != [f"{name}-{i}" for i in range(1, len(trials) + 1)]
            ):
                raise ValueError("changed network, task or schedule")
            digest, _ = Packager.compute_content_hash(target)
            digest = "sha256:" + digest.removeprefix("sha256:")
            paths = []
            for trial in trials:
                (path,) = (root / "jobs" / trial["job"]).glob("*/result.json")
                validate_lock(path, target, digest, cache)
                paths.append(path)
            if not all(t["pass"] for t in trials):
                failures.append(
                    {
                        "task": name,
                        "image": build["id"],
                        "lock_digest": digest,
                        "verifier_cache": cache,
                        "receipts": [failed_control(path, name) for path in paths],
                    }
                )
                continue
            if len(paths) < 3:
                pending.append({"task": name, "trials": len(paths)})
                continue
            identity = (name, build["id"], bool(service))
            if identity in seen:
                raise ValueError("duplicate environment")
            seen.add(identity)
            row = check(
                source if name in definitions else reserves,
                definitions.get(name) or extra[name],
                target,
                {**build, "built": control["built"]},
                paths,
                policy=policy,
                service=service,
            )
            row.update(
                test_runs=reference_tests([path.parent for path in paths]),
                policy=policy,
                source_build=control["source"],
                lock_digest=digest,
                verifier_cache=cache,
                service=service,
                eligible=bool(
                    row["clean_execution"]
                    and not row["variant"]
                    and (name not in SERVICE_VERIFIERS or service)
                ),
            )
            rows.append(row)
    clean = {r["task"] for r in rows if r["eligible"]}
    slots = select_slots(definitions, replacements, clean)
    return {
        "reserve_sha256": hashlib.sha256(reserved.read_bytes()).hexdigest(),
        "qualified_slots": slots,
        "scope": "Local ARM64 network controls. Only unmodified dependency sets with clean Oracle exits count in clean_tasks.",
        "baseline_sha256": hashlib.sha256(baseline.read_bytes()).hexdigest(),
        "suite_sha256": manifest["suite_sha256"],
        "clean_tasks": sorted(clean),
        "outstanding": sorted(definitions.keys() - slots.keys()),
        "failed_series": failures,
        "pending_series": pending,
        "tasks": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("folders", type=Path, nargs="+")
    parser.add_argument("--variant", type=Path, action="append", default=[])
    parser.add_argument("--reserves", type=Path)
    args = parser.parse_args()
    print(
        json.dumps(
            report(
                args.source, args.baseline, args.folders, args.variant, args.reserves
            ),
            indent=2,
        )
    )
