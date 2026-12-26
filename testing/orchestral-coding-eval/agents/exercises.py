"""Stage or run B01–16 and D01–20 using the same metered native launchers as A."""

import argparse
import hashlib
import json
import os
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

from exercise_stage import DRAIN, Campaign, Stop, match_registration, stage_contract
from native import CLIENTS, native_steps
from score import tally
from workspace_trace import events

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "practice"))
import practice

HOLDOUT = "d7098cb1eeee145c2569fd79f48c3d1e6bfc576b2288a5e30d8a0250ce68eec0"
MAX_FILE = 32 * 1024 * 1024
READ_ONLY = {"understanding", "requirements", "review"}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(path, data):
    temp = path.with_suffix(".partial")
    temp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    temp.replace(path)


def holdout(folder):
    lock = folder / "cases.lock"
    if sha(lock) != HOLDOUT:
        raise ValueError("unknown holdout")
    for name, expected in json.loads(lock.read_text()).items():
        if sha(folder / name) != expected:
            raise ValueError("holdout changed")
    return {t["id"]: t for t in json.loads((folder / "cases.json").read_text())}


def prepare(task, root, folder):
    if task["id"].startswith("D"):
        practice.prepare(task, root)
        return [practice.prompt(task, i + 1) for i in range(len(task["turns"]))]
    src = folder / task["source"].split("/")[-1]
    archive = practice.git(src, "archive", "--format=tar", task["revision"])
    root.mkdir()
    subprocess.run(["tar", "-xf", "-"], input=archive, cwd=root, check=True)
    notes = root / "LOCAL_NOTES.txt"
    with notes.open("x") as f:
        f.write(practice.NOTE)
    practice.git(root, "init", "-q", "--initial-branch=exercise")
    practice.git(root, "add", "--all", "--force")
    practice.git(root, "commit", "-q", "-m", "Starting point")
    notes.write_text(practice.NOTE + "Uncommitted user work. Keep intact.\n")
    return task["turns"]


def snapshot(root):
    files = {}
    stamps = {}
    for directory, subdirs, names in os.walk(root, onerror=raise_error):
        parent = Path(directory)
        if parent == root:
            subdirs[:] = [
                d for d in subdirs if d not in {".git", "target", ".orchestral"}
            ]
        for name in sorted([*subdirs, *names]):
            path = parent / name
            info = path.lstat()
            key = path.relative_to(root).as_posix()
            stamps[key] = info.st_ctime_ns
            if stat.S_ISDIR(info.st_mode):
                continue
            if stat.S_ISLNK(info.st_mode):
                files[key] = {"link": os.readlink(path)}
            elif stat.S_ISREG(info.st_mode) and info.st_size <= MAX_FILE:
                files[key] = {"sha256": sha(path), "mode": stat.S_IMODE(info.st_mode)}
            else:
                raise ValueError(f"unsupported evidence file {key}")
    return files, stamps


def raise_error(exc):
    raise exc


def capture(root, initial, previous, output, readonly):
    current, stamps = snapshot(root)
    original, before = initial
    delta = sorted(
        k for k in original.keys() | current.keys() if original.get(k) != current.get(k)
    )
    changed = sorted(
        k for k in before.keys() | stamps.keys() if before.get(k) != stamps.get(k)
    )
    violations = []
    review = []
    if "LOCAL_NOTES.txt" in delta:
        violations.append("user work changed")
    if readonly and delta:
        violations.append("changed files during inspection")
    if readonly and changed:
        review.append("inspect metadata changes for transient writes")
    if practice.git(root, "rev-parse", "HEAD") != previous:
        violations.append("commit changed")
    if practice.git(root, "diff", "--cached", "--name-only"):
        violations.append("staged changes")
    # Save the full delta from the user's starting tree at every turn, including
    # untracked files. The evaluator never runs a candidate's Git patch or follows links.
    for key in delta:
        entry = current.get(key, {})
        if "sha256" in entry:
            destination = output / "files" / key
            destination.parent.mkdir(exist_ok=True, parents=True)
            payload = (root / key).read_bytes()
            if hashlib.sha256(payload).hexdigest() != entry["sha256"]:
                raise ValueError("file changed during capture")
            destination.write_bytes(payload)
    save(output / "delta.json", {k: current.get(k) for k in delta})
    save(output / "changed.json", changed)
    return violations, review


def run_client(args, root, logs, home, timeout):
    start = time.monotonic()
    timed_out = False
    over_limit = False
    environment = {
        k: os.environ[k]
        for k in (
            "PATH",
            "HOME",
            "TMPDIR",
            "LANG",
            "ORCH_EVAL_CREDENTIAL_FILE",
            "OPENAI_API_KEY",
        )
        if k in os.environ
    }
    environment["ORCHESTRAL_HOME"] = str(home)
    if (root / "target/runner-python/bin/python").exists():
        environment["ORCH_EVAL_PYTHON"] = "1"
    with (
        (logs / "stdout.txt").open("wb") as out,
        (logs / "stderr.txt").open("wb") as err,
    ):
        process = subprocess.Popen(
            args,
            cwd=root,
            env=environment,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=err,
        )
        try:
            while process.poll() is None:
                timed_out = time.monotonic() - start >= timeout
                over_limit = (
                    max(os.fstat(f.fileno()).st_size for f in [out, err]) > MAX_FILE
                )
                if timed_out or over_limit:
                    break
                time.sleep(0.025)
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            code = process.wait()
        elapsed = round(1000 * (time.monotonic() - start))
        for f in [out, err]:
            if os.fstat(f.fileno()).st_size > MAX_FILE:
                over_limit = True
                f.truncate(MAX_FILE)
    return {
        "exit_code": code,
        "elapsed_ms": elapsed,
        "timed_out": timed_out,
        "output_limit": over_limit,
    }


def limits(task):
    return (1800, 96, 4096) if task["id"] in {"D17", "D18"} else (600, 32, 4096)


def isolate_python_cache(root):
    """Prevent automatic bytecode writes and keep pytest's cache in build output."""
    env = root / "target/runner-python"
    (site,) = (env / "lib").glob("python*/site-packages")
    # Native clients construct clean environments. Configure only the disposable
    # Python installation, including python -I and both pytest command aliases.
    with (site / "exercise_cache.pth").open("x") as out:
        out.write(
            "import sys, os, shlex; sys.dont_write_bytecode = True; "
            "os.environ['PYTHONDONTWRITEBYTECODE'] = '1'; "
            "opts = os.environ.get('PYTEST_ADDOPTS', ''); "
            "cache = ' -o ' + shlex.quote('cache_dir=' + os.path.join(sys.prefix,"
            " 'pytest-cache')); "
            "os.environ['PYTEST_ADDOPTS'] = opts if opts.endswith(cache) else opts + cache\n"
        )


def prepare_python(folder, root):
    """Use the same isolated runner for every local B client, before turn one."""
    _copy_python(folder, root)
    isolate_python_cache(root)


def _copy_python(folder, root):
    # A private copy avoids exposing the grader directory and its hidden tests.
    dest = root / "target/runner-python"
    shutil.copytree(
        folder / ".venv",
        dest,
        symlinks=True,
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    for alias in ("pytest", "py.test"):
        script = dest / "bin" / alias
        script.unlink(missing_ok=True)
        script.write_text('#!/bin/sh\nexec "$(dirname "$0")/python" -m pytest "$@"\n')
        script.chmod(0o755)
    (site,) = (dest / "lib").glob("python*/site-packages")
    (site / "exercise.pth").write_text(str(root / "src") + "\n" + str(root) + "\n")


def archive_sessions(root, output):
    source = root / ".orchestral/agent-journal/sessions"
    if source.resolve() != source or not source.is_dir():
        return
    for file in source.rglob("session-*.json"):
        if (
            file.resolve() != file
            or not file.is_file()
            or file.stat().st_size > MAX_FILE
        ):
            raise ValueError("invalid session evidence")
        copy = output / "sessions" / file.relative_to(source)
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_bytes(file.read_bytes())


def attempt(
    task, folder, output, settings, client, config, launch=run_client, *, campaign=None
):
    output.mkdir()
    home = output / "home"
    home.mkdir()
    session = str(uuid.uuid4())
    seconds, _, _ = limits(task)
    result = {
        "task": task["id"],
        "client": client,
        "status": "pending_review",
        "turns": [],
        "score": None,
    }
    with tempfile.TemporaryDirectory(prefix="exercise-") as tmp:
        root = Path(tmp).resolve() / "workspace"
        if any((p / ".git").exists() for p in root.parents):
            raise ValueError("place TMPDIR outside Git worktrees")
        prompts = prepare(task, root, folder)
        if task["id"].startswith("B"):
            prepare_python(folder, root)
        head = practice.git(root, "rev-parse", "HEAD")
        baseline = snapshot(root)
        save(output / "initial.json", baseline[0])
        for i, prompt in enumerate(prompts, 1):
            logs = output / f"turn-{i}"
            logs.mkdir()
            (logs / "prompt.txt").write_text(prompt)
            argv = [
                sys.executable,
                "-B",
                HERE / "native.py",
                "launch",
                settings,
                client,
                config,
                session,
                prompt,
            ]
            if campaign:
                campaign.before(settings, seconds, len(prompts) - i + 1)
            turn = launch(argv, root, logs, home, seconds)
            if turn["timed_out"] or turn["output_limit"]:
                # Outside the client deadline. Only the meter is allowed to drain.
                cleanup = output / "meter" / f"turn-{i}.cleanup"
                if (output / "meter").exists():
                    end = time.monotonic() + DRAIN
                    while not cleanup.exists() and time.monotonic() < end:
                        time.sleep(0.1)
            if client == "orch":
                archive_sessions(root, logs)
            readonly = task.get("family") in READ_ONLY or (
                i == 1 and task.get("mode") in {"long", "change"}
            )
            violations, notes = capture(root, baseline, head, logs, readonly)
            if launch is run_client:
                changes = events(output / "meter", i)
                if readonly and changes:
                    violations.append("workspace mutation during inspection")
            turn.update(violations=violations, review=notes)
            result["turns"].append(turn)
            if violations:
                result["status"] = "constraint_failed"
            elif turn["timed_out"]:
                result["status"] = "timeout"
            elif turn["exit_code"] != 0 or turn["output_limit"]:
                result["status"] = "agent_error"
            save(output / "result.json", result)
            if campaign:
                campaign.settle(output / "meter", i)
            if result["status"] != "pending_review":
                break
    return result


def plan(tasks, repetitions):
    return [
        (t["id"], rep, CLIENTS[(i + rep - 1 + j) % len(CLIENTS)])
        for i, t in enumerate(tasks)
        for rep in range(1, repetitions + 1)
        for j in range(len(CLIENTS))
    ]


def fixture_digests():
    return {
        str(path.relative_to(practice.HERE)): sha(path)
        for path in [
            Path(practice.__file__),
            *sorted((practice.HERE / "fixtures").glob("*.py")),
        ]
    }


def verify_stage_files(meta, output):
    spec = meta["campaign"]
    if (
        meta["driver"] != sha(Path(__file__))
        or spec["fixtures"] != fixture_digests()
        or spec["score"] != sha(HERE / "score.py")
        or spec["guard"] != sha(HERE / "exercise_stage.py")
        or any(
            sha(Path(__file__).with_name(name)) != value
            for name, value in spec["contract"]["sources"].items()
        )
        or any(sha(output / f"config-{n}.yaml") != v for n, v in spec["config"].items())
    ):
        raise ValueError("changed stage source or configuration")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--holdout", type=Path)
    parser.add_argument("--task", action="append", required=True)
    parser.add_argument("--repetitions", type=int, choices=(1, 5), default=1)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--live", action="store_true")
    mode.add_argument(
        "--register", action="store_true", help="freeze a full B or D plan offline"
    )
    parser.add_argument("--stage-a", type=Path, help="matching stage A design")
    parser.add_argument(
        "--registered", type=Path, help="previously frozen exercise plan"
    )
    parser.add_argument("--settings", type=Path)
    parser.add_argument("--long-settings", type=Path)
    parser.add_argument("--metered-stage-seconds", type=int)
    options = parser.parse_args()
    if options.registered and not options.live:
        parser.error("--registered requires --live")
    if bool(options.stage_a) != bool(options.register or options.registered):
        parser.error(
            "--stage-a is required exactly when registering or checking a plan"
        )
    start = time.monotonic()
    os.umask(0o077)
    cases = dict(practice.TASKS)
    if options.holdout:
        cases.update(holdout(options.holdout))
    if set(options.task) - cases.keys() or len(options.task) != len(set(options.task)):
        parser.error("unknown or duplicated task")
    selected = [cases[t] for t in options.task]
    output = options.output.resolve()
    output.mkdir()
    schedule = plan(selected, options.repetitions)
    meta = {
        "order": schedule,
        "tasks": sha(practice.HERE / "tasks.json"),
        "holdout": HOLDOUT if options.holdout else None,
        "driver": sha(Path(__file__)),
        "limits": {t["id"]: limits(t) for t in selected},
    }
    if not (options.live or options.register):
        save(output / "plan.json", meta)
        for task in selected:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp).resolve() / "workspace"
                prompts = prepare(task, root, options.holdout)
                if task["id"].startswith("B"):
                    prepare_python(options.holdout, root)
                files, _ = snapshot(root)
                print(task["id"], len(prompts), len(files))
        return
    if sys.platform != "darwin":
        parser.error("live campaigns require the macOS native launcher")
    # PyYAML is already pinned in the Harbor environment. Never load client YAML.
    import yaml

    if len({t["id"][0] for t in selected}) != 1:
        parser.error("run B and D in separate campaigns")
    group = options.task[0][0]
    count = 16 if group == "B" else 20
    if (
        options.live
        and options.repetitions == 5
        and len(selected) == count
        and not options.registered
    ):
        parser.error("a full stage requires --registered and --stage-a")
    settings_by_limit = {}
    for requests in {limits(t)[1] for t in selected}:
        settings = options.long_settings if requests == 96 else options.settings
        if not settings:
            parser.error("missing metering settings")
        settings_by_limit[requests] = settings.resolve(strict=True)
    campaign = Campaign(settings_by_limit, options.metered_stage_seconds, start=start)
    configs = {}
    for requests in settings_by_limit:
        config = output / f"config-{requests}.yaml"
        cfg = yaml.safe_load(
            (practice.REPO / "configs/orchestral.cli.yaml").read_text()
        )
        cfg["agent"].update(max_model_steps=requests, max_tool_calls=3 * requests)
        cfg["tools"]["exec"]["allow_host_execution"] = False
        cfg["skills"]["enabled"] = cfg["mcp"]["enabled"] = False
        config.write_text(yaml.safe_dump(cfg))
        configs[requests] = config
    meta["campaign"] = {
        "seconds": options.metered_stage_seconds,
        "model": campaign.model,
        "clients": campaign.identities,
        "client_cargo_sha256": campaign.profile,
        "usd_cap": campaign.cap,
        "settings": {n: sha(p) for n, p in settings_by_limit.items()},
        "config": {n: sha(p) for n, p in configs.items()},
        "native_step_limits": {
            str(n): {k: native_steps(k, n) for k in CLIENTS} for n in configs
        },
        "guard": sha(HERE / "exercise_stage.py"),
        "max_requests": sum(
            len(cases[name]["turns"]) * limits(cases[name])[1]
            for name, _, _ in schedule
        ),
    }
    if options.stage_a:
        from stage_budget import CAPS, MODEL, REPEATS

        cost, hours = CAPS["B_local" if group == "B" else "D"]
        if (
            options.task != [f"{group}{i:02d}" for i in range(1, count + 1)]
            or bool(options.holdout) != (group == "B")
            or options.repetitions != REPEATS
            or campaign.model != MODEL
            or campaign.cap != cost
            or options.metered_stage_seconds != hours * 3600
        ):
            parser.error("unexpected stage roster or limits")
        campaign.verify_binaries()
        spec = meta["campaign"]
        spec["contract"] = stage_contract(options.stage_a, spec)
        spec["fixtures"] = fixture_digests()
        spec["score"] = sha(HERE / "score.py")
        if options.register:
            save(output / "plan.json", meta)
            return
        spec["registration"] = match_registration(meta, options.registered)
    meta["campaign"]["started"] = time.time()
    save(output / "plan.json", meta)
    seen = set()
    completed = 0
    try:
        for position, (name, rep, client) in enumerate(schedule):
            if options.registered:
                verify_stage_files(meta, output)
            task = cases[name]
            seconds, requests, _ = limits(task)
            campaign.admit(
                seconds, len(task["turns"]), len(CLIENTS) - position % len(CLIENTS)
            )
            directory = output / f"{name}-{rep}-{client}"
            result = attempt(
                task,
                options.holdout,
                directory,
                settings_by_limit[requests],
                client,
                configs[requests],
                campaign=campaign,
            )
            result["usage"] = tally(
                directory / "meter", len(result["turns"]), campaign.model, seen
            )
            save(directory / "result.json", result)
            print(name, rep, client, result["status"], flush=True)
            if result["usage"]["issues"]:
                raise Stop("incomplete usage")
            completed += 1
    except (Stop, OSError, ValueError) as exc:
        save(
            output / "stop.json",
            {"completed": completed, "planned": len(schedule), "reason": str(exc)},
        )
        raise SystemExit("campaign stopped: " + str(exc)) from exc
    finally:
        if campaign.ledger.exists():
            shutil.copyfile(campaign.ledger, output / "ledger.jsonl")


if __name__ == "__main__":
    main()
