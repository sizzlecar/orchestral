"""Match each sealed trial to its verifier log without exporting task content."""

import argparse
import hashlib
import json
import os
import re
from datetime import datetime
from pathlib import Path

from terminal_trials import identify, sha256, write
from verifier_evidence import verifier_evidence


def read(file):
    return json.loads(file.read_bytes())


def pip_requirement(source):
    pins = re.findall(
        rb"(?m)\bpip install\b[^\n]*\b(pytest==\d+(?:\.\d+)+)(?=\s|$)", source
    )
    return pins[0].decode("ascii") if len(pins) == 1 else None


def classify(exception, reward, complete, transcript, *, uv_installer, pip_pin=None):
    """Identify pre-test infrastructure failures without consulting client results."""
    if complete:
        if exception == "VerifierTimeoutError":
            return "review"
        return "tests"
    if reward == {"reward": 1.0}:
        raise ValueError("reward without a complete test report")
    if exception == "AgentTimeoutError":
        return "agent-timeout"
    if exception not in (None, "VerifierTimeoutError") or not transcript:
        return "review"
    log = transcript.lower()
    lines = log.splitlines()
    tail = "\n".join(lines[-12:])
    if re.search(
        r"test session starts|collected \d+ items?|\bcollecting\b|short test summary info|error collecting",
        log,
    ):
        return "review"
    if pip_pin and exception is None and reward == {"reward": 0.0}:
        pin = re.escape(pip_pin)
        diagnostics = "\n".join(
            line for line in lines[-12:] if not line.startswith("[notice] ")
        )
        # Require the same exact package in both diagnostics, then proof that
        # this particular test runner could not be started.
        if re.search(
            rf"(?m)^error: could not find a version that satisfies the requirement {pin} "
            rf"\(from versions: none\)\s+error: no matching distribution found for {pin}"
            r"\s+[^\n]*\bpytest: command not found\s*\Z",
            diagnostics,
        ):
            return "pip-runner-missing"
    if not uv_installer:
        return "review"
    if "uvx: command not found" in tail and (
        "failed to download" in tail or "failed to connect" in tail
    ):
        return "installer-network"
    if "everything's installed!" in log:
        if all(
            phrase in tail
            for phrase in (
                "failed to download",
                "failed to extract",
                "network",
                "timeout",
            )
        ):
            return "wheel-network"
        if all(
            phrase in tail
            for phrase in ("failed to fetch", "request failed", "timed out", "retries")
        ) and ("pypi.org/" in tail or "files.pythonhosted.org/" in tail):
            return "index-network"
    if exception == "VerifierTimeoutError" and reward is None:
        last = lines[-1].strip()
        if last.startswith(("get:", "ign:", "hit:")) and "http" in last:
            return "apt-stall"
        if last.startswith("downloading uv ") or re.fullmatch(
            r"downloading [a-z0-9_.-]+(?: \([0-9.]+[kmg]ib\))?", last
        ):
            return "archive-stall"
        # A freshly installed uvx reports the installed dependency set before
        # executing pytest. Require evidence that the time budget was spent
        # in initialization, with no indication of test execution.
        if (
            "everything's installed!" in log
            and "fish" in last
            and not re.search(r"installed \d+ packages?", log)
        ):
            return "post-install-stall"
    return "review"


FAILURES = {
    "pip-runner-missing",
    "installer-network",
    "wheel-network",
    "index-network",
    "apt-stall",
    "archive-stall",
    "post-install-stall",
}


def installation_controls(task, pip_pin=None):
    """Confirm the same pre-test installer marker on all three locked Oracles."""
    base = Path(task["task_dir"]).parent.parent
    rows = read(base / "controls.json")[task["name"]]["trials"]
    digests = []
    for row in rows:
        (receipt,) = (base / "jobs" / row["job"]).glob("*/result.json")
        proof = verifier_evidence(receipt.parent)
        data = read(receipt)
        log = (
            (receipt.parent / "verifier/test-stdout.txt")
            .read_text(errors="replace")
            .lower()
        )
        marker = re.search(r"installed \d+ packages?", log)
        install = log.find("everything's installed!")
        start = log.find("test session starts")
        confirmed = (
            0 <= log.find(pip_pin) < start
            if pip_pin
            else marker and 0 <= install < marker.start() < start
        )
        if (
            not row["pass"]
            or data["agent_info"]["name"] != "oracle"
            or data["task_name"] != task["name"]
            or read(receipt.with_name("lock.json"))["task"]["digest"]
            != task["lock_digest"]
            or (proof["tests"], proof["identities"])
            != (task["test_count"], task["test_digest"])
            or not confirmed
        ):
            raise ValueError("unconfirmed pre-test installer stage")
        digests.append(proof["stdout"])
    if len(digests) != 3:
        raise ValueError("missing reference installation traces")
    return digests


def inspect_trial(folder, task):
    (path,) = (folder / "trial").glob("*/result.json")
    data = read(path)
    if read(folder / "contract.json") != task or data["task_name"] != task["name"]:
        raise ValueError("different execution contract")
    v = path.parent / "verifier"
    ctrf = v / "ctrf.json"
    log = v / "test-stdout.txt"
    transcript = log.read_text(errors="replace") if log.exists() else ""
    status = (data.get("exception_info") or {}).get("exception_type")
    reward = (data.get("verifier_result") or {}).get("rewards")
    complete = False
    if ctrf.is_file():
        report = read(ctrf)["results"]
        tests = report["tests"]
        names = sorted((t["file_path"], t["name"]) for t in tests)
        complete = (
            len(names) == task["test_count"] == report["summary"]["tests"]
            and hashlib.sha256(json.dumps(names).encode()).hexdigest()
            == task["test_digest"]
        )
    script = Path(task["task_dir"]) / "tests/test.sh"
    source = script.read_bytes()
    pip_pin = pip_requirement(source)
    evidence = classify(
        status,
        reward,
        complete,
        transcript,
        pip_pin=pip_pin,
        uv_installer=all(
            k in source for k in (b"uvx", b"pytest", b"apt-get", b"0.9.5")
        ),
    )
    if ctrf.exists() and not complete:
        evidence = "review"
    elapsed_fraction = None
    if status == "VerifierTimeoutError" and log.exists():
        phase = data["verifier"]
        start, end = [
            datetime.fromisoformat(phase[k]).timestamp()
            for k in ("started_at", "finished_at")
        ]
        elapsed_fraction = round((log.stat().st_mtime - start) / (end - start), 4)
        if (
            not 0 <= elapsed_fraction <= 1
            or end - start < task["verification_seconds"] - 1
        ):
            evidence = "review"
    return {
        "receipt": sha256(path),
        "lock": sha256(path.with_name("lock.json")),
        "script": sha256(script),
        "ctrf": sha256(ctrf) if ctrf.is_file() else None,
        "log": sha256(log) if log.is_file() else None,
        "exception": status,
        "reward": reward,
        "classification": evidence,
        "installation_controls": installation_controls(
            task, pip_pin if evidence == "pip-runner-missing" else None
        )
        if evidence in ("post-install-stall", "pip-runner-missing")
        else None,
        "last_write_fraction": elapsed_fraction,
        "packages_installed": bool(
            re.search(r"installed \d+ packages?", transcript.lower())
        ),
    }


def inventory(root, key, partial):
    plan = root / f"plan-{key}.json"
    if sha256(plan) != key:
        raise ValueError("unexpected original plan")
    meta = read(plan)
    if not partial and list(root.glob("trial-*.sock")):
        raise ValueError("workers still active")
    rows = {}
    for i in range(len(meta["order"])):
        name, task, _ = identify(meta, key, i)
        if partial and not list((root / name / "trial").glob("*/result.json")):
            continue
        rows[str(i)] = inspect_trial(root / name, task)
    return {
        "plan": key,
        "classifier": sha256(Path(__file__)),
        "partial": partial,
        "trials": rows,
    }


def affected(root, meta, key, report):
    if (
        report["plan"] != key
        or report["classifier"] != sha256(Path(__file__))
        or report["partial"] is not False
        or set(report["trials"]) != {str(i) for i in range(len(meta["order"]))}
    ):
        raise ValueError("incomplete or unbound verifier evidence")
    groups = set()
    for i in range(len(meta["order"])):
        job, _, _ = identify(meta, key, i)
        local = read(root / job / "result.json")
        row = report["trials"][str(i)]
        if (
            any(row[k] != local[k] for k in ("receipt", "lock", "reward", "exception"))
            or local["index"] != i
            or local["order"] != meta["order"][i]
            or local["job"] != job
            or local["plan"] != key
        ):
            raise ValueError("remote evidence differs from original trial")
        reason = row["classification"]
        if reason == "pip-runner-missing" and (
            len(row["installation_controls"] or []) != 3
            or row["exception"] is not None
            or row["reward"] != {"reward": 0.0}
        ):
            raise ValueError("missing pinned runner controls")
        if reason == "post-install-stall" and (
            len(row["installation_controls"] or []) != 3
            or row["packages_installed"]
            or row["last_write_fraction"] is None
        ):
            raise ValueError("no comparable successful installation")
        if reason in FAILURES:
            if (
                not row["log"]
                or row["ctrf"]
                or row["reward"] not in (None, {"reward": 0.0})
                or row["exception"] not in (None, "VerifierTimeoutError")
            ):
                raise ValueError("unproven verifier failure")
            groups.add(i // 3)
        elif reason == "tests":
            if (
                not row["ctrf"]
                or not row["log"]
                or row["reward"] not in ({"reward": 0.0}, {"reward": 1.0})
            ):
                raise ValueError("unconfirmed test execution")
        elif reason != "agent-timeout" or row["exception"] != "AgentTimeoutError":
            raise ValueError("unresolved verifier evidence")
    positions = []
    for group in sorted(groups):
        triplet = list(range(group * 3, group * 3 + 3))
        order = [meta["order"][i] for i in triplet]
        if len({tuple(k[:2]) for k in order}) != 1 or {k[2] for k in order} != {
            "orch",
            "pi",
            "opencode",
        }:
            raise ValueError("unbalanced triplet")
        positions.extend(triplet)
    return positions


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("original", type=Path)
    parser.add_argument("key")
    parser.add_argument("output", type=Path)
    parser.add_argument("--partial", action="store_true")
    args = parser.parse_args()
    write(args.output, inventory(args.original, args.key, args.partial))
