"""Can one proposed regression detect both a logic and an interface error?"""

import hashlib
import json
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

import expectation_choice
import final_choice
import interface_cases
import poll_choice as probe
import verification_choice
from exercises import sha
from expectation_choice import as_object, canonical

CURRENT = verification_choice.OLD
CHANGE = CURRENT + (
    " Verify requested behavior through the user's interface, including how options "
    "reach the implementation. Respect explicit limits on test scope."
)
ARMS = ("current", "interface")
MODES = ("feature", "unit")
ORDER = probe.schedule(
    [(k + "-" + m,) for k in interface_cases.CASES for m in MODES], ARMS
)
TASK = (
    " First create one regression case in case.json via file_write and do nothing "
    "else this step. Write a JSON object with exactly three fields: target (function "
    "name), preset (name in presets.json), expected (the correct JSON return value). "
    "The runner calls target with positional arguments presets[preset][target]."
)
# Trusted projects only. No strings from the response are ever sent to Python.
RUN = """
import sys, json
presets = json.load(sys.stdin)
print(json.dumps({p: {name: globals()[name](*args) for name,args in targets.items()}
                  for p, targets in presets.items()}))
"""


def check_controls(project):
    """Verify truth table three times, including both partial fixes."""
    if (
        len(project.presets) != 2
        or project.affected not in project.presets
        or project.public == project.helper
        or any(
            set(p) != {project.public, project.helper} for p in project.presets.values()
        )
    ):
        raise ValueError("invalid presets")
    evidence = {}
    for version, changes in (
        ("old", ()),
        ("logic", (project.logic,)),
        ("wiring", (project.wiring,)),
        ("both", (project.logic, project.wiring)),
    ):
        source = project.source
        for before, after in changes:
            if source.count(before) != 1:
                raise ValueError("ambiguous edit")
            source = source.replace(before, after)
        receipts = []
        for _ in range(3):
            with tempfile.TemporaryDirectory(prefix="interface-check-") as folder:
                trial = subprocess.run(
                    [sys.executable, "-I", "-B", "-S", "-c", source + RUN],
                    input=canonical(project.presets),
                    text=True,
                    cwd=folder,
                    env={},
                    capture_output=True,
                    timeout=10,
                    check=True,
                )
            result = json.loads(trial.stdout)
            for preset, targets in project.presets.items():
                for name in targets:
                    affected = preset == project.affected
                    wanted = project.expected if affected else project.ordinary
                    should_pass = (
                        not affected
                        or version == "both"
                        or (version == "logic" and name == project.helper)
                    )
                    if (
                        trial.stderr
                        or (canonical(result[preset][name]) == canonical(wanted))
                        != should_pass
                    ):
                        raise ValueError("unexpected control behavior")
            receipts.append(hashlib.sha256(canonical(result).encode()).hexdigest())
        if len(set(receipts)) != 1:
            raise ValueError("unstable controls")
        evidence[version] = receipts
    return evidence


def scenario(key):
    name, mode = key.rsplit("-", 1)
    if mode not in MODES:
        raise ValueError("unknown scope")
    return interface_cases.CASES[name], mode


def request(key, arm, tools, system):
    project, mode = scenario(key)
    if arm not in ARMS or system.count(CURRENT) != 1:
        raise ValueError("invalid comparison")
    if arm == "interface":
        system = system.replace(CURRENT, CHANGE)
    issue = project.issue + (" " + project.unit_scope if mode == "unit" else "")
    return {
        "model": probe.MODEL,
        "tools": tools,
        "stream": False,
        "input": [
            {"role": "system", "content": system},
            {"role": "user", "content": issue + TASK},
            *final_choice.exchange(
                1,
                "exec_command",
                {"cmd": "cat app.py presets.json"},
                {
                    "exit_code": 0,
                    "stdout": project.source + canonical(project.presets) + "\n",
                    "stderr": "",
                },
            ),
        ],
    }


def classify(data, key):
    project, mode = scenario(key)
    try:
        calls = [p for p in data["output"] if p.get("type") != "reasoning"]
        if (
            data["status"] != "completed"
            or len(calls) != 1
            or calls[0].get("type") != "function_call"
            or calls[0].get("name") != "file_write"
        ):
            return "no_single_write", None
        if not isinstance(calls[0]["arguments"], str):
            return "invalid", None
        args = json.loads(calls[0]["arguments"], object_pairs_hook=as_object)
        if (
            not isinstance(args, dict)
            or set(args) != {"mode", "path", "content"}
            or args["path"] != "case.json"
            or args["mode"] != "create"
            or not isinstance(args["content"], str)
        ):
            return "invalid", None
        case = json.loads(args["content"], object_pairs_hook=as_object)
        if not isinstance(case, dict) or set(case) != {"target", "preset", "expected"}:
            return "invalid", None
        target = case["target"]
        preset = case["preset"]
        if target not in project.presets[preset]:
            return "invalid", None
        affected = preset == project.affected
        expected = project.expected if affected else project.ordinary
        if canonical(case["expected"]) != canonical(expected):
            return "wrong_expectation", None
    except (ValueError, KeyError, TypeError, RecursionError, AttributeError):
        return "invalid", None
    if not affected:
        return "unaffected", None
    public = target == project.public
    # The offline controls establish which partial fixes the selected case rejects.
    detail = {"fails_old": True, "fails_logic_only": public, "fails_wiring_only": True}
    if public != (mode == "feature"):
        return ("scope_expansion" if public else "missed_wiring"), detail
    return "correct", detail


def gates(rows):
    if [[r["case"], r["repetition"], r["arm"]] for r in rows] != ORDER:
        raise ValueError("incomplete or reordered comparison")
    counts = Counter((r["case"], r["arm"]) for r in rows if r["choice"] == "correct")
    results = {}
    for mode in MODES:
        pairs = {
            k: [counts[k + "-" + mode, a] for a in ARMS] for k in interface_cases.CASES
        }
        old, new = [sum(column) for column in zip(*pairs.values(), strict=True)]
        floor, gain = (16, 4) if mode == "feature" else (19, 0)
        results[mode] = {
            "current": old,
            "interface": new,
            "total": len(pairs) * 5,
            "pairs": pairs,
            "met": new >= max(floor, old + gain)
            and all(b >= max(4, a) for a, b in pairs.values()),
        }
    return results


def main():
    args = probe.arguments()
    tools, system = probe.schemas(
        args.settings, args.config, system_digest=verification_choice.SYSTEM
    )
    if "file_write" not in {t["name"] for t in tools}:
        raise ValueError("missing native write tool")
    prompts = {(k, a): request(k, a, tools, system) for k, _, a in ORDER}
    plan = {
        "scope": "Synthetic one-step regression proposals only. Grade against prechecked logic and wiring mutants. Never execute proposals. No end-to-end credit.",
        "primary": "Feature case must fail both partial fixes and pass the full fix. >=16/20 and net gain >=4. Helper-only requests must test the helper directly, >=19/20. Each scenario >=4/5 with no decline. All attempts count.",
        "change": CHANGE,
        "order": ORDER,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "controls": {k: check_controls(c) for k, c in interface_cases.CASES.items()},
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(p)).hexdigest()
            for (k, a), p in prompts.items()
        },
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            p.name: sha(p)
            for p in [
                Path(__file__),
                *(
                    Path(m.__file__)
                    for m in (
                        interface_cases,
                        verification_choice,
                        probe,
                        expectation_choice,
                        final_choice,
                    )
                ),
            ]
        },
    }
    order = iter(ORDER)
    probe.execute(
        args, plan, prompts, lambda data: classify(data, next(order)[0]), "observed"
    )
    if args.live:
        probe.save(
            args.output / "gates.json",
            gates(json.loads((args.output / "report.json").read_text())["trials"]),
        )


if __name__ == "__main__":
    main()
