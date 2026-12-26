"""Compare one patch description at two pre-edit histories. No proposal is executed here."""

import argparse
import copy
import os
from pathlib import Path

import edit_context_choice as prior
import idle_choice as runner
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import check_upstream, digest, route
from native_evidence import ledger_check
from poll_choice import MODEL, wire
from score import read_lines
from tool_footprint import capture

PACKAGE = HERE.parent / "reports/2026-12-26-history-projection-package.json"
HINT = " When changing how a value is used, include nearby lines that define or transform it as context in the hunk."
ORDER = [
    [name, n + 1, arm]
    for n in range(3)
    for i, name in enumerate(("compiled", "corrected"))
    for arm in ("base", "context")[:: (-1) ** (n + i)]
]
CAP = 0.08
OUTPUT = 2048


def variants(req):
    other = copy.deepcopy(req)
    (tool,) = [t for t in other["tools"] if t["name"] == "apply_patch"]
    assert (
        "with unique context" in tool["description"] and HINT not in tool["description"]
    )
    tool["description"] += HINT
    return {"base": req, "context": other}


def prepare(args):
    cli = Path(read(args.settings)["tools"]["orch"])
    assert sha(cli) == read(PACKAGE)["package"]["executable_sha256"]
    req = capture(args.settings, args.trial / "jobs/agent-config.yaml", "orch")
    assert req["model"] == MODEL and req["reasoning"] == {"effort": "medium"}
    assert req["tool_choice"] == "auto" and req["stream"]
    req["max_output_tokens"] = OUTPUT
    system = req["input"][0]
    system["content"] += prior.DOCS
    prompts, sources = {}, {}
    for case, root, plan in [
        ("compiled", args.resume, prior.REG),
        ("corrected", args.trial, prior.TRIAL),
    ]:
        assert sha(root / "plan.json") == plan
        items, _, proof, _ = prior.variants(root.resolve(), case)
        # Stop at the second user input. Do not replay any part of the answer.
        start, end = [i for i, item in enumerate(items) if item.get("role") == "user"]
        assert start == 0 and items[-2]["name"] == "apply_patch"
        assert all(i.get("type") == "reasoning" for i in items[end + 1 : -2])
        sources[case] = {
            "journal": proof["journal"],
            "original_envelope_bytes": proof["overhead"][:-1],
        }
        for arm, body in variants(dict(req, input=[system, *items[: end + 1]])).items():
            text = wire(body).decode()
            assert not any(
                p in text
                for p in (
                    Path.home().name,
                    "/Users/",
                    "/private/",
                    "/var/folders/",
                    "https://",
                    "http://",
                    "-----BEGIN",
                    "sk-proj-",
                )
            )
            prompts[case, arm] = body
    return {
        "scope": "Public Rust budget repair. Two different first-turn histories of the same task, all options available. Same-provider opaque continuation retained, paths and links redacted. Single next batch at turn 2. Length checks do not prove the original bodies were identical. No task credit.",
        "criterion": "Only consider another task if the candidate's first batch applies with the packaged tools and restores both reference files in >=5/6 and >=2 more than control, no decline on either history and more batches include the consuming statement as context. Count alternative fixes separately. Missing data prevents selection. A first edit is not final task success.",
        "cli": sha(cli),
        "order": ORDER,
        "hint": HINT,
        "sources": sources,
        "model": MODEL,
        "effort": "medium",
        "output": OUTPUT,
        "usd_cap": CAP,
        "route": route(args.port),
        "request_sha256": {
            f"{k}-{v}": digest(wire(b).decode()) for (k, v), b in prompts.items()
        },
        "drivers": {
            name: sha(HERE / name)
            for name in (
                "first_patch_context.py",
                "edit_context_choice.py",
                "first_test_choice.py",
                "idle_choice.py",
                "idle_input.py",
                "meter.py",
                "tool_footprint.py",
            )
        },
    }, prompts


def main(args):
    if not __debug__:
        raise ValueError("assertions required")
    out = args.output.resolve()
    plan, prompts = prepare(args)
    if not args.live:
        out.mkdir()
        save(out / "plan.json", plan)
        print(sha(out / "plan.json"))
        return
    assert sha(out / "plan.json") == args.live and read(out / "plan.json") == plan
    assert set(out.iterdir()) == {out / "plan.json"}
    check_upstream(args.port)
    runner.CAP, runner.OUTPUT = CAP, OUTPUT
    rows, receipts = [], []
    for name, rep, arm in ORDER:
        dest = out / f"{name}-{rep}-{arm}"
        row = runner.issue(dest, out / "ledger.jsonl", args.port, prompts[name, arm])
        rows.append(row)
        for key in ("id", "provider_request_id", "response_id"):
            assert len({r[key] for r in rows}) == len(rows)
        total = ledger_check(read_lines(out / "ledger.jsonl"), rows, CAP)
        receipts.append(
            {
                "case": name,
                "rep": rep,
                "arm": arm,
                "status": row["status"],
                "usage": row["usage"],
                "ms": row["ms"],
                "usd": row["estimated_usd"],
                "calls": row["calls"],
                "receipt": sha(dest / "meter.jsonl"),
                "proposals": sha(dest / "proposals.json"),
            }
        )
        save(
            out / "receipts.json",
            {"plan": plan, "estimated_usd": total, "trials": receipts},
        )
        print(name, rep, arm, row["status"], row["calls"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("resume", "trial", "settings", "output"):
        parser.add_argument(field, type=Path)
    parser.add_argument("--live")
    parser.add_argument("--port", type=int)
    os.umask(0o077)
    main(parser.parse_args())
