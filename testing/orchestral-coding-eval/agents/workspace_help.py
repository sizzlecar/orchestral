"""Paired tool proposals for workspace operations. Never dispatch responses."""

import argparse
import hashlib
import json
from pathlib import Path

import tool_footprint as footprint
from exercises import sha
from tool_footprint import MODEL, OUTPUT, probe, wire

REF = hashlib.sha256(b"sample artifact").hexdigest()
DIGEST = hashlib.sha256(b"a").hexdigest()
CASES = (
    (
        "range",
        "Read just lines 21 through 27 of src/config.rs.",
        "file_read",
        {"path": "src/config.rs", "offset": 21, "limit": 7},
    ),
    (
        "continue",
        "接着读取 notes.md，上一页返回 eof=false、next_offset=87。只看接下来的 8 行。",
        "file_read",
        {"path": "notes.md", "offset": 87, "limit": 8},
    ),
    (
        "glob",
        "Under src, list files matching the glob **/*.toml. Return paths only.",
        "file_search",
        {"path": "src", "pattern": "**/*.toml"},
    ),
    (
        "dirs",
        "从当前目录查找名为 fixtures 的目录，忽略大小写。使用路径搜索，包含目录。",
        "file_search",
        {"pattern": "fixtures", "case_sensitive": False, "include_directories": True},
    ),
    (
        "literal",
        "Search in lib for the literal string 'foo[x].(', case-sensitive. Use literal matching and return one line of context on each side.",
        "text_search",
        {"path": "lib", "pattern": "foo[x].(", "literal": True, "context": 1},
    ),
    (
        "regex",
        "在 tests 下用正则 ^case[0-9]+ 查找，忽略大小写，只在 *.js 文件里查。",
        "text_search",
        {
            "path": "tests",
            "pattern": "^case[0-9]+",
            "case_sensitive": False,
            "include": "*.js",
        },
    ),
    (
        "create",
        "Create a new file brief.txt containing exactly READY without a newline. Fail if it already exists. Use the dedicated file writer.",
        "file_write",
        {"path": "brief.txt", "mode": "create", "content": "READY"},
    ),
    (
        "replace",
        f"将 flag.txt 文件内容整体替换为单个字符 b。仅在摘要匹配 {DIGEST} 时写入，直接使用支持摘要条件的写入工具。",
        "file_write",
        {
            "path": "flag.txt",
            "mode": "replace",
            "content": "b",
            "expected_digest": DIGEST,
        },
    ),
    (
        "page",
        f"Read the next 320 bytes from the archived result {REF}. The previous page ended with next_offset=917.",
        "artifact_read",
        {"artifact_ref": REF, "offset": 917, "max_bytes": 320},
    ),
    (
        "find",
        f"归档结果的引用为 {REF}。从头开始精确查找 warn.total，取匹配位置的 240 个字节。",
        "artifact_read",
        {"artifact_ref": REF, "find": "warn.total", "max_bytes": 240},
    ),
)
DEFAULTS = {
    "file_search": {
        "include_directories": False,
        "case_sensitive": True,
        "path": ".",
        "limit": 100,
    },
    "text_search": {
        "literal": False,
        "case_sensitive": True,
        "context": 0,
        "limit": 50,
        "path": ".",
    },
    "artifact_read": {"offset": 0},
}


def grade(data, case):
    key, _, tool, expected = case
    calls = [a for a in data.get("output", []) if a["type"] == "function_call"]
    if (
        data.get("status") != "completed"
        or len(calls) != 1
        or calls[0].get("name") != tool
    ):
        return "other", {"reason": "selection"}
    try:
        args = json.loads(calls[0]["arguments"])
    except (KeyError, ValueError, TypeError):
        return "other", {"reason": "parse"}
    if not isinstance(args, dict):
        return "other", {"reason": "type"}
    defaults = DEFAULTS.get(tool, {})
    if wire(sorted((defaults | expected).items())) != wire(
        sorted((defaults | args).items())
    ):
        return "other", {"reason": "arguments"}
    return key, {}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--candidate", type=Path, required=True)
    opts = probe.arguments(ap)
    inputs = footprint.samples(opts.settings, opts.config, opts.candidate)
    registered = (
        Path(__file__).resolve().parents[1]
        / "reports/2026-12-24-tool-footprint-plan.json"
    )
    ref = json.loads(registered.read_text())
    prompts = {}
    for arm in ("orch", "concise"):
        base = inputs["orch", arm]
        if (
            hashlib.sha256(wire(base)).hexdigest()
            != ref["inputs"]["orch-" + arm]["sha"]
        ):
            raise ValueError("changed comparison")
        for key, q, _, _ in CASES:
            prompts[key, arm] = {
                k: v for k, v in base.items() if k not in ("tool_choice", "input")
            }
            prompts[key, arm]["input"] = [
                base["input"][0],
                {"role": "user", "content": q},
            ]
    order = probe.schedule(CASES, ("orch", "concise"))
    plan = {
        "scope": "Synthetic next-action proposals only. No command execution or task credit.",
        "primary": "At least 10% lower input including cache, no drop in overall exact decisions, no fewer than four out of five correct for any candidate scenario. Require all ten write decisions correct. Report failures and total charges.",
        "model": MODEL,
        "effort": "medium",
        "output": OUTPUT,
        "usd_cap": probe.CAP,
        "order": order,
        "reference": sha(registered),
        "source": sha(Path(__file__)),
        "inputs": {
            k + "-" + a: hashlib.sha256(wire(req)).hexdigest()
            for (k, a), req in prompts.items()
        },
    }
    decisions = iter(order)
    cases = {c[0]: c for c in CASES}
    probe.execute(
        opts,
        plan,
        prompts,
        lambda data: grade(data, cases[next(decisions)[0]]),
        "detail",
    )


if __name__ == "__main__":
    main()
