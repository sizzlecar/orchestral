"""Paired synthetic search interpretation. No commands, repository text or real logs."""

import hashlib
import json
from pathlib import Path

import poll_choice as probe
import search_lines
from exercises import sha
from verification_choice import SYSTEM

CASES = (
    (
        "adjacent",
        "In east.py, where is the handler registered immediately after the drain barrier comment?",
        "east.py:128",
    ),
    ("unicode", "找到中文注释“西区只读入口”之后紧接的那条注册语句。", "west.py:126"),
    (
        "edge",
        "In west.py, return the location of the last call registering a handler with limit below 8.",
        "west.py:130",
    ),
    ("filter", "只在 east.py 中查找启用审计且 limit 为 11 的注册语句。", "east.py:131"),
)
ARMS = ("before", "numbered")


def sample():
    groups = []
    for name, region in (("west.py", "west"), ("east.py", "east")):
        text = [
            "def configure_handlers(router, services):",
            "    # core handlers",
            f'    register_handler(router, "{region}.create", services.create, limit=19, audit=True)',
            f'    register_handler(router, "{region}.export", services.export, limit=17, audit=True)',
            "    # 西区只读入口" if region == "west" else "    # read-only entry",
            f'    register_handler(router, "{region}.read", services.read, limit=4, audit=False)',
            "    # drain barrier" if region == "east" else "    # fenced writes",
            f'    register_handler(router, "{region}.append", services.append, limit=11, audit=False)',
            f'    register_handler(router, "{region}.queue", services.queue, limit=7, audit=True)',
            f'    register_handler(router, "{region}.copy", services.copy, limit=6, audit=False)',
            f'    register_handler(router, "{region}.stream", services.stream, limit=11, audit=True)',
            "    router.validate()",
            "    return router",
        ]
        rows = []
        for i, line in enumerate(text):
            if "register_handler(" in line:
                rows.append(
                    [121 + i, 5, 4, 21, line, text[i - 2 : i], text[i + 1 : i + 3]]
                )
        groups.append({"path": name, "rows": rows})
    return {
        "root": ".",
        "completeness": "complete",
        "matches": groups,
        "match_columns": search_lines.FIELDS + ["context_before", "context_after"],
    }


def body(case, page, tools, system):
    question = (
        case[1]
        + " Use the returned search results only. Answer with exactly filename:line, no Markdown."
    )
    return {
        "model": probe.MODEL,
        "tools": tools,
        "stream": False,
        "input": [
            {"role": "system", "content": system},
            {"role": "user", "content": question},
            {
                "type": "function_call",
                "call_id": "call_lookup",
                "name": "text_search",
                "arguments": probe.wire(
                    {"pattern": "register_handler\\(", "include": "*.py", "context": 2}
                ).decode(),
            },
            {
                "type": "function_call_output",
                "call_id": "call_lookup",
                "output": search_lines.wire({"result": page}).decode() + "\n",
            },
        ],
    }


def classify(data, expected):
    items = [item for item in data.get("output", []) if item["type"] != "reasoning"]
    if (
        data.get("status") != "completed"
        or len(items) != 1
        or items[0]["type"] != "message"
    ):
        return "other", "not_one_answer"
    parts = items[0].get("content", [])
    if len(parts) != 1 or parts[0]["type"] != "output_text":
        return "other", "not_one_text"
    answer = parts[0]["text"].strip()
    if answer == expected:
        return "correct", None
    return "other", "wrong_location" if answer.count(":") == 1 and answer.split(":")[
        1
    ].isdecimal() else "format"


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    old = sample()
    (new,) = search_lines.replay([("sample", "demo", old)])
    if search_lines.restore(new) != search_lines.fixture(old):
        raise ValueError("changed source")
    prompts = {
        (c[0], arm): body(c, page, tools, system)
        for c in CASES
        for arm, page in zip(ARMS, (old, new), strict=True)
    }
    plan = {
        "scope": "Synthetic two-file lookup only. Static system and tool list, no dispatch or task scores. All four questions use the same dense search page. Do not estimate whole-task savings.",
        "primary": "Input tokens including system and tools across 20 paired decisions, numbered/before <= 0.90.",
        "guards": "Exact location >=19/20 without regression in total or per case, all responses complete with unique receipts. Report cached input, output and estimated charges separately.",
        "model": probe.MODEL,
        "output": probe.OUTPUT,
        "effort": "medium",
        "usd_cap": probe.CAP,
        "order": probe.schedule(CASES, ARMS),
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            p.name: sha(p)
            for p in (
                Path(__file__),
                Path(search_lines.__file__),
                Path(probe.__file__),
                search_lines.SOURCE,
                search_lines.SOURCE.with_suffix("") / "tests.rs",
            )
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    order = iter(plan["order"])
    expected = {name: answer for name, _, answer in CASES}
    probe.execute(
        args,
        plan,
        prompts,
        lambda data: classify(data, expected[next(order)[0]]),
        "reason",
    )


if __name__ == "__main__":
    main()
