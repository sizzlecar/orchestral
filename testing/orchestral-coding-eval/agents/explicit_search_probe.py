"""Run with python3 -B explicit_search_probe.py /path/to/orchestral (requires PyYAML).

Print the six model-visible search observations as JSON. Both an old empty
explicit page and the corrected page are reportable. Unexpected paths fail.
"""

import http.server
import json
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture, last
from exercises import sha

ROOT = ".orchestral/repro"
CASES = {"explicit": ROOT, "ancestor": ".orchestral", "default": None}
MARK = "fixture-search-hit"
VISIBLE = {
    f"{ROOT}/main/AGENTS.md": "main",
    f"{ROOT}/one/AGENTS.md": "one",
    f"{ROOT}/two/AGENTS.md": "two",
    f"{ROOT}/three/AGENTS.md": "three",
    ".orchestral/other/AGENTS.md": "sibling",
    "src/AGENTS.md": "ordinary",
}


def populate(work):
    work.mkdir()
    (work / ".gitignore").write_text(f"/{ROOT}/ignored/\n")
    for path, tag in {
        **VISIBLE,
        f"{ROOT}/ignored/AGENTS.md": "ignored",
        f"{ROOT}/target/AGENTS.md": "nested-noise",
        f"{ROOT}/src/node_modules/dep/AGENTS.md": "dependency",
    }.items():
        doc = work / path
        doc.parent.mkdir(parents=True, exist_ok=True)
        doc.write_text(f"{MARK} {tag}\n")
    outside = work.parent / "outside"
    outside.mkdir()
    (outside / "AGENTS.md").write_text(f"{MARK} external\n")
    (work / ROOT / "linked-dir").symlink_to(outside, target_is_directory=True)
    (work / ROOT / "src/AGENTS.md").symlink_to(outside / "AGENTS.md")


def calls():
    glob = "**/AGENTS.md"
    for case, root in CASES.items():
        args = {"path": root} if root else {}
        yield case, "file_search", dict(args, pattern=glob)
        yield case, "text_search", dict(args, pattern=MARK, literal=True, include=glob)


def paths(tool, page):
    if tool == "file_search":
        return page["matches"]
    found = []
    for hit in page["matches"]:
        path = hit["path"]
        if "rows" in hit:
            (row,) = hit["rows"]
            item = dict(zip(page["match_columns"], row, strict=True))
        else:
            item = hit
        assert item["line_number"] == 1 and item["column"] == 1
        assert item["preview"] == f"{MARK} {VISIBLE[path]}"
        found.append(path)
    return found


def observation(case, tool, args, body):
    assistant, reply = body["messages"][-2:]
    (call,) = assistant["tool_calls"]
    assert call["id"] == reply["tool_call_id"]
    assert call["function"]["name"] == tool
    assert json.loads(call["function"]["arguments"]) == args
    result = last(body)
    assert not result.get("is_error")
    page = result["result"]
    assert page["root"] == (CASES[case] or ".")
    assert page["completeness"] == "complete" and not page.get("warnings")
    found = sorted(paths(tool, page))
    expected = sorted(
        path
        for path in VISIBLE
        if (
            path.startswith(CASES[case] + "/")
            if CASES[case]
            else not path.startswith(".")
        )
    )
    assert found == expected or (case == "explicit" and not found)
    return {"complete": True, "paths": found, "matches_expected": found == expected}


def probe(binary):
    binary = binary.resolve(strict=True)
    config = binary.parent / "configs/orchestral.cli.yaml"
    if not config.is_file():
        config = Path(__file__).resolve().parents[3] / "configs/orchestral.cli.yaml"
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        base = Path(tmp).resolve()
        work = base / "workspace"
        populate(work)
        plan = list(calls())
        requests = []

        def decide(body):
            n = len(requests)
            requests.append(body)
            return plan[n][1:] if n < len(plan) else "Done."

        server.error = None
        server.capacity = 131072
        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            proc = subprocess.run(
                [
                    binary,
                    "--config",
                    config,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--session-id",
                    "probe",
                    "--permissions",
                    "read-only",
                    "--input-mode",
                    "none",
                    "--no-skills",
                    "--no-mcp",
                    "Inspect search visibility.",
                ],
                cwd=work,
                env={
                    "HOME": str(base),
                    "ORCHESTRAL_HOME": str(base / "config"),
                    "TMPDIR": str(base),
                    "OPENAI_API_KEY": "offline",
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                stdin=subprocess.DEVNULL,
                timeout=20,
                capture_output=True,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
        assert proc.returncode == 0 and proc.stdout.strip() == b"Done."
        assert len(requests) == len(plan) + 1
        results = {case: {} for case in CASES}
        for (case, tool, args), body in zip(plan, requests[1:], strict=True):
            results[case][tool] = observation(case, tool, args, body)
        return {
            "scope": "Offline CLI, fixed replies. Each observation comes from the next model request.",
            "binary": sha(binary),
            "config": sha(config),
            "driver": sha(Path(__file__)),
            "fixture": sha(Path(__file__).with_name("archive_continuity.py")),
            "observations": results,
            "all_matched": all(
                row["matches_expected"]
                for group in results.values()
                for row in group.values()
            ),
        }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    (exe,) = sys.argv[1:]
    print(json.dumps(probe(Path(exe)), indent=2))
