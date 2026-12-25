"""Replay a recorded large read and controls against two local CLI binaries."""

import hashlib
import http.server
import json
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import yaml
from archive_continuity import Fixture, last
from preview_repair import COMMAND, FILES, TICKET

ORIGINAL = "b6785460cad83e5be9d93257cfdc7943dda88dbc8fdaaf9431c2893b7b6f27ef"


LONG = "95fd0448be27fa850a558eeb69434af0ade785dc6a8f72b96aa4e66f30062c6d"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def probe(binary, config, case):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        settings = yaml.safe_load(config.read_bytes())
        settings["agent"].update(max_context_tokens=131072, reserved_output_tokens=4096)
        host_limit = 8192 if case == "host" else None
        settings["tools"]["max_inline_output_bytes"] = host_limit
        if case == "policy":
            settings["tools"]["max_output_bytes"] = 10000
        cfg = root / "local.yaml"
        cfg.write_text(yaml.safe_dump(settings))
        for name, text in FILES.items():
            if case == "long_cleanup" and name == "test_app.py":
                text = text.replace("range(5):", "range(100):")
            (root / name).write_text(text)
        cmd = COMMAND
        if case == "unicode":
            cmd = """python3 -B -c 'print("测🦀\\"\\"\\"\\n" * 5000)'"""
        pages = []
        artifact = None
        args = {} if case == "implicit" else {"max_bytes": 50000}
        if case == "long_cleanup":
            args = {"max_bytes": 60000}
        if case == "find":
            args = {"find": "FAIL", "max_bytes": 1200}

        def decide(body):
            nonlocal artifact
            assert body.get("tools")
            if body["messages"][-1]["role"] != "tool":
                assert artifact is None
                return "exec_command", {"cmd": cmd}
            result = last(body)["result"]
            if artifact is None:
                assert result["kind"] == "artifact"
                artifact = result["artifact"]
            else:
                assert result["artifact_ref"] == artifact["artifact_ref"]
                assert result["digest"] == artifact["digest"]
                if not pages and case == "find":
                    assert result["match_found"] and result["content"].startswith(
                        "FAIL"
                    )
                else:
                    assert result["offset"] == (
                        pages[-1]["next_offset"] if pages else 0
                    )
                assert (
                    result["next_offset"] - result["offset"]
                    == result["bytes_read"]
                    == len(result["content"].encode())
                    > 0
                )
                assert result["bytes_read"] <= args.get("max_bytes", 32768)
                assert result["complete"] == (
                    result["next_offset"] == result["total_bytes"]
                )
                cap = {
                    "policy": 10000,
                    "host": 8192,
                    "small": 15360,
                    "implicit": 31744,
                }.get(case, 63488)
                assert (
                    len(
                        json.dumps(
                            result, ensure_ascii=False, separators=(",", ":")
                        ).encode()
                    )
                    <= cap
                )
                pages.append(result)
                assert len(pages) < 16
                if result["complete"]:
                    return "Done."
                args["offset"] = result["next_offset"]
            return "artifact_read", {"artifact_ref": artifact["artifact_ref"], **args}

        with http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server:
            server.capacity = 65536 if case == "small" else 131072
            server.error = None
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
                        cfg,
                        "--base-url",
                        f"http://127.0.0.1:{server.server_port}",
                        "--no-skills",
                        "--no-mcp",
                        "Inspect the command output.",
                    ],
                    cwd=root,
                    env={
                        "HOME": tmp,
                        "TMPDIR": tmp,
                        "ORCHESTRAL_HOME": str(root / "config"),
                        "OPENAI_API_KEY": "offline",
                        "PATH": "/opt/homebrew/bin:/usr/bin:/bin",
                        "LC_ALL": "C",
                    },
                    text=True,
                    capture_output=True,
                    timeout=20,
                    check=False,
                )
                if server.error:
                    raise server.error
                assert proc.returncode == 0 and proc.stdout.strip() == "Done.", (
                    proc.stderr
                )
            finally:
                server.shutdown()
                thread.join()
        data = "".join(p["content"] for p in pages)
        if case != "find":
            assert hashlib.sha256(data.encode()).hexdigest() == artifact["digest"]
            if case == "unicode":
                assert json.loads(data)["stdout"] == '测🦀"""\n' * 5000 + "\n"
            else:
                assert TICKET in json.loads(data)["stdout"]
        # Independently verify the actual bytes above, then compare to the
        # recorded result using its clock value. Never rewrite a page.
        canonical, sep, elapsed = data.rpartition(',"wall_time_seconds":')
        assert sep and float(elapsed[:-1]) >= 0 and elapsed.endswith("}")
        clock = "0.113988333}" if case == "long_cleanup" else "0.111379292}"
        normalized = hashlib.sha256((canonical + sep + clock).encode()).hexdigest()
        if case == "policy":
            result = json.loads(data)
            assert result["truncated"] and result["dropped_bytes"] == 29828
        elif case == "long_cleanup":
            assert normalized == LONG, normalized
        elif case not in ("unicode", "find"):
            assert normalized == ORIGINAL, normalized
        return {
            "digest": artifact["digest"],
            "normalized_digest": normalized,
            "pages": [p["bytes_read"] for p in pages],
            "first_page_has_ticket": TICKET in pages[0]["content"],
        }


def main():
    if not __debug__:
        raise RuntimeError("Checks require assertions")
    old, new, config = (Path(s).resolve(strict=True) for s in sys.argv[1:])
    rows = {}
    for case in (
        "original",
        "long_cleanup",
        "implicit",
        "find",
        "small",
        "host",
        "policy",
        "unicode",
    ):
        before, after = [probe(b, config, case) for b in (old, new)]
        assert before["normalized_digest"] == after["normalized_digest"]
        if case in ("original", "long_cleanup", "unicode"):
            assert len(before["pages"]) > len(after["pages"])
        else:
            assert before["pages"][:-1] == after["pages"][:-1] and len(
                before["pages"]
            ) == len(after["pages"])
            assert before["first_page_has_ticket"] == after["first_page_has_ticket"]
        rows[case] = {"before": before, "after": after}
    for key in ("original", "long_cleanup"):
        pair = rows[key]
        assert (
            pair["before"]["pages"][:1] == [31071] and len(pair["before"]["pages"]) == 2
        )
        assert not pair["before"]["first_page_has_ticket"]
        assert (
            len(pair["after"]["pages"]) == 1 and pair["after"]["first_page_has_ticket"]
        )
    print(
        json.dumps(
            {
                "scope": "Offline scripted read. No inference about model actions or time.",
                "before": digest(old),
                "after": digest(new),
                "driver": digest(Path(__file__)),
                "config": digest(config),
                "cases": rows,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
