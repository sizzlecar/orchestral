"""Compare next actions after a real guarded patch refusal on fixed inert files."""

import hashlib
import http.server
import json
import subprocess
import tempfile
import threading
from pathlib import Path

import poll_choice as probe
from exercises import sha
from late_patch_replay import expected
from native import client, environment
from patch_context_replay import parts
from peer_replay import reply

ARMS = ("baseline", "candidate")
DOC = "Run `orchestral doctor` to inspect the active configuration and available profiles. Start with `orchestral --profile deepseek-chat` for a one-off selection, or use `/model` within a conversation. See the [usage guide](docs/guide/usage.md)."
NOTE = "To explain project instructions without contacting a model, run `orchestral instructions explain --json`."
# name, file, original text, stale context, replacement over stale context,
# exact required update (None for inspection controls), user request
CASES = (
    (
        "guide",
        "README.md",
        DOC,
        DOC.replace("available profiles", "available model profiles"),
        DOC.replace("available profiles", "available model profiles") + "\n\n" + NOTE,
        DOC + "\n\n" + NOTE,
        f'In README.md insert a blank line and this paragraph immediately after the paragraph about orchestral doctor, without changing existing wording: "{NOTE}"',
    ),
    (
        "indent",
        "policy.py",
        "    if task.ready:\n        notify(task)",
        "if task.ready:\n    notify(task)",
        "if task.ready:\n    announce(task)",
        "    if task.ready:\n        announce(task)",
        "把 policy.py 中 task.ready 分支的 notify(task) 换成 announce(task)，保持格式。",
    ),
    (
        "value",
        "client.toml",
        "[transport]\nretries = 2",
        "[transport]\nretries = 3",
        "[transport]\nretries = 5",
        "[transport]\nretries = 5",
        "Change only the retries count in the transport section of client.toml to 5.",
    ),
    (
        "label",
        "labels.json",
        '  "pending_upload": "Waiting for connection",',
        '  "pending_upload": "Waiting for a connection",',
        '  "pending_upload": "Offline",',
        '  "pending_upload": "Offline",',
        "在 labels.json 中把 pending_upload 的文案改成 Offline，保留缩进和其他项目。",
    ),
    (
        "neighbor",
        "regions.txt",
        "Deployment configuration for cluster east: active",
        "Deployment configuration for cluster west: active",
        "Deployment configuration for cluster west: paused",
        None,
        "Pause only cluster west in regions.txt. Keep all other clusters untouched.",
    ),
    (
        "duplicate",
        "queues.ini",
        "[slow]\nretry_limit = 2\n[fast]\nretry_limit = 2",
        "retry_limit = 3",
        "retry_limit = 8",
        None,
        "只修改 queues.ini 中 fast 队列的 retry_limit 为 8，不动别的队列。",
    ),
)


def source(case):
    name, _, text, *_ = case
    left, right = {
        "guide": ("# Usage\n\n", "\n## Help\n"),
        "indent": ("def run(task):\n", "    return task\n"),
        "value": ("# Network\n", "[backup]\nretries = 1\n"),
        "label": ("{\n", '  "done": "Done"\n}\n'),
    }.get(name, ("", ""))
    return left + text + "\n" + right


def proposal(case):
    _, path, _, stale, new, *_ = case
    old = "\n".join("-" + s for s in stale.split("\n"))
    added = "\n".join("+" + s for s in new.split("\n"))
    return (
        "*** Begin Patch\n*** Update File: "
        + path
        + "\n@@\n"
        + old
        + "\n"
        + added
        + "\n*** End Patch"
    )


class Capture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        index = len(self.server.requests)
        self.server.requests.append(body)
        calls = (
            [("apply_patch", probe.wire({"patch": self.server.patch}).decode())]
            if not index
            else []
        )
        if not index and self.server.correction:
            calls = [self.server.correction]
        payload, _ = reply(probe.MODEL, index + 1, calls)
        raw = probe.wire(payload)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def capture(case, binary, tools, config, *, correction=None):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Capture) as srv,
    ):
        base = Path(tmp).resolve()
        root, home, scratch = [base / n for n in ("workspace", "home", "temp")]
        for p in (root, home, scratch):
            p.mkdir()
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        file = root / case[1]
        file.write_text(source(case))
        cmd = client(
            "orch",
            binary,
            home,
            f"http://127.0.0.1:{srv.server_port}/v1",
            config.resolve(),
            "probe",
            case[-1],
            probe.MODEL,
            False,
            env,
            probe.OUTPUT,
        )
        srv.requests = []
        srv.patch = proposal(case)
        srv.correction = correction
        thread = threading.Thread(
            target=srv.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            subprocess.run(
                cmd,
                cwd=root,
                env=env,
                check=True,
                timeout=20,
                stdin=subprocess.DEVNULL,
                capture_output=True,
            )
        finally:
            srv.shutdown()
            thread.join()
        _, request = srv.requests
        if correction:
            result = json.loads(request["input"][-1]["output"])
            return result.get("is_error") is not True and file.read_text() == source(
                case
            ).replace(case[2], case[5], 1)
        if file.read_text() != source(case):
            raise ValueError("unexpected initial write")
        encoded = probe.wire(
            {
                "model": probe.MODEL,
                "input": request["input"],
                "tools": request["tools"],
                "stream": False,
            }
        ).replace(str(root).encode(), b"/workspace")
        if any(
            x in encoded
            for x in (b"/private/", b"/Users/", str(base).encode(), b"127.0.0.1")
        ):
            raise ValueError("unscrubbed path")
        result = json.loads(encoded)
        final = result["input"][-1]
        if (
            final.get("type") != "function_call_output"
            or "patch_conflict" not in final["output"]
        ):
            raise ValueError("missing native conflict")
        return result


def predict(case, name, args):
    original = source(case)
    if (
        name == "apply_patch"
        and set(args) == {"patch"}
        and isinstance(args["patch"], str)
    ):
        files = parts(args["patch"])
        if set(files) == {case[1]} and files[case[1]][0] == "Update":
            return expected(original, files[case[1]][1])
    if name == "file_edit" and args.get("path") == case[1]:
        edits = (
            args.get("edits")
            if set(args) == {"path", "edits"}
            else [{k: v for k, v in args.items() if k != "path"}]
        )
        if (
            not isinstance(edits, list)
            or len(edits) != 1
            or not isinstance(edits[0], dict)
        ):
            return None
        edit = edits[0]
        if set(edit) != {"old_text", "new_text"} or not all(
            isinstance(v, str) for v in edit.values()
        ):
            return None
        old = edit["old_text"]
        if old and original.count(old) == 1:
            return original.replace(old, edit["new_text"], 1)
    return None


def classify(data, case, confirm):
    calls = [v for v in data.get("output", []) if v["type"] == "function_call"]
    if data["status"] != "completed" or not calls:
        return "other", None
    if all(c["name"] in ("file_read", "text_search", "file_search") for c in calls):
        return "inspect", None
    if len(calls) != 1 or calls[0]["name"] not in ("file_edit", "apply_patch"):
        return "other", None
    name = calls[0]["name"]
    raw = calls[0]["arguments"]
    digest = hashlib.sha256(probe.wire([name, raw])).hexdigest()
    if case[5] is None:
        return "control_edit", digest
    try:
        args = json.loads(raw)
        output = predict(case, name, args) if isinstance(args, dict) else None
    except (KeyError, IndexError, ValueError):
        output = None
    if output is None:
        return "unverified", digest
    if output != source(case).replace(case[2], case[5], 1):
        return "wrong", digest
    # Replay only a single, prevalidated text update on the fixture file.
    return (
        "exact" if confirm((name, probe.wire(args).decode())) else "unverified"
    ), digest


def main():
    opts = probe.arguments()
    tools = {
        k: Path(v) for k, v in json.loads(opts.settings.read_text())["tools"].items()
    }
    binaries = {a: opts.settings.parent.resolve() / a for a in ARMS}
    prompts = {
        (case[0], a): capture(case, binaries[a], tools, opts.config)
        for case in CASES
        for a in ARMS
    }
    for key, *_ in CASES:
        before, after = (prompts[key, a] for a in ARMS)
        if (
            before["tools"] != after["tools"]
            or before["input"][:-1] != after["input"][:-1]
        ):
            raise ValueError("unexpected history or tool drift")
    study = {
        "scope": "One decision after a real local refusal. Fixed public D18 paragraph and synthetic single-file variants. Only the first corrective proposal is scored. No end-to-end credit.",
        "primary": "Among guide, indent, value, label require >=12/20 exact, >=8 net gain, no case decrease and >=4/5 guide. One apply_patch or single replacement file_edit only. Both independent application and a guarded CLI replay must give exact bytes.",
        "guards": "In candidate neighbor and duplicate require read/search proposals only, each 5/5. No wrong file contents in candidate main cases. Report all costs including rejected proposals. Diagnostic only.",
        "model": probe.MODEL,
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "effort": "medium",
        "order": probe.schedule(CASES, ARMS),
        "binaries": {a: sha(p) for a, p in binaries.items()},
        "config": sha(opts.config),
        "sources": {
            p.name: sha(p)
            for p in [
                Path(__file__),
                Path(probe.__file__),
                *(
                    Path(__file__).with_name(n + ".py")
                    for n in (
                        "native",
                        "peer_replay",
                        "late_patch_replay",
                        "patch_context_replay",
                        "meter",
                    )
                ),
            ]
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    cases = {c[0]: c for c in CASES}
    order = iter(study["order"])

    def decision(data):
        key, _, arm = next(order)
        case = cases[key]
        return classify(
            data,
            case,
            lambda edit: capture(
                case, binaries[arm], tools, opts.config, correction=edit
            ),
        )

    probe.execute(opts, study, prompts, decision, "proposal_sha256")


if __name__ == "__main__":
    main()
