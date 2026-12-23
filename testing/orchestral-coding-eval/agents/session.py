"""Read native session identities without putting message content in the report."""

import hashlib
import itertools
import json
import re
import sqlite3
import stat

from meter import digest, quoted_argument


def content(message):
    blocks = message.get("content", [])
    return "".join(b.get("text", "") for b in blocks)


def regular_file(path, size=None):
    if (
        not path.is_file()
        or path.resolve() != path.absolute()
        or not stat.S_ISREG(path.lstat().st_mode)
    ):
        raise ValueError("missing or linked native evidence")
    if size is not None and path.stat().st_size != size:
        raise ValueError("native evidence size mismatch")
    return path.read_bytes()


def blob_key(result):
    ref = result["artifact"]
    key = ref["artifact_ref"]
    size = result["byte_size"]
    if not (
        isinstance(key, str)
        and re.fullmatch("[a-f0-9]{64}", key)
        and key == ref["digest"]
        and type(size) is int
        and 0 <= size <= 64 * 1024 * 1024
    ):
        raise ValueError("invalid native artifact reference")
    return key, size


def checked_blob(path, key, size):
    raw = regular_file(path, size)
    if len(raw) != size or hashlib.sha256(raw).hexdigest() != key:
        raise ValueError("native artifact content changed")
    return raw


def retained_outputs(event):
    if event["type"] != "tool_exchange_committed":
        return
    for item in event["tool"]["content"]:
        result = item["result"]
        if (
            not isinstance(result, dict)
            or result.get("kind") != "artifact"
            or result.get("media_type") != "application/json"
        ):
            continue
        if result["artifact"] not in event.get("retained_artifacts", []):
            raise ValueError("missing retained artifact")
        yield item, blob_key(result)


def archive_outputs(payloads, root, state):
    # Only archive the host's retained references. Inline JSON from a tool
    # cannot by itself authorize reading other files in the workspace.
    artifacts = {}
    for event in payloads:
        for _, (key, size) in retained_outputs(event):
            if key in artifacts:
                if size != artifacts[key]:
                    raise ValueError("inconsistent native artifact sizes")
                continue
            dest = state / "artifacts" / key
            if dest.exists():
                checked_blob(dest, key, size)
            else:
                source = root / ".orchestral" / "artifacts" / f"blob-{key}.data"
                data = checked_blob(source, key, size)
                dest.parent.mkdir(mode=0o700, exist_ok=True)
                if dest.parent.resolve() != dest.parent.absolute():
                    raise ValueError("linked evidence directory")
                with dest.open("xb") as out:
                    out.write(data)
            artifacts[key] = size
    return artifacts


def session_trace(client, home, root, state):
    if client == "pi":
        (path,) = (home / "pi" / "sessions").rglob("*.jsonl")
        rows = list(map(json.loads, path.read_text().splitlines()))
        if rows[0]["type"] != "session" or any(
            r.get("parentId") != prev["id"] for prev, r in itertools.pairwise(rows[1:])
        ):
            raise ValueError("unexpected Pi session chain")
        users = [
            content(r["message"])
            for r in rows
            if r.get("message", {}).get("role") == "user"
        ]
        return rows[0]["id"], users, sum(r["type"] == "compaction" for r in rows), {}
    if client == "opencode":
        path = home / "data" / "opencode" / "opencode.db"
        db = sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True)
        try:
            parts = list(
                db.execute("""
                SELECT m.session_id,p.data FROM message m JOIN part p ON p.message_id=m.id
                WHERE json_extract(m.data,'$.role')='user'
                ORDER BY m.time_created,m.id,p.time_created,p.id
            """)
            )
        finally:
            db.close()
        (session,) = {s for s, _ in parts}
        blocks = [json.loads(p) for _, p in parts]
        users = [
            b["text"] for b in blocks if b["type"] == "text" and not b.get("synthetic")
        ]
        return session, users, sum(b["type"] == "compaction" for b in blocks), {}
    (path,) = (root / ".orchestral" / "agent-journal" / "sessions").glob(
        "*/session-*.json"
    )
    raw = regular_file(path)
    rows = json.loads(raw)
    (session,) = {row["session_id"] for row in rows}
    payloads = [row["payload"] for row in rows]
    users = [
        content(r["message"]) for r in payloads if r["type"] == "run_input_committed"
    ]
    return (
        session,
        users,
        sum("compaction" in r["type"] for r in payloads),
        {
            "journal_sha256": hashlib.sha256(raw).hexdigest(),
            "artifacts": archive_outputs(payloads, root, state),
        },
    )


def record_session(state, client, home, root, prompts, workspace):
    session, users, compactions, evidence = session_trace(client, home, root, state)
    if (
        not session
        or len(users) != len(prompts)
        or any(
            user != prompt
            and not (
                client == "opencode"
                and user in ('"' + prompt + '"', quoted_argument(prompt))
            )
            for user, prompt in zip(users, prompts)
        )
    ):
        raise ValueError("native user instructions differ")
    receipt = {
        **evidence,
        "session": digest(session),
        "workspace_sha256": workspace,
        "prompts": [digest(p) for p in prompts],
        "compactions": compactions,
    }
    if len(prompts) > 1:
        previous = json.loads((state / f"turn-{len(prompts) - 1}.session").read_text())
        if (
            previous["session"] != receipt["session"]
            or previous["prompts"] != receipt["prompts"][:-1]
        ):
            raise ValueError("native session did not resume")
    (state / f"turn-{len(prompts)}.session").write_text(json.dumps(receipt))
