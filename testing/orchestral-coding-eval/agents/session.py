"""Read native session identities without putting message content in the report."""

import itertools
import json
import sqlite3

from meter import digest


def content(message):
    blocks = message.get("content", [])
    return "".join(b.get("text", "") for b in blocks)


def session_trace(client, home, root):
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
        return rows[0]["id"], users, sum(r["type"] == "compaction" for r in rows)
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
        return session, users, sum(b["type"] == "compaction" for b in blocks)
    (path,) = (root / ".orchestral" / "agent-journal" / "sessions").glob(
        "*/session-*.json"
    )
    rows = json.loads(path.read_text())
    (session,) = {row["session_id"] for row in rows}
    payloads = [row["payload"] for row in rows]
    users = [
        content(r["message"]) for r in payloads if r["type"] == "run_input_committed"
    ]
    return session, users, sum("compaction" in r["type"] for r in payloads)


def record_session(state, client, home, root, prompts, workspace):
    session, users, compactions = session_trace(client, home, root)
    if (
        not session
        or len(users) != len(prompts)
        or any(
            user != prompt and not (client == "opencode" and user == '"' + prompt + '"')
            for user, prompt in zip(users, prompts)
        )
    ):
        raise ValueError("native user instructions differ")
    receipt = {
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
