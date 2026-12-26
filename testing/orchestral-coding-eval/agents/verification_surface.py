"""Compare the two native clients' actual prompts and tools against a local responder."""

import json
import sys
from pathlib import Path

from edit_capture import capture, wire
from exercises import save, sha
from meter import digest
from verification_inputs import ARMS


def checks(base, trial):
    rows = []
    for path, instructions in [
        ("README.md", None),
        ("API.md", "Always run the required validation command."),
        ("notes.txt", None),
        ("notes.txt", "Do not launch additional commands."),
    ]:
        systems = {}
        schemas = set()
        for arm, root in (("current", base), ("inputs", trial)):
            body = capture(
                root / "orch.settings.json",
                root / "jobs/agent-config.yaml",
                "orch",
                "Update the title.",
                path,
                "Private placeholder",
                "placeholder",
                "title",
                instructions=instructions,
            )
            (text,) = [
                msg["content"] for msg in body["input"] if msg.get("role") == "system"
            ]
            if (
                "Private placeholder" in text
                or (instructions and instructions not in text)
                or text.count(ARMS[arm]) != int(path.endswith(".md"))
            ):
                raise ValueError("unanticipated document or instruction")
            systems[arm] = text
            schemas.add(digest(wire(body["tools"]).decode()))
        if (
            len(schemas) != 1
            or systems["current"].replace(ARMS["current"], ARMS["inputs"])
            != systems["inputs"]
        ):
            raise ValueError("unexpected system prompt or schema change")
        rows.append(
            {
                "path": path,
                "instructions": instructions,
                "tools": schemas.pop(),
                "systems": {arm: digest(s) for arm, s in systems.items()},
            }
        )
    return {
        "scope": "Local native read, edit and next request. Same schemas and system except proposed verification wording with project docs. No provider or task credit.",
        "executables": [
            json.loads((r / "plan.json").read_text())["configs"]["orch"]["client"][
                "sha256"
            ]
            for r in (base, trial)
        ],
        "driver": sha(Path(__file__)),
        "rows": rows,
    }


if __name__ == "__main__":
    base, trial, out = map(Path, sys.argv[1:])
    save(out, checks(base, trial))
