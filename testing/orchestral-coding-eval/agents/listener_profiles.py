"""Compare macOS command descriptions without executing any host-approved tool."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

from exercises import save, sha
from listener_choice import INFO, SYSTEM
from listener_surface import probe
from meter import digest
from poll_choice import schemas

PROFILES = {
    "denied": {},
    "target": {"network_targets": ["127.0.0.1:8715"]},
    "approval": {"allow_host_execution": True},
    "host_only": {"allow_host_execution": True, "sandboxed_execution_enabled": False},
}


def settings_for(base, binary):
    data = json.loads(base.read_text())
    data["tools"]["orch"] = str(binary)
    data["identities"]["orch"] = {
        "sha256": sha(binary),
        "version": subprocess.check_output([binary, "--version"], text=True).strip(),
    }
    return data


def compare(root, candidate):
    path = root / "orch.settings.json"
    base = json.loads(path.read_text())
    cfg = yaml.safe_load((root / "jobs/agent-config.yaml").read_bytes())
    assert not cfg["tools"]["exec"]["allow_host_execution"]
    assert cfg["tools"]["exec"]["network_targets"] == []
    rows = {}
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        (folder / "jobs").mkdir()
        settings = folder / "orch.settings.json"
        file = folder / "jobs/agent-config.yaml"
        changed = settings_for(path, candidate)
        assert changed["identities"]["orch"] != base["identities"]["orch"]
        for profile, edits in PROFILES.items():
            config = json.loads(json.dumps(cfg))
            config["tools"]["exec"].update(edits)
            file.write_text(yaml.safe_dump(config))
            row = {}
            old = None
            for label, spec in (("base", base), ("candidate", changed)):
                settings.write_text(json.dumps(spec))
                tools, _system = schemas(settings, file, system_digest=SYSTEM)
                (cmd,) = [t for t in tools if t["name"] == "exec_command"]
                row[label] = digest(json.dumps(tools, sort_keys=True))
                if label == "base":
                    old = json.loads(json.dumps(tools))
                    assert INFO not in cmd["description"]
                else:
                    if profile == "denied":
                        assert cmd["description"].endswith(INFO)
                        cmd["description"] = cmd["description"].removesuffix(INFO)
                    assert tools == old
                if profile == "denied":
                    evidence = probe(folder)
                    assert evidence["bind_denied"] and evidence["exit"] == 17
                    row[label + "_bind"] = evidence
            rows[profile] = row
    return {
        "driver": sha(Path(__file__)),
        "system": SYSTEM,
        "info": INFO,
        "profiles": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[3]), compare(Path(sys.argv[1]), Path(sys.argv[2]).resolve()))
