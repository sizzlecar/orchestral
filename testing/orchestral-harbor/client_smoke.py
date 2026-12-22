"""Check packaged clients against local task images without network or API keys."""

import argparse
import hashlib
import json
import subprocess
import sys
from pathlib import Path

BINARIES = {
    "orch": "orchestral",
    "pi": "node_modules/.bin/pi",
    "opencode": "node_modules/opencode-linux-arm64/bin/opencode",
}
NODE = "node_modules/node-linux-arm64/bin/node"


def sha256(path):
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def check(root, image):
    image_id = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", image], text=True
    ).strip()
    result = {}
    for name, binary in BINARIES.items():
        path = f"/opt/clients/{binary}"
        command = [f"/opt/clients/{NODE}", path] if name == "pi" else [path]
        invocation = [
            "docker",
            "run",
            "--rm",
            "--pull=never",
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--user",
            f"{root.stat().st_uid}:{root.stat().st_gid}",
            "--security-opt=no-new-privileges",
            "--tmpfs",
            "/tmp:rw,size=128m",
            "--mount",
            f"type=bind,src={root},dst=/opt/clients,readonly",
            "-e",
            "HOME=/tmp",
            "-e",
            "OPENCODE_DISABLE_AUTOUPDATE=true",
            "--entrypoint",
            command[0],
            image_id,
            *command[1:],
            "--version",
        ]
        run = subprocess.run(
            invocation,
            stdin=subprocess.DEVNULL,
            text=True,
            capture_output=True,
            timeout=45,
            check=False,
        )
        result[name] = {
            "exit": run.returncode,
            "version": run.stdout.strip()[:120],
            "error": run.stderr.strip()[:300] if run.returncode else None,
        }
    return {"image": image, "id": image_id, "clients": result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("clients", type=Path)
    parser.add_argument("images", nargs="+")
    args = parser.parse_args()
    root = args.clients.resolve(strict=True)
    hashes = {
        file: sha256(root / file)
        for file in [*BINARIES.values(), NODE, "package-lock.json"]
    }
    rows = [check(root, image) for image in args.images]
    ok = all(
        r["exit"] == 0 and r["version"] for row in rows for r in row["clients"].values()
    ) and all(
        len({row["clients"][client]["version"] for row in rows}) == 1
        for client in BINARIES
    )
    print(json.dumps({"sha256": hashes, "images": rows, "consistent": ok}, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
