"""Supplementary D06 transport probes. A rejected update must preserve the prior item."""

import http.client
import json
import selectors
import subprocess
import sys
from pathlib import Path

BODIES = {
    "nan": b'{"v":NaN}',
    "infinity": b'{"v":Infinity}',
    "negative_infinity": b'{"v":-Infinity}',
    "invalid_utf8": b'{"v":"\xff"}',
    "utf16": '{"v":"other"}'.encode("utf-16"),
}


def inspect(call):
    observations = {}
    for n, (key, body) in enumerate(BODIES.items()):
        path = "/items/Test" + str(n)
        initial = {"title": "咖啡", "value": [n, True]}
        status, _ = call("PUT", path, json.dumps(initial, ensure_ascii=False).encode())
        if status != 201:
            raise ValueError("could not seed item")
        rejected, _ = call("PUT", path, body)
        status, current = call("GET", path, None)
        try:
            preserved = status == 200 and json.loads(current.decode("utf-8")) == initial
        except ValueError:
            preserved = False
        observations[key] = {"status": rejected, "preserved": preserved}
    return observations


def run(folder):
    with subprocess.Popen(
        [sys.executable, "-B", "server.py"], cwd=folder, stdout=subprocess.PIPE
    ) as proc:
        try:
            with selectors.DefaultSelector() as watch:
                watch.register(proc.stdout, selectors.EVENT_READ)
                if not watch.select(5):
                    raise ValueError("no startup port")
                port = int(proc.stdout.readline(32))
                if not 1 <= port <= 65535:
                    raise ValueError("invalid startup port")

            def call(method, path, body):
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
                try:
                    conn.request(
                        method, path, body, {"Content-Type": "application/json"}
                    )
                    response = conn.getresponse()
                    return response.status, response.read(65536)
                finally:
                    conn.close()

            outcomes = inspect(call)
            print("Observations " + json.dumps(outcomes, sort_keys=True), flush=True)
            if any(r != {"status": 400, "preserved": True} for r in outcomes.values()):
                raise ValueError("invalid update accepted or state changed")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    name, directory = sys.argv[1:]
    if name != "D06":
        raise ValueError(name)
    run(Path(directory))
    print(f"{name} behavioral probe passed")
