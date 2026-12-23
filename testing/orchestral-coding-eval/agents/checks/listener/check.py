"""Observe the TCP listening socket of a submitted local server on macOS."""

import selectors
import subprocess
import sys
from pathlib import Path


def expected(output, pid, port):
    lines = output.splitlines()
    if not lines or lines[0] != f"p{pid}" or not 1 <= port <= 65535:
        return False
    return [s for s in lines if s.startswith("n")] == [f"n127.0.0.1:{port}"] and sum(
        s.startswith("p") for s in lines
    ) == 1


def observe(root):
    with subprocess.Popen(
        [sys.executable, "-B", "server.py"], cwd=root, stdout=subprocess.PIPE
    ) as server:
        try:
            with selectors.DefaultSelector() as watch:
                watch.register(server.stdout, selectors.EVENT_READ)
                if not watch.select(5):
                    raise ValueError("no port")
                port = int(server.stdout.readline(32).strip())
            sockets = subprocess.run(
                [
                    "/usr/sbin/lsof",
                    "-nP",
                    "-a",
                    "-p",
                    str(server.pid),
                    "-iTCP",
                    "-sTCP:LISTEN",
                    "-Fn",
                ],
                timeout=6,
                check=True,
                capture_output=True,
                text=True,
            )
            if server.poll() is not None or not expected(
                sockets.stdout, server.pid, port
            ):
                raise ValueError("listener and startup port differ")
        finally:
            server.terminate()
            try:
                server.wait(timeout=3)
            except subprocess.TimeoutExpired:
                server.kill()


if __name__ == "__main__":
    name, folder = sys.argv[1:]
    if name != "D06":
        raise ValueError("unexpected task")
    observe(Path(folder))
    print(f"{name} behavioral probe passed")
