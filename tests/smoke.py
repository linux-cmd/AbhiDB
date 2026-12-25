"""Exercise the real KernletDB server and client using only disposable files."""

import os
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from protocol import read_reply


@contextmanager
def server(data_dir):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    # No network exposure, periodic snapshots, or user files.
    proc = subprocess.Popen(
        [sys.executable, str(ROOT / "server.py"), "--port", str(port),
         "--snapshot-interval", "3600"],
        cwd=data_dir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and proc.poll() is None:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            raise RuntimeError("Test server did not start")
        yield port
    finally:
        # Force a test-process exit so a final snapshot cannot mask WAL defects.
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=5)


@contextmanager
def commands(port):
    with socket.create_connection(("127.0.0.1", port), timeout=3) as conn:
        with conn.makefile("rb") as stream:
            def send(line):
                conn.sendall((line + "\r\n").encode("utf-8"))
                reply = read_reply(stream)
                if reply.kind == "error":
                    raise AssertionError(reply.value)
                return reply.value
            yield send


def run():
    with tempfile.TemporaryDirectory(prefix="abhidb-smoke-") as scratch:
        data = Path(scratch)
        with server(data) as port:
            with commands(port) as send:
                assert send("PING") == "PONG"
                assert send("INFO").startswith("# AbhiDB"), "legacy INFO framing changed"
                assert send('SET example "hello world"') == "OK"
                assert send("GET example") == "hello world"
                assert send("TTL example") == -1
                assert send("SET short temporary EX 1") == "OK"
                assert send("GET short") == "temporary"
                assert send("TTL short") in (0, 1)
                assert send("SET remove-me value") == "OK"
                assert send("SAVE") == "OK"
                assert send("DEL remove-me") == 1
                assert send("SET wal-only retained") == "OK"
                # Check expiry against a deadline rather than a fragile sleep.
                expires = time.monotonic() + 3
                while send("GET short") is not None and time.monotonic() < expires:
                    time.sleep(0.05)
                assert send("GET short") is None
                assert send("TTL short") == -2
        with server(data) as port:
            with commands(port) as send:
                assert send("GET example") == "hello world"
                assert send("GET wal-only") == "retained"
                assert send("GET short") is None
                assert send("GET remove-me") is None, "DEL was lost on WAL recovery"
            result = subprocess.run(
                [sys.executable, str(ROOT / "client.py"), "--port", str(port),
                 "--benchmark", "--count", "5"],
                cwd=data,
                env={**os.environ, "PYTHONIOENCODING": "utf-8"},
                capture_output=True, text=True, encoding="utf-8", timeout=10,
                check=True,
            )
            assert "KernletDB benchmark" in result.stdout
            assert "5 SET + 5 GET ops" in result.stdout
            interactive = subprocess.run(
                [sys.executable, str(ROOT / "client.py"), "--port", str(port)],
                cwd=data, input="PING\nQUIT\n",
                env={**os.environ, "PYTHONIOENCODING": "utf-8"},
                capture_output=True, text=True, encoding="utf-8", timeout=10,
                check=True,
            )
            assert "KernletDB CLI" in interactive.stdout
            assert "kernletdb>" in interactive.stdout
            assert "PONG" in interactive.stdout
            with commands(port) as send:
                assert send("GET example") == "hello world"
                assert send("KEYS bench:*") == []
        with server(data) as port:
            with commands(port) as send:
                assert send("GET example") == "hello world"
                assert send("KEYS bench:*") == []
        assert (data / "abhidb.wal").is_file()
        assert (data / "abhidb.snapshot.json").is_file()
        assert (data / "abhidb.log").is_file()
    print("PASS: KernletDB CLI branding, TCP SET/GET/TTL, snapshot and WAL restart, DEL recovery, benchmark isolation")


if __name__ == "__main__":
    run()
