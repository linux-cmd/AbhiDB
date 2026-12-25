"""Interactive KernletDB client and small benchmark runner."""

from __future__ import annotations

import argparse
import socket
import sys
import time
from typing import List, Optional
from uuid import uuid4

import protocol

__author__ = "Abhijay Panwar"

# ANSI colour codes; emptied out if the terminal cannot display them.
GREEN = "\033[32m"
RED = "\033[31m"
YELLOW = "\033[33m"
CYAN = "\033[36m"
BOLD = "\033[1m"
RESET = "\033[0m"


def _enable_ansi() -> None:
    """Try to make ANSI colours work on Windows too."""
    if sys.platform != "win32":
        return
    try:
        import ctypes

        kernel32 = ctypes.windll.kernel32
        # -11 == STD_OUTPUT_HANDLE; 0x0004 == ENABLE_VIRTUAL_TERMINAL_PROCESSING.
        kernel32.SetConsoleMode(kernel32.GetStdHandle(-11), 7)
    except Exception:  # noqa: BLE001 - colour is a nicety, never fatal
        pass


class AbhiClient:
    """A thin synchronous client wrapping a single TCP connection to KernletDB."""

    def __init__(self, host: str = "127.0.0.1", port: int = 6380) -> None:
        """Connect and set up a buffered reader for replies."""
        self.host = host
        self.port = port
        self.sock = socket.create_connection((host, port))
        # A buffered binary reader makes length-prefixed reply parsing trivial.
        self._reader = self.sock.makefile("rb")

    def send(self, line: str) -> protocol.Reply:
        """Send one command line and read one reply."""
        self.sock.sendall(line.encode(protocol.ENCODING) + protocol.CRLF)
        return protocol.read_reply(self._reader)

    def close(self) -> None:
        """Close the reader and underlying socket."""
        try:
            self._reader.close()
        finally:
            self.sock.close()


def format_reply(reply: protocol.Reply, indent: int = 0) -> str:
    """Turn a protocol reply into something nice for the terminal."""
    pad = "  " * indent
    if reply.kind == "status":
        return f"{GREEN}{reply.value}{RESET}"
    if reply.kind == "error":
        return f"{RED}(error) {reply.value}{RESET}"
    if reply.kind == "int":
        return f"{CYAN}(integer) {reply.value}{RESET}"
    if reply.kind == "nil":
        return f"{YELLOW}(nil){RESET}"
    if reply.kind == "bulk":
        return f"{reply.value}"
    if reply.kind == "array":
        items = reply.value or []
        if not items:
            return f"{YELLOW}(empty array){RESET}"
        lines = []
        for index, item in enumerate(items, start=1):
            rendered = format_reply(item, indent + 1)
            lines.append(f"{pad}{index}) {rendered}")
        return "\n".join(lines)
    return str(reply.value)


def repl(host: str, port: int) -> None:
    """Run the interactive prompt."""
    _enable_ansi()
    try:
        import readline  # noqa: F401 - importing wires up history + line editing
    except ImportError:
        pass  # Not available on stock Windows Python; basic editing still works.

    try:
        client = AbhiClient(host, port)
    except OSError as exc:
        print(f"{RED}Could not connect to {host}:{port} -- {exc}{RESET}")
        sys.exit(1)

    print(f"{BOLD}KernletDB CLI{RESET} -- connected to {host}:{port}")
    print(f"Type commands, or {CYAN}HELP{RESET} / {CYAN}QUIT{RESET}.")

    try:
        while True:
            try:
                line = input(f"{BOLD}kernletdb>{RESET} ").strip()
            except EOFError:
                print()
                break
            if not line:
                continue
            upper = line.upper()
            if upper in {"QUIT", "EXIT"}:
                break
            if upper == "HELP":
                _print_help()
                continue
            try:
                reply = client.send(line)
            except ConnectionError as exc:
                print(f"{RED}Connection lost: {exc}{RESET}")
                break
            print(format_reply(reply))
    except KeyboardInterrupt:
        print()
    finally:
        client.close()
        print("Bye.")


def _print_help() -> None:
    """Print a short cheat-sheet of supported commands."""
    print(
        f"""{BOLD}Supported commands:{RESET}
  {CYAN}Strings{RESET}  SET key value [EX seconds] | GET key | INCR key
  {CYAN}Keys{RESET}     DELETE key | EXISTS key | KEYS pattern | TTL key | EXPIRE key secs
  {CYAN}Lists{RESET}    LPUSH key value... | LPOP key
  {CYAN}Sets{RESET}     SADD key member... | SMEMBERS key
  {CYAN}Hashes{RESET}   HSET key field value... | HGET key field
  {CYAN}Admin{RESET}    FLUSH | INFO | SAVE | PING | CONFIG GET/SET param [value]
  {CYAN}Tx{RESET}       MULTI | EXEC | DISCARD
  {CYAN}PubSub{RESET}   SUBSCRIBE channel | PUBLISH channel message"""
    )


def benchmark(host: str, port: int, count: int = 1000) -> None:
    """Run a quick SET/GET benchmark."""
    _enable_ansi()
    try:
        client = AbhiClient(host, port)
    except OSError as exc:
        print(f"{RED}Could not connect to {host}:{port} -- {exc}{RESET}")
        sys.exit(1)

    print(f"{BOLD}KernletDB benchmark{RESET} -- {count} SET + {count} GET ops\n")

    # Use a fresh namespace so a benchmark cannot overwrite or flush user keys.
    prefix = f"bench:{uuid4().hex}:"
    keys = [f"{prefix}{index}" for index in range(count)]
    try:
        start = time.perf_counter()
        for index, key in enumerate(keys):
            reply = client.send(f"SET {key} value{index} EX 3600")
            if reply.kind != "status" or reply.value != "OK":
                raise RuntimeError(f"Benchmark SET failed: {reply.value}")
        set_elapsed = time.perf_counter() - start

        start = time.perf_counter()
        for index, key in enumerate(keys):
            reply = client.send(f"GET {key}")
            if reply.kind != "bulk" or reply.value != f"value{index}":
                raise RuntimeError("Benchmark GET returned an unexpected value")
        get_elapsed = time.perf_counter() - start
    finally:
        try:
            # Bound the size of each cleanup command.
            for offset in range(0, len(keys), 50):
                reply = client.send("DELETE " + " ".join(keys[offset:offset + 50]))
                if reply.kind != "int":
                    raise RuntimeError(f"Benchmark cleanup failed: {reply.value}")
        except (OSError, RuntimeError, ValueError) as exc:
            print(f"Benchmark cleanup incomplete: {exc}", file=sys.stderr)
        finally:
            client.close()

    set_ops = count / set_elapsed if set_elapsed else float("inf")
    get_ops = count / get_elapsed if get_elapsed else float("inf")
    print(f"  SET: {count} ops in {set_elapsed:.3f}s -> {GREEN}{set_ops:,.0f} ops/sec{RESET}")
    print(f"  GET: {count} ops in {get_elapsed:.3f}s -> {GREEN}{get_ops:,.0f} ops/sec{RESET}")
    total = 2 * count
    total_elapsed = set_elapsed + get_elapsed
    print(
        f"  {BOLD}Total{RESET}: {total} ops in {total_elapsed:.3f}s -> "
        f"{GREEN}{total / total_elapsed:,.0f} ops/sec{RESET}"
    )


def main(argv: Optional[List[str]] = None) -> None:
    """Parse arguments and choose REPL or benchmark mode."""
    parser = argparse.ArgumentParser(description="KernletDB interactive client")
    parser.add_argument("--host", default="127.0.0.1", help="server host")
    parser.add_argument("--port", type=int, default=6380, help="server port")
    parser.add_argument(
        "--benchmark", action="store_true", help="run the SET/GET benchmark and exit"
    )
    parser.add_argument(
        "--count", type=int, default=1000, help="operations per phase in benchmark mode"
    )
    args = parser.parse_args(argv)

    if args.benchmark:
        benchmark(args.host, args.port, args.count)
    else:
        repl(args.host, args.port)


if __name__ == "__main__":
    main()
