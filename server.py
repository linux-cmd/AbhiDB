"""TCP server and command handling for KernletDB."""

from __future__ import annotations

import logging
import select
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Set

import protocol
from persistence import Persistence
from storage import (
    NotAnIntegerError,
    Store,
    StorageError,
    WrongTypeError,
)

__author__ = "Abhijay Panwar"

# Commands that mutate state and must therefore be written to the WAL.
WRITE_COMMANDS = {
    "SET",
    "DELETE",
    "DEL",
    "INCR",
    "LPUSH",
    "LPOP",
    "SADD",
    "HSET",
    "FLUSH",
    "EXPIRE",
}


@dataclass
class ServerConfig:
    """Server settings, with snapshot_interval tweakable at runtime."""

    host: str = "127.0.0.1"
    port: int = 6380
    max_clients: int = 64
    snapshot_interval: float = 60.0
    expiry_interval: float = 0.1  # 100 ms active expiry sweep
    wal_path: str = "abhidb.wal"
    snapshot_path: str = "abhidb.snapshot.json"
    log_path: str = "abhidb.log"
    wal_fsync: bool = False


@dataclass
class ClientState:
    """Everything the event loop needs to remember for one client."""

    sock: socket.socket
    addr: tuple
    inbuf: bytes = b""
    outbuf: bytes = b""
    in_multi: bool = False
    queued: List[List[str]] = field(default_factory=list)
    multi_error: bool = False
    channels: Set[str] = field(default_factory=set)


class AbhiServer:
    """The KernletDB TCP server and command dispatcher."""

    def __init__(self, config: Optional[ServerConfig] = None) -> None:
        """Wire together the store, persistence layer, logging, and handlers."""
        self.config = config or ServerConfig()
        self.store = Store()
        self.persistence = Persistence(
            self.store,
            wal_path=self.config.wal_path,
            snapshot_path=self.config.snapshot_path,
            fsync=self.config.wal_fsync,
        )
        self.log = self._configure_logging()

        # Connection bookkeeping, keyed by file descriptor for fast select use.
        self._clients: Dict[int, ClientState] = {}
        self._server_sock: Optional[socket.socket] = None
        self._running = False

        # Pub/sub: channel name -> set of subscribed client file descriptors.
        self._channels: Dict[str, Set[int]] = {}

        # Observability counters.
        self._start_time = time.time()
        self._total_commands = 0

        # Dispatch table mapping upper-cased command names to handlers.
        self._handlers: Dict[str, Callable[[List[str], ClientState], bytes]] = {
            "PING": self._cmd_ping,
            "SET": self._cmd_set,
            "GET": self._cmd_get,
            "DELETE": self._cmd_delete,
            "DEL": self._cmd_delete,
            "EXISTS": self._cmd_exists,
            "KEYS": self._cmd_keys,
            "TTL": self._cmd_ttl,
            "EXPIRE": self._cmd_expire,
            "INCR": self._cmd_incr,
            "LPUSH": self._cmd_lpush,
            "LPOP": self._cmd_lpop,
            "SADD": self._cmd_sadd,
            "SMEMBERS": self._cmd_smembers,
            "HSET": self._cmd_hset,
            "HGET": self._cmd_hget,
            "FLUSH": self._cmd_flush,
            "INFO": self._cmd_info,
            "SAVE": self._cmd_save,
            "MULTI": self._cmd_multi,
            "EXEC": self._cmd_exec,
            "DISCARD": self._cmd_discard,
            "SUBSCRIBE": self._cmd_subscribe,
            "UNSUBSCRIBE": self._cmd_unsubscribe,
            "PUBLISH": self._cmd_publish,
            "CONFIG": self._cmd_config,
        }

    # ------------------------------------------------------------------ #
    # Logging
    # ------------------------------------------------------------------ #
    def _configure_logging(self) -> logging.Logger:
        """Set up one logger for both console output and abhidb.log."""
        logger = logging.getLogger("abhidb")
        logger.setLevel(logging.INFO)
        logger.handlers.clear()
        formatter = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        file_handler = logging.FileHandler(self.config.log_path, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(stream_handler)
        logger.addHandler(file_handler)
        return logger

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #
    def start(self) -> None:
        """Recover old data, open the socket, and start serving clients."""
        self._recover()
        self.persistence.open_wal()

        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((self.config.host, self.config.port))
        self._server_sock.listen(self.config.max_clients)
        self._server_sock.setblocking(False)
        self._running = True

        self.log.info(
            "KernletDB listening on %s:%d (max %d clients)",
            self.config.host,
            self.config.port,
            self.config.max_clients,
        )

        self._start_background_threads()
        try:
            self._event_loop()
        except KeyboardInterrupt:
            self.log.info("Interrupt received, shutting down")
        finally:
            self.stop()

    def _recover(self) -> None:
        """Load the snapshot and replay the WAL to rebuild in-memory state."""
        records = self.persistence.recover()
        if records:
            self.log.info("Replaying %d WAL record(s)", len(records))
            for tokens in records:
                try:
                    self._execute(tokens, client=None, replay=True)
                except Exception as exc:  # noqa: BLE001 - replay must be resilient
                    self.log.warning("Skipping bad WAL record %s: %s", tokens, exc)
        self.log.info("Recovery complete; %d key(s) loaded", self.store.key_count())

    def _start_background_threads(self) -> None:
        """Launch the TTL sweeper and snapshot writer daemon threads."""
        threading.Thread(target=self._expiry_loop, daemon=True, name="ttl-sweeper").start()
        threading.Thread(
            target=self._snapshot_loop, daemon=True, name="snapshot-writer"
        ).start()

    def stop(self) -> None:
        """Stop the server, take a final snapshot, and close all sockets."""
        if not self._running:
            return
        self._running = False
        try:
            self.persistence.save_snapshot()
            self.log.info("Final snapshot written")
        except Exception as exc:  # noqa: BLE001
            self.log.error("Failed to write final snapshot: %s", exc)
        self.persistence.close()
        for client in list(self._clients.values()):
            self._close_client(client)
        if self._server_sock is not None:
            self._server_sock.close()
        self.log.info("Server stopped")

    # ------------------------------------------------------------------ #
    # Background loops
    # ------------------------------------------------------------------ #
    def _expiry_loop(self) -> None:
        """Background thread: actively purge expired keys every 100 ms."""
        while self._running:
            time.sleep(self.config.expiry_interval)
            try:
                removed = self.store.purge_expired()
                if removed:
                    self.log.info("Active expiry purged %d key(s)", removed)
            except Exception as exc:  # noqa: BLE001
                self.log.error("Expiry sweep failed: %s", exc)

    def _snapshot_loop(self) -> None:
        """Background thread: snapshot the dataset on the configured interval."""
        next_run = time.time() + self.config.snapshot_interval
        while self._running:
            time.sleep(0.5)
            if time.time() >= next_run:
                try:
                    count = self.persistence.save_snapshot()
                    self.log.info("Periodic snapshot written (%d keys)", count)
                except Exception as exc:  # noqa: BLE001
                    self.log.error("Snapshot failed: %s", exc)
                next_run = time.time() + self.config.snapshot_interval

    # ------------------------------------------------------------------ #
    # Event loop
    # ------------------------------------------------------------------ #
    def _event_loop(self) -> None:
        """The core ``select`` loop multiplexing the listener and all clients."""
        assert self._server_sock is not None
        while self._running:
            read_fds = [self._server_sock] + [c.sock for c in self._clients.values()]
            write_fds = [c.sock for c in self._clients.values() if c.outbuf]
            try:
                readable, writable, _ = select.select(read_fds, write_fds, [], 1.0)
            except (OSError, ValueError):
                # A socket was closed underneath us; prune dead entries and retry.
                self._prune_dead_clients()
                continue

            for sock in readable:
                if sock is self._server_sock:
                    self._accept_client()
                else:
                    self._handle_readable(sock)

            for sock in writable:
                self._handle_writable(sock)

    def _accept_client(self) -> None:
        """Accept a new connection and register it with the event loop."""
        assert self._server_sock is not None
        try:
            sock, addr = self._server_sock.accept()
        except OSError:
            return
        if len(self._clients) >= self.config.max_clients:
            sock.sendall(protocol.encode_error("ERR max clients reached"))
            sock.close()
            self.log.warning("Rejected %s: client limit reached", addr)
            return
        sock.setblocking(False)
        self._clients[sock.fileno()] = ClientState(sock=sock, addr=addr)
        self.log.info("Client connected: %s (%d active)", addr, len(self._clients))

    def _handle_readable(self, sock: socket.socket) -> None:
        """Read client data and run any complete newline-terminated commands."""
        client = self._clients.get(sock.fileno())
        if client is None:
            return
        try:
            chunk = sock.recv(65536)
        except (ConnectionError, OSError):
            self._close_client(client)
            return
        if not chunk:
            self._close_client(client)
            return

        client.inbuf += chunk
        # Commands are newline-delimited inline lines; process every complete one.
        while b"\n" in client.inbuf:
            line, client.inbuf = client.inbuf.split(b"\n", 1)
            text = line.rstrip(b"\r").decode(protocol.ENCODING, errors="replace")
            if not text.strip():
                continue
            self._process_line(text, client)

    def _handle_writable(self, sock: socket.socket) -> None:
        """Flush as much of a client's queued output as the socket will accept."""
        client = self._clients.get(sock.fileno())
        if client is None or not client.outbuf:
            return
        try:
            sent = sock.send(client.outbuf)
            client.outbuf = client.outbuf[sent:]
        except (ConnectionError, OSError):
            self._close_client(client)

    def _close_client(self, client: ClientState) -> None:
        """Unregister and close a client, removing any pub/sub subscriptions."""
        for channel in list(client.channels):
            subscribers = self._channels.get(channel)
            if subscribers:
                subscribers.discard(client.sock.fileno())
                if not subscribers:
                    del self._channels[channel]
        self._clients.pop(client.sock.fileno(), None)
        try:
            client.sock.close()
        except OSError:
            pass
        self.log.info("Client disconnected: %s (%d active)", client.addr, len(self._clients))

    def _prune_dead_clients(self) -> None:
        """Drop any clients whose sockets have become invalid."""
        for fd, client in list(self._clients.items()):
            try:
                client.sock.fileno()
            except (OSError, ValueError):
                self._clients.pop(fd, None)

    def _queue_reply(self, client: ClientState, data: bytes) -> None:
        """Append an encoded reply to a client's output buffer."""
        client.outbuf += data

    # ------------------------------------------------------------------ #
    # Command processing
    # ------------------------------------------------------------------ #
    def _process_line(self, text: str, client: ClientState) -> None:
        """Tokenise one command line and route it (respecting ``MULTI`` state)."""
        try:
            tokens = protocol.tokenize(text)
        except ValueError as exc:
            self._queue_reply(client, protocol.encode_error(f"ERR {exc}"))
            return
        if not tokens:
            return

        command = tokens[0].upper()

        # While a transaction is open, most commands are queued rather than run.
        if client.in_multi and command not in {"EXEC", "DISCARD", "MULTI"}:
            if command not in self._handlers:
                client.multi_error = True
                self._queue_reply(
                    client, protocol.encode_error(f"ERR unknown command '{tokens[0]}'")
                )
            else:
                client.queued.append(tokens)
                self._queue_reply(client, protocol.encode_simple("QUEUED"))
            return

        reply = self._execute(tokens, client=client)
        self._queue_reply(client, reply)

    def _execute(
        self, tokens: List[str], client: Optional[ClientState], replay: bool = False
    ) -> bytes:
        """Run one command and return the wire-format reply."""
        command = tokens[0].upper()
        handler = self._handlers.get(command)
        if handler is None:
            return protocol.encode_error(f"ERR unknown command '{tokens[0]}'")

        start = time.perf_counter_ns()

        # Save write commands before applying them, unless this is WAL replay.
        if not replay and command in WRITE_COMMANDS:
            try:
                self.persistence.append_wal(tokens)
            except Exception as exc:  # noqa: BLE001
                self.log.error("WAL append failed: %s", exc)

        try:
            reply = handler(tokens, client)
        except (WrongTypeError, NotAnIntegerError) as exc:
            reply = protocol.encode_error(f"WRONGTYPE {exc}")
        except StorageError as exc:
            reply = protocol.encode_error(f"ERR {exc}")
        except (IndexError, ValueError):
            reply = protocol.encode_error(
                f"ERR wrong number of arguments for '{command}'"
            )

        if not replay:
            self._total_commands += 1
            elapsed_us = (time.perf_counter_ns() - start) / 1000.0
            addr = client.addr if client is not None else ("internal", 0)
            self.log.info(
                "cmd=%s args=%d client=%s:%s took=%.1fus",
                command,
                len(tokens) - 1,
                addr[0],
                addr[1],
                elapsed_us,
            )
        return reply

    # ------------------------------------------------------------------ #
    # Command handlers
    # ------------------------------------------------------------------ #
    def _cmd_ping(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``PING [message]`` -> ``PONG`` (or echo the message back)."""
        if len(tokens) >= 2:
            return protocol.encode_bulk(tokens[1])
        return protocol.encode_simple("PONG")

    def _cmd_set(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``SET key value [EX seconds]`` -> ``+OK``."""
        if len(tokens) < 3:
            return protocol.encode_error("ERR wrong number of arguments for 'SET'")
        key, value = tokens[1], tokens[2]
        ttl: Optional[float] = None
        if len(tokens) >= 5 and tokens[3].upper() == "EX":
            ttl = float(tokens[4])
        self.store.set(key, value, ttl=ttl)
        return protocol.encode_simple("OK")

    def _cmd_get(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``GET key`` -> bulk string value, or nil if missing."""
        return protocol.encode_bulk(self.store.get(tokens[1]))

    def _cmd_delete(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``DELETE key [key ...]`` -> integer count of keys removed."""
        return protocol.encode_integer(self.store.delete(*tokens[1:]))

    def _cmd_exists(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``EXISTS key [key ...]`` -> integer count of keys that exist."""
        return protocol.encode_integer(self.store.exists(*tokens[1:]))

    def _cmd_keys(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``KEYS pattern`` -> array of matching keys."""
        return protocol.encode_bulk_array(self.store.keys(tokens[1]))

    def _cmd_ttl(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``TTL key`` -> remaining seconds, ``-1`` (no expiry) or ``-2`` (missing)."""
        return protocol.encode_integer(self.store.ttl(tokens[1]))

    def _cmd_expire(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``EXPIRE key seconds`` -> ``1`` if set, ``0`` if key missing."""
        return protocol.encode_integer(self.store.expire(tokens[1], int(tokens[2])))

    def _cmd_incr(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``INCR key`` -> the new integer value."""
        return protocol.encode_integer(self.store.incr(tokens[1]))

    def _cmd_lpush(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``LPUSH key value [value ...]`` -> the new list length."""
        if len(tokens) < 3:
            return protocol.encode_error("ERR wrong number of arguments for 'LPUSH'")
        return protocol.encode_integer(self.store.lpush(tokens[1], *tokens[2:]))

    def _cmd_lpop(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``LPOP key`` -> the popped head element, or nil if empty/missing."""
        return protocol.encode_bulk(self.store.lpop(tokens[1]))

    def _cmd_sadd(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``SADD key member [member ...]`` -> count of newly added members."""
        if len(tokens) < 3:
            return protocol.encode_error("ERR wrong number of arguments for 'SADD'")
        return protocol.encode_integer(self.store.sadd(tokens[1], *tokens[2:]))

    def _cmd_smembers(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``SMEMBERS key`` -> array of all members."""
        return protocol.encode_bulk_array(self.store.smembers(tokens[1]))

    def _cmd_hset(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``HSET key field value [field value ...]`` -> count of new fields."""
        if len(tokens) < 4 or (len(tokens) - 2) % 2 != 0:
            return protocol.encode_error("ERR wrong number of arguments for 'HSET'")
        pairs = list(zip(tokens[2::2], tokens[3::2]))
        return protocol.encode_integer(self.store.hset(tokens[1], pairs))

    def _cmd_hget(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``HGET key field`` -> the field's value, or nil if absent."""
        return protocol.encode_bulk(self.store.hget(tokens[1], tokens[2]))

    def _cmd_flush(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``FLUSH`` -> wipe every key, returning ``+OK``."""
        self.store.flush()
        return protocol.encode_simple("OK")

    def _cmd_info(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``INFO`` -> a multi-line bulk string of live server statistics."""
        stats = self.store.stats()
        uptime = time.time() - self._start_time
        memory_bytes = stats["memory_bytes"]
        lines = [
            "# AbhiDB",
            "version:1.0",
            f"uptime_seconds:{int(uptime)}",
            f"connected_clients:{len(self._clients)}",
            f"total_keys:{stats['keys']}",
            f"expired_keys:{stats['expired_keys']}",
            f"memory_estimate_bytes:{memory_bytes}",
            f"memory_estimate_human:{self._human_bytes(memory_bytes)}",
            f"total_commands_processed:{self._total_commands}",
            f"pubsub_channels:{len(self._channels)}",
            f"snapshot_interval_seconds:{self.config.snapshot_interval}",
        ]
        return protocol.encode_bulk("\n".join(lines))

    def _cmd_save(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``SAVE`` -> trigger an immediate snapshot, returning ``+OK``."""
        count = self.persistence.save_snapshot()
        self.log.info("Manual snapshot written (%d keys)", count)
        return protocol.encode_simple("OK")

    # ----- Transactions ------------------------------------------------ #
    def _cmd_multi(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``MULTI`` -> begin queuing commands for atomic execution."""
        if client is None:
            return protocol.encode_error("ERR MULTI not allowed here")
        if client.in_multi:
            return protocol.encode_error("ERR MULTI calls can not be nested")
        client.in_multi = True
        client.queued = []
        client.multi_error = False
        return protocol.encode_simple("OK")

    def _cmd_exec(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``EXEC`` -> run queued commands under one store lock."""
        if client is None or not client.in_multi:
            return protocol.encode_error("ERR EXEC without MULTI")
        client.in_multi = False
        if client.multi_error:
            client.queued = []
            return protocol.encode_error("EXECABORT transaction discarded due to errors")

        queued = client.queued
        client.queued = []
        replies: List[bytes] = []
        with self.store.lock:
            for cmd_tokens in queued:
                replies.append(self._execute(cmd_tokens, client=client))
        return protocol.encode_array(replies)

    def _cmd_discard(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``DISCARD`` -> abandon an open ``MULTI`` block without executing it."""
        if client is None or not client.in_multi:
            return protocol.encode_error("ERR DISCARD without MULTI")
        client.in_multi = False
        client.queued = []
        client.multi_error = False
        return protocol.encode_simple("OK")

    # ----- Pub/Sub ----------------------------------------------------- #
    def _cmd_subscribe(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``SUBSCRIBE channel`` -> register interest and confirm subscription."""
        if client is None:
            return protocol.encode_error("ERR SUBSCRIBE not allowed here")
        channel = tokens[1]
        client.channels.add(channel)
        self._channels.setdefault(channel, set()).add(client.sock.fileno())
        return protocol.encode_array(
            [
                protocol.encode_bulk("subscribe"),
                protocol.encode_bulk(channel),
                protocol.encode_integer(len(client.channels)),
            ]
        )

    def _cmd_unsubscribe(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``UNSUBSCRIBE channel`` -> remove interest in a channel."""
        if client is None:
            return protocol.encode_error("ERR UNSUBSCRIBE not allowed here")
        channel = tokens[1]
        client.channels.discard(channel)
        subscribers = self._channels.get(channel)
        if subscribers:
            subscribers.discard(client.sock.fileno())
            if not subscribers:
                del self._channels[channel]
        return protocol.encode_array(
            [
                protocol.encode_bulk("unsubscribe"),
                protocol.encode_bulk(channel),
                protocol.encode_integer(len(client.channels)),
            ]
        )

    def _cmd_publish(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``PUBLISH channel message`` -> push the message to subscribers."""
        channel, message = tokens[1], tokens[2]
        subscribers = self._channels.get(channel, set())
        frame = protocol.encode_array(
            [
                protocol.encode_bulk("message"),
                protocol.encode_bulk(channel),
                protocol.encode_bulk(message),
            ]
        )
        delivered = 0
        for fd in list(subscribers):
            target = self._clients.get(fd)
            if target is not None:
                self._queue_reply(target, frame)
                delivered += 1
        return protocol.encode_integer(delivered)

    # ----- Runtime configuration --------------------------------------- #
    def _cmd_config(self, tokens: List[str], client: Optional[ClientState]) -> bytes:
        """``CONFIG`` exposes a few runtime settings."""
        if len(tokens) < 3:
            return protocol.encode_error("ERR wrong number of arguments for 'CONFIG'")
        action = tokens[1].upper()
        param = tokens[2]
        if action == "GET":
            value = self._config_get(param)
            if value is None:
                return protocol.encode_bulk_array([])
            return protocol.encode_bulk_array([param, str(value)])
        if action == "SET":
            if len(tokens) < 4:
                return protocol.encode_error("ERR CONFIG SET needs a value")
            return self._config_set(param, tokens[3])
        return protocol.encode_error("ERR CONFIG supports GET and SET")

    def _config_get(self, param: str) -> Optional[object]:
        """Return the current value of a configuration parameter, or ``None``."""
        mapping = {
            "snapshot_interval": self.config.snapshot_interval,
            "port": self.config.port,
            "max_clients": self.config.max_clients,
        }
        return mapping.get(param)

    def _config_set(self, param: str, value: str) -> bytes:
        """Apply a runtime configuration change, validating the parameter."""
        if param == "snapshot_interval":
            try:
                self.config.snapshot_interval = float(value)
            except ValueError:
                return protocol.encode_error("ERR snapshot_interval must be numeric")
            return protocol.encode_simple("OK")
        return protocol.encode_error(f"ERR unknown or read-only parameter '{param}'")

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    @staticmethod
    def _human_bytes(num: int) -> str:
        """Render a byte count as a human-friendly string (e.g. ``1.5K``)."""
        size = float(num)
        for unit in ("B", "K", "M", "G"):
            if size < 1024.0:
                return f"{size:.1f}{unit}"
            size /= 1024.0
        return f"{size:.1f}T"


def main() -> None:
    """Parse CLI flags and start the server."""
    import argparse

    parser = argparse.ArgumentParser(description="KernletDB server")
    parser.add_argument("--host", default="127.0.0.1", help="bind address")
    parser.add_argument("--port", type=int, default=6380, help="listen port")
    parser.add_argument(
        "--snapshot-interval",
        type=float,
        default=60.0,
        help="seconds between automatic snapshots",
    )
    args = parser.parse_args()

    config = ServerConfig(
        host=args.host, port=args.port, snapshot_interval=args.snapshot_interval
    )
    AbhiServer(config).start()


if __name__ == "__main__":
    main()
