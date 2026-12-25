# KernletDB

*Formerly AbhiDB.* Existing repository and Devpost links, wire protocol, and
runtime filenames remain unchanged so older clients and saved data stay usable.

KernletDB is a small Redis-style in-memory key-value database written in Python by
Abhijay Panwar. It uses only the Python standard library and includes a TCP
server, an interactive client, a custom wire protocol, TTL support, write-ahead
logging, and JSON snapshots.

The project is meant to show how a simple database can be built from the ground
up without external dependencies.

[Original Devpost project (AbhiDB)](https://devpost.com/software/abhidb) · [Static quickstart](docs/index.html)

## Features

- TCP server using `select`
- Interactive command-line client
- Strings, lists, sets, and hashes
- TTL expiry with lazy lookup cleanup and a background sweeper
- Transactions with `MULTI`, `EXEC`, and `DISCARD`
- Basic pub/sub
- Write-ahead log in `abhidb.wal`
- Periodic snapshots in `abhidb.snapshot.json`
- Runtime stats through `INFO`

## Project Files

| File | Purpose |
| --- | --- |
| `server.py` | Starts the database server and handles commands |
| `client.py` | Interactive client and benchmark runner |
| `storage.py` | In-memory key-value storage engine |
| `persistence.py` | WAL, snapshots, and recovery |
| `protocol.py` | Request parsing and response encoding |

Runtime files such as `abhidb.log`, `abhidb.wal`, and
`abhidb.snapshot.json` are ignored by Git because they are local database state.

## Requirements

- Python 3.8 or newer
- No third-party packages

The project was developed with Python 3.13.

## How To Run

Start the server:

```bash
python server.py
```

By default it binds to `127.0.0.1:6380`.

Start it on a different port:

```bash
python server.py --port 6399
```

Change the snapshot interval:

```bash
python server.py --snapshot-interval 30
```

Open the client in another terminal:

```bash
python client.py
```

Connect to a custom port:

```bash
python client.py --port 6399
```

For a quick benchmark on a disposable local server, use a small count:

```bash
python client.py --port 6399 --benchmark --count 100
```

The current client uses per-run temporary keys and deletes only its own keys.
Older revisions may send `FLUSH`; never point them at a database you want to keep.

## Example Session

```text
kernletdb> SET user:1 alice
OK
kernletdb> GET user:1
alice
kernletdb> INCR visits
(integer) 1
kernletdb> KEYS user:*
1) user:1
kernletdb> PING
PONG
```

You can also connect with tools like `nc` because commands are plain text:

```bash
nc 127.0.0.1 6380
```

```text
SET hello world
GET hello
```

## Commands

### Strings

| Command | Description |
| --- | --- |
| `SET key value [EX seconds]` | Set a string value, optionally with expiry |
| `GET key` | Read a string value |
| `INCR key` | Increment an integer value |

### Keys

| Command | Description |
| --- | --- |
| `DELETE key [key ...]` | Delete one or more keys |
| `DEL key [key ...]` | Alias for `DELETE` |
| `EXISTS key [key ...]` | Count existing keys |
| `KEYS pattern` | Match keys with a glob pattern |
| `TTL key` | Return remaining TTL |
| `EXPIRE key seconds` | Set expiry on an existing key |

### Lists

| Command | Description |
| --- | --- |
| `LPUSH key value [value ...]` | Push values to the front of a list |
| `LPOP key` | Pop a value from the front of a list |

### Sets

| Command | Description |
| --- | --- |
| `SADD key member [member ...]` | Add set members |
| `SMEMBERS key` | Return all set members |

### Hashes

| Command | Description |
| --- | --- |
| `HSET key field value [field value ...]` | Set hash fields |
| `HGET key field` | Read a hash field |

### Server

| Command | Description |
| --- | --- |
| `PING [message]` | Check if the server is alive |
| `INFO` | Show server stats |
| `SAVE` | Force a snapshot |
| `FLUSH` | Clear the database |
| `CONFIG GET param` | Read a runtime setting |
| `CONFIG SET param value` | Change a runtime setting |

### Transactions

| Command | Description |
| --- | --- |
| `MULTI` | Start a transaction |
| `EXEC` | Run queued commands |
| `DISCARD` | Cancel queued commands |

### Pub/Sub

| Command | Description |
| --- | --- |
| `SUBSCRIBE channel` | Subscribe to a channel |
| `UNSUBSCRIBE channel` | Unsubscribe from a channel |
| `PUBLISH channel message` | Send a message to subscribers |

## Persistence

KernletDB uses a write-ahead log and snapshots.

Every write command is appended to `abhidb.wal` before it is applied in memory.
Snapshots are written to `abhidb.snapshot.json` on a timer and when `SAVE` is
called. On startup, the server loads the snapshot first and then replays the WAL.

This keeps recovery simple:

1. Load the last snapshot.
2. Replay writes that happened after that snapshot.
3. Drop keys whose snapshot expiration deadline has already passed.

Known limitation: `SET ... EX` and `EXPIRE` in a WAL-only tail replay their
relative TTL at startup. A key in that tail can live longer after a restart.
TTL deadlines already captured in a snapshot are not restarted. Do not rely
on KernletDB for expiry-sensitive or production data.

By default, the WAL is flushed but not fsync'd after every write. That keeps the
demo simple. `wal_fsync=True` in `ServerConfig` flushes individual WAL appends to
disk, but does not guarantee crash-atomic recovery. WAL write failures are logged;
KernletDB is not suitable for durable production storage.

## Smoke test

```bash
python tests/smoke.py
```

The standard-library test starts a real server on loopback using temporary
state, tests command replies and expiration, restarts the server to exercise
snapshot and WAL recovery, and verifies that the benchmark preserves other keys.
Verified with Python 3.13.2 on Windows.

## Notes

This is an educational database project, not a production Redis replacement.
The protocol is KernletDB-specific and is not Redis-compatible. Keep the server on
`127.0.0.1`: it has no authentication or TLS. Do not expose it to a network.
The goal is to make the internals readable: command parsing, event-loop based
networking, data structures, persistence, and recovery are all kept in separate
files.

## Author

This project was created by Abhijay Panwar.
