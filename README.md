# AbhiDB

AbhiDB is a small Redis-style in-memory key-value database written in Python by
Abhijay Panwar. It uses only the Python standard library and includes a TCP
server, an interactive client, a custom wire protocol, TTL support, write-ahead
logging, and JSON snapshots.

The project is meant to show how a simple database can be built from the ground
up without external dependencies.

[Devpost project](https://devpost.com/software/abhidb)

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

Run the simple benchmark:

```bash
python client.py --benchmark
```

## Example Session

```text
abhidb> SET user:1 alice
OK
abhidb> GET user:1
alice
abhidb> INCR visits
(integer) 1
abhidb> KEYS user:*
1) user:1
abhidb> PING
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

AbhiDB uses a write-ahead log and snapshots.

Every write command is appended to `abhidb.wal` before it is applied in memory.
Snapshots are written to `abhidb.snapshot.json` on a timer and when `SAVE` is
called. On startup, the server loads the snapshot first and then replays the WAL.

This keeps recovery simple:

1. Load the last snapshot.
2. Replay writes that happened after that snapshot.
3. Drop keys whose TTL has already expired.

By default, the WAL is flushed but not fsync'd after every write. That keeps the
demo fast. For stronger durability, set `wal_fsync=True` in `ServerConfig`.

## Notes

This is an educational database project, not a production Redis replacement.
The goal is to make the internals readable: command parsing, event-loop based
networking, data structures, persistence, and recovery are all kept in separate
files.

## Author

This project was created by Abhijay Panwar.
