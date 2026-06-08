"""Request parsing and reply framing for AbhiDB."""

from __future__ import annotations

from dataclasses import dataclass
from typing import BinaryIO, List, Optional, Union

__author__ = "Abhijay Panwar"

# Wire lines always end this way.
CRLF: bytes = b"\r\n"

# All command text and string values are UTF-8.
ENCODING: str = "utf-8"


# --------------------------------------------------------------------------- #
# Request tokenisation
# --------------------------------------------------------------------------- #
def tokenize(line: str) -> List[str]:
    """Split one command line, keeping quoted strings together."""
    tokens: List[str] = []
    current: List[str] = []
    in_token = False
    in_quotes = False
    escaped = False

    for char in line:
        if escaped:
            current.append(char)
            escaped = False
            continue
        if in_quotes:
            if char == "\\":
                escaped = True
            elif char == '"':
                in_quotes = False
            else:
                current.append(char)
            continue
        if char == '"':
            in_quotes = True
            in_token = True
        elif char.isspace():
            if in_token:
                tokens.append("".join(current))
                current = []
                in_token = False
        else:
            current.append(char)
            in_token = True

    if in_quotes:
        raise ValueError("unterminated quoted string")
    if in_token:
        tokens.append("".join(current))
    return tokens


# --------------------------------------------------------------------------- #
# Reply encoding
# --------------------------------------------------------------------------- #
def encode_simple(message: str) -> bytes:
    """Encode a simple status string (``+OK`` style reply)."""
    return b"+" + message.encode(ENCODING) + CRLF


def encode_error(message: str) -> bytes:
    """Encode an error reply (``-ERR ...`` style)."""
    return b"-" + message.encode(ENCODING) + CRLF


def encode_integer(value: int) -> bytes:
    """Encode an integer reply (``:42`` style)."""
    return b":" + str(int(value)).encode(ENCODING) + CRLF


def encode_bulk(value: Optional[str]) -> bytes:
    """Encode a string with its byte length, or nil for ``None``."""
    if value is None:
        return b"$-1" + CRLF
    payload = value.encode(ENCODING)
    return b"$" + str(len(payload)).encode(ENCODING) + CRLF + payload + CRLF


def encode_array(elements: Optional[List[bytes]]) -> bytes:
    """Join already-encoded replies into one array frame."""
    if elements is None:
        return b"*-1" + CRLF
    header = b"*" + str(len(elements)).encode(ENCODING) + CRLF
    return header + b"".join(elements)


def encode_bulk_array(values: List[str]) -> bytes:
    """Encode a list of strings, used by commands like KEYS and SMEMBERS."""
    return encode_array([encode_bulk(value) for value in values])


# --------------------------------------------------------------------------- #
# Reply decoding (used by the client)
# --------------------------------------------------------------------------- #
@dataclass
class Reply:
    """One decoded reply from the server."""

    kind: str
    value: Union[str, int, None, List["Reply"]]


def read_reply(stream: BinaryIO) -> Reply:
    """Read one server reply from the client socket stream."""
    line = stream.readline()
    if not line:
        raise ConnectionError("connection closed by server")

    prefix = line[:1]
    body = line[1:].rstrip(b"\r\n")

    if prefix == b"+":
        return Reply("status", body.decode(ENCODING))
    if prefix == b"-":
        return Reply("error", body.decode(ENCODING))
    if prefix == b":":
        return Reply("int", int(body))
    if prefix == b"$":
        length = int(body)
        if length == -1:
            return Reply("nil", None)
        payload = stream.read(length)
        stream.read(len(CRLF))  # consume the trailing CRLF
        return Reply("bulk", payload.decode(ENCODING))
    if prefix == b"*":
        count = int(body)
        if count == -1:
            return Reply("nil", None)
        return Reply("array", [read_reply(stream) for _ in range(count)])

    raise ValueError(f"malformed reply, unknown prefix: {prefix!r}")
