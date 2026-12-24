"""Shared application-layer protocol definitions, TCP framing, and UDP validation.

Matches the CSE4074 Mini-Speedtest shared protocol specification:
- TCP control frames: 4-byte unsigned big-endian length prefix + UTF-8 JSON.
- UDP datagrams: UTF-8 JSON with `type`, `session_id`, and `seq`.
"""

from __future__ import annotations

import json
import socket
import struct
from typing import Any

# Protocol limits & defaults (Section 6)
MAX_CONTROL_FRAME_BYTES = 65_536  # 64 KB
DEFAULT_DIRECTORY_PORT = 5000
DEFAULT_TCP_BYTES = 10_000_000    # 10 MB
DEFAULT_UDP_PROBES = 100
DEFAULT_UDP_TIMEOUT_MS = 500
DEFAULT_TCP_TIMEOUT_SEC = 5.0
DEFAULT_SERVER_IDLE_TIMEOUT_SEC = 30.0

# Standard Error Codes
ERR_INVALID_FORMAT = "INVALID_FORMAT"
ERR_UNKNOWN_TYPE = "UNKNOWN_TYPE"
ERR_INVALID_PARAM = "INVALID_PARAM"
ERR_DUPLICATE_SERVER_ID = "DUPLICATE_SERVER_ID"
ERR_SERVER_NOT_FOUND = "SERVER_NOT_FOUND"
ERR_INVALID_SESSION = "INVALID_SESSION"
ERR_TRANSFER_FAILED = "TRANSFER_FAILED"
ERR_INTERNAL_ERROR = "INTERNAL_ERROR"


class ProtocolError(Exception):
    """Raised on framing, encoding, or protocol format violations."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


def recv_exact(sock: socket.socket, num_bytes: int) -> bytes:
    """Read exactly `num_bytes` from a TCP socket.

    Raises EOFError on premature connection closure (empty recv),
    and propagates socket.timeout on timeout.
    """
    chunks: list[bytes] = []
    remaining = num_bytes
    while remaining > 0:
        chunk = sock.recv(min(remaining, 65_536))
        if not chunk:
            raise EOFError(
                f"Premature EOF: received {num_bytes - remaining} of {num_bytes} bytes"
            )
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def send_frame(sock: socket.socket, message: dict[str, Any]) -> None:
    """Serialize a dict as UTF-8 JSON and send with a 4-byte big-endian length prefix."""
    payload = json.dumps(message, separators=(",", ":")).encode("utf-8")
    if len(payload) > MAX_CONTROL_FRAME_BYTES:
        raise ProtocolError(
            ERR_INVALID_FORMAT,
            f"Control frame exceeds maximum size ({len(payload)} > {MAX_CONTROL_FRAME_BYTES})",
        )
    header = struct.pack("!I", len(payload))
    sock.sendall(header + payload)


def recv_frame(sock: socket.socket) -> dict[str, Any]:
    """Receive and decode one length-prefixed JSON control message from a TCP socket."""
    header = recv_exact(sock, 4)
    (length,) = struct.unpack("!I", header)
    if length == 0 or length > MAX_CONTROL_FRAME_BYTES:
        raise ProtocolError(
            ERR_INVALID_FORMAT,
            f"Invalid control frame length: {length}",
        )
    raw = recv_exact(sock, length)
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(ERR_INVALID_FORMAT, f"Malformed JSON frame: {exc}") from exc
    if not isinstance(obj, dict) or not isinstance(obj.get("type"), str):
        raise ProtocolError(ERR_INVALID_FORMAT, "Frame must be a JSON object with string 'type'")
    return obj


def encode_udp_message(msg_type: str, session_id: str, seq: int) -> bytes:
    """Encode a UDP probe or reply datagram as UTF-8 JSON."""
    payload = {"type": msg_type, "session_id": session_id, "seq": seq}
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def decode_udp_message(raw: bytes, expected_type: str | None = None) -> tuple[str, str, int]:
    """Decode and strictly validate a UDP probe/reply datagram.

    Returns (msg_type, session_id, seq).
    Raises ProtocolError on any malformed or invalid field.
    """
    try:
        text = raw.decode("utf-8")
        obj = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(ERR_INVALID_FORMAT, f"Malformed UDP JSON: {exc}") from exc

    if not isinstance(obj, dict):
        raise ProtocolError(ERR_INVALID_FORMAT, "UDP message must be a JSON object")

    msg_type = obj.get("type")
    session_id = obj.get("session_id")
    seq = obj.get("seq")

    if not isinstance(msg_type, str) or not msg_type:
        raise ProtocolError(ERR_INVALID_FORMAT, "Missing or invalid 'type'")
    if expected_type is not None and msg_type != expected_type:
        raise ProtocolError(ERR_UNKNOWN_TYPE, f"Unexpected UDP message type: {msg_type}")
    if not isinstance(session_id, str) or not session_id:
        raise ProtocolError(ERR_INVALID_FORMAT, "Missing or invalid 'session_id'")
    # bool is a subclass of int in Python; explicitly reject booleans.
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
        raise ProtocolError(ERR_INVALID_PARAM, f"Invalid probe sequence number: {seq!r}")

    return msg_type, session_id, seq
