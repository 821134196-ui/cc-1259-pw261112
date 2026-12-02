"""Wire framing for the multiplexed RPC transport.

Layout (little-endian, fixed 13-byte header, no padding because the
``<`` prefix disables alignment)::

    offset  size  field
    0       2     magic   = 0x5250 ("RP")
    2       1     version = 1
    3       1     type    (see frame type constants)
    4       1     flags   (bit 0 = FLAG_END, bit 1 = FLAG_STREAM)
    5       4     stream_id (0 = connection-level control)
    9       4     payload length in bytes (u32)
    13      N     payload

Frames are the only unit of multiplexing: a frame's bytes are written
contiguously, so control frames can never be interleaved *inside* a data
frame.  The scheduler therefore bounds head-of-line blocking by capping the
maximum payload size (see ``DEFAULT_MAX_PAYLOAD``).
"""

from __future__ import annotations

import errno
import select
import socket
import struct
from typing import Optional, Tuple

MAGIC = 0x5250
VERSION = 1

HEADER_STRUCT = struct.Struct("<HBBBII")
HEADER_SIZE = HEADER_STRUCT.size  # 13

# Frame types
HELLO = 1
REQUEST = 2
RESPONSE = 3
DATA = 4
CANCEL = 5
CANCEL_ACK = 6
WINDOW_UPDATE = 7
PING = 8
PONG = 9
ERROR = 10

# Flags
FLAG_END = 0x01    # final frame of a stream direction
FLAG_STREAM = 0x02  # REQUEST: a streaming response is expected

# Reason/status codes carried inside small control payloads
CANCEL_REASON_USER = 0
CANCEL_REASON_TIMEOUT = 1
CANCEL_REASON_SHUTDOWN = 2

ACK_OK = 0          # cancel accepted, stream torn down
ACK_UNKNOWN = 1     # no such stream
ACK_ALREADY_DONE = 2

CONTROL_TYPES = frozenset({CANCEL, CANCEL_ACK, WINDOW_UPDATE, PING, PONG})
DATA_TYPES = frozenset({REQUEST, RESPONSE, DATA, ERROR})

TYPE_NAMES = {
    HELLO: "HELLO",
    REQUEST: "REQUEST",
    RESPONSE: "RESPONSE",
    DATA: "DATA",
    CANCEL: "CANCEL",
    CANCEL_ACK: "CANCEL_ACK",
    WINDOW_UPDATE: "WINDOW_UPDATE",
    PING: "PING",
    PONG: "PONG",
    ERROR: "ERROR",
}


class FrameCodecError(Exception):
    """A frame could not be decoded (bad magic, version, or length)."""


class ConnectionClosed(Exception):
    """The peer closed the connection or a truncated frame was seen."""


class Frame:
    __slots__ = ("type", "flags", "stream_id", "payload")

    def __init__(self, type: int, flags: int, stream_id: int,
                 payload: bytes = b""):
        self.type = int(type)
        self.flags = int(flags)
        self.stream_id = int(stream_id)
        self.payload = bytes(payload)

    def __repr__(self) -> str:
        return (f"Frame({TYPE_NAMES.get(self.type, self.type)}, "
                f"sid={self.stream_id}, flags=0x{self.flags:x}, "
                f"len={len(self.payload)})")

    def encode(self) -> bytes:
        return encode_frame(self.type, self.flags, self.stream_id,
                            self.payload)


def encode_frame(type: int, flags: int, stream_id: int,
                 payload: bytes = b"") -> bytes:
    """Serialize one frame (header + payload) as a single bytes object."""
    payload = bytes(payload)
    if len(payload) > 0xFFFFFFFF:
        raise FrameCodecError("payload too large for u32 length")
    if stream_id < 0 or stream_id > 0xFFFFFFFF:
        raise FrameCodecError("stream_id out of range")
    header = HEADER_STRUCT.pack(
        MAGIC, VERSION, type, flags, stream_id, len(payload))
    return header + payload


def _wait_ready(sock: socket.socket, for_writable: bool) -> None:
    """Block until the socket is readable/writable (or errors/closes)."""
    poller = select.poll()
    mask = select.POLLOUT if for_writable else select.POLLIN
    try:
        poller.register(sock, mask)
    except (OSError, ValueError) as exc:
        # The socket was closed (or its fd went away) between the EAGAIN
        # that led here and poll registration — a shutdown race.
        raise ConnectionClosed("socket closed before poll registration") from exc
    while True:
        try:
            events = poller.poll(None)
        except (OSError, ValueError) as exc:
            raise ConnectionClosed("poll failed on closed socket") from exc
        for _fd, ev in events:
            if ev & (select.POLLERR | select.POLLHUP | select.POLLNVAL):
                raise ConnectionClosed("socket closed while waiting for I/O")
            if ev & mask:
                return


def _recv_exact(sock: socket.socket, n: int) -> Optional[bytes]:
    """Read exactly ``n`` bytes.

    Returns ``None`` only for a clean EOF *before any byte* of the requested
    block arrived.  A mid-block EOF raises :class:`ConnectionClosed`.
    Works with both blocking and non-blocking sockets.
    """
    chunks = []
    remaining = n
    while remaining > 0:
        try:
            chunk = sock.recv(remaining)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                _wait_ready(sock, for_writable=False)
                continue
            raise ConnectionClosed(f"recv failed: {exc}") from exc
        if not chunk:
            if not chunks and remaining == n:
                return None
            raise ConnectionClosed(
                f"peer closed mid-frame ({n - remaining}/{n} bytes)")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def read_frame(sock: socket.socket,
               max_payload: int = 1 << 20) -> Optional[Frame]:
    """Read and decode one frame from a blocking socket.

    Returns ``None`` on clean connection EOF at a frame boundary.
    Handles TCP segmentation and short reads transparently.
    """
    header = _recv_exact(sock, HEADER_SIZE)
    if header is None:
        return None
    magic, version, ftype, flags, sid, length = HEADER_STRUCT.unpack(header)
    if magic != MAGIC:
        raise FrameCodecError(f"bad magic 0x{magic:04x}")
    if version != VERSION:
        raise FrameCodecError(f"unsupported version {version}")
    if length > max_payload:
        raise FrameCodecError(
            f"frame payload {length} exceeds max {max_payload}")
    payload = _recv_exact(sock, length) if length else b""
    if payload is None:  # pragma: no cover - guarded by _recv_exact
        raise ConnectionClosed("truncated payload")
    return Frame(ftype, flags, sid, payload)


def write_all(sock: socket.socket, data: bytes,
              on_sent=None, on_partial=None) -> Tuple[int, int, int]:
    """Write all of ``data`` to a socket, looping over partial writes.

    ``on_sent(n)`` is invoked after every successful ``send`` with the number
    of bytes the kernel accepted (used for live buffer accounting).
    ``on_partial(short_bytes)`` is invoked whenever a ``send`` accepted fewer
    bytes than offered — reported live so backpressure tests can observe the
    partial-write path while a frame is still in progress.

    Returns ``(total_bytes, send_syscalls, partial_events)`` where
    ``partial_events`` counts ``send`` calls that accepted fewer bytes than
    were offered — the explicit partial-write handling the transport needs.
    """
    view = memoryview(data)
    total = len(data)
    sent_total = 0
    syscalls = 0
    partial_events = 0
    while sent_total < total:
        try:
            n = sock.send(view[sent_total:])
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                # Non-blocking socket with a full kernel send buffer: wait
                # for drain and retry without losing the frame position.
                _wait_ready(sock, for_writable=True)
                continue
            raise ConnectionClosed(f"send failed: {exc}") from exc
        syscalls += 1
        if n <= 0:
            raise ConnectionClosed("send returned 0")
        offered = total - sent_total
        if n < offered:
            partial_events += 1
            if on_partial is not None:
                on_partial(offered - n)
        sent_total += n
        if on_sent is not None:
            on_sent(n)
    return sent_total, syscalls, partial_events


def set_socket_options(sock: socket.socket,
                       sndbuf: Optional[int] = None,
                       rcvbuf: Optional[int] = None,
                       nodelay: bool = True) -> None:
    """Apply the socket tuning used by the transport."""
    if nodelay:
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
    if sndbuf is not None:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, int(sndbuf))
        except OSError:
            pass
    if rcvbuf is not None:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, int(rcvbuf))
        except OSError:
            pass
    # Keepalive so a dead peer is eventually noticed; local tests close
    # promptly anyway.
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except OSError:
        pass
