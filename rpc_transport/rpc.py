"""RPC layer built on :class:`rpc_transport.transport.Connection`.

Wire envelope (inside a REQUEST payload)::

    u16 method name length | method UTF-8 | request body bytes

A unary RESPONSE payload is::

    u8 status (0 = ok, 1 = handler error) | response body / error text

Streaming responses use raw DATA frames (chunks) terminated by a DATA frame
with FLAG_END; handler errors use an ERROR frame.
"""

from __future__ import annotations

import struct
import threading
import socket
from typing import Callable, Dict, Optional

from .framing import (
    FLAG_END, FLAG_STREAM, REQUEST, RESPONSE, DATA, ERROR,
)
from .transport import (
    Connection, Stream, StreamCancelled, StreamError, ConnectionClosed,
)

# Re-exported for callers
RpcCancelled = StreamCancelled


class RpcError(Exception):
    """A remote handler returned an error status."""


class RpcTimeout(RpcError):
    pass


def encode_rpc_request(method: str, body: bytes = b"") -> bytes:
    mb = method.encode("utf-8")
    if len(mb) > 0xFFFF:
        raise ValueError("method name too long")
    return struct.pack("<H", len(mb)) + mb + bytes(body)


def decode_rpc_request(payload: bytes):
    if len(payload) < 2:
        raise ValueError("request envelope too short")
    (mlen,) = struct.unpack_from("<H", payload, 0)
    if len(payload) < 2 + mlen:
        raise ValueError("truncated method name")
    method = payload[2:2 + mlen].decode("utf-8")
    body = payload[2 + mlen:]
    return method, body


def encode_rpc_response(status: int, body: bytes = b"") -> bytes:
    return struct.pack("<B", status & 0xFF) + bytes(body)


def decode_rpc_response(payload: bytes):
    if not payload:
        return 0, b""
    return payload[0], payload[1:]


class ClientStream:
    """A streaming RPC call on the client side."""

    def __init__(self, stream: Stream):
        self._st = stream

    @property
    def sid(self) -> int:
        return self._st.sid

    @property
    def stream(self) -> Stream:
        return self._st

    def read_chunk(self, timeout: Optional[float] = None) -> Optional[bytes]:
        return self._st.read_chunk(timeout=timeout)

    def read_all(self, timeout: Optional[float] = None) -> bytes:
        out = []
        while True:
            chunk = self.read_chunk(timeout=timeout)
            if chunk is None:
                return b"".join(out)
            out.append(chunk)

    def cancel(self, reason: int = 0) -> Stream:
        return self._st.cancel(reason)

    def wait_ack(self, timeout: Optional[float] = None) -> bool:
        return self._st.wait_ack(timeout)

    @property
    def cancelled(self) -> bool:
        return self._st.cancelled

    def stats(self):
        return self._st.stats()


class ServerStream:
    """A streaming RPC call handed to a server handler."""

    def __init__(self, stream: Stream):
        self._st = stream

    @property
    def sid(self) -> int:
        return self._st.sid

    @property
    def stream(self) -> Stream:
        return self._st

    @property
    def cancelled(self) -> bool:
        return self._st.cancelled

    def wait_cancelled(self, timeout: Optional[float] = None) -> bool:
        return self._st.cancel_event.wait(timeout)

    def send(self, chunk: bytes, *, end: bool = False) -> None:
        self._st.send(chunk, ftype=DATA, end=end)

    def end(self) -> None:
        self._st.end()

    def stats(self):
        return self._st.stats()


class RpcClient:
    def __init__(self, conn: Connection):
        self.conn = conn

    @classmethod
    def connect(cls, host: str = "127.0.0.1", port: int = 0,
                **conn_kwargs) -> "RpcClient":
        conn = Connection.connect(host, port, **conn_kwargs)
        return cls(conn)

    def call(self, method: str, req: bytes = b"", *,
             timeout: float = 15.0) -> bytes:
        """Unary RPC: one REQUEST, one RESPONSE."""
        st = self.conn.create_stream(label=method)
        envelope = encode_rpc_request(method, req)
        self.conn.ledger.record_request_bytes(len(req), written=True)
        st.send(envelope, ftype=REQUEST, flags=FLAG_END)

        chunks = []
        deadline = timeout
        while True:
            chunk = st.read_chunk(timeout=deadline)
            if chunk is None:
                break
            chunks.append(chunk)
        status, body = decode_rpc_response(b"".join(chunks))
        if status != 0:
            raise RpcError(body.decode("utf-8", "replace") or "handler error")
        return body

    def open_stream(self, method: str, req: bytes = b"") -> ClientStream:
        """Open a streaming RPC (server pushes DATA frames)."""
        st = self.conn.create_stream(label=method)
        envelope = encode_rpc_request(method, req)
        self.conn.ledger.record_request_bytes(len(req), written=True)
        st.send(envelope, ftype=REQUEST, flags=FLAG_STREAM)
        return ClientStream(st)

    def cancel_stream(self, sid: int, reason: int = 0) -> Stream:
        return self.conn.cancel_stream(sid, reason)

    def close(self) -> None:
        self.conn.close()


UnaryHandler = Callable[[bytes], bytes]
StreamHandler = Callable[[bytes, ServerStream], None]


class RpcServer:
    """TCP RPC server; one Connection per accepted socket."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0, *,
                 conn_kwargs: Optional[Dict] = None):
        self.host = host
        self._listen = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listen.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listen.bind((host, port))
        self._listen.listen(128)
        self.port = self._listen.getsockname()[1]
        self._conn_kwargs = dict(conn_kwargs or {})

        self._unary: Dict[str, UnaryHandler] = {}
        self._stream: Dict[str, StreamHandler] = {}
        self.connections = []
        self._conns_lock = threading.Lock()
        self._accept_thread: Optional[threading.Thread] = None
        self._stopping = threading.Event()
        self._server_threads: list[threading.Thread] = []

    def register_unary(self, method: str, handler: UnaryHandler) -> "RpcServer":
        self._unary[method] = handler
        return self

    def register_stream(self, method: str, handler: StreamHandler) -> "RpcServer":
        self._stream[method] = handler
        return self

    def start(self) -> "RpcServer":
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name="rpc-accept", daemon=True)
        self._accept_thread.start()
        return self

    def _accept_loop(self) -> None:
        while not self._stopping.is_set():
            try:
                sock, addr = self._listen.accept()
            except OSError:
                return
            conn_kw = dict(self._conn_kwargs)
            conn_kw.setdefault("name", f"srv-{addr[0]}:{addr[1]}")
            conn = Connection(
                sock, on_request=self._on_request, **conn_kw)
            with self._conns_lock:
                self.connections.append(conn)

    def _on_request(self, conn: Connection, frame) -> None:
        try:
            method, body = decode_rpc_request(frame.payload)
        except Exception as exc:
            sid = frame.stream_id
            try:
                st = conn.create_stream(sid)
                st.send(encode_rpc_response(1, f"bad request: {exc}".encode()),
                        ftype=RESPONSE, flags=FLAG_END)
            except Exception:
                pass
            return

        conn.ledger.record_request_bytes(len(body), written=False)
        st = conn.streams.get(frame.stream_id)
        if st is None:  # pragma: no cover - _handle_request creates it
            st = conn.create_stream(frame.stream_id)
        st.label = method

        wants_stream = bool(frame.flags & FLAG_STREAM) or method in self._stream
        if wants_stream and method in self._stream:
            t = threading.Thread(
                target=self._run_stream,
                args=(conn, st, method, body),
                name=f"rpc-stream-{method}-{frame.stream_id}", daemon=True)
            self._server_threads.append(t)
            t.start()
        elif method in self._unary:
            t = threading.Thread(
                target=self._run_unary,
                args=(conn, st, method, body),
                name=f"rpc-unary-{method}-{frame.stream_id}", daemon=True)
            self._server_threads.append(t)
            t.start()
        else:
            try:
                st.send(encode_rpc_response(
                    1, f"unknown method {method!r}".encode()),
                    ftype=RESPONSE, flags=FLAG_END)
            except Exception:
                pass

    def _run_unary(self, conn: Connection, st: Stream,
                   method: str, body: bytes) -> None:
        try:
            result = self._unary[method](body)
            st.send(encode_rpc_response(0, bytes(result)),
                    ftype=RESPONSE, flags=FLAG_END)
        except Exception as exc:  # handler failure -> error response
            try:
                st.send(encode_rpc_response(
                    1, f"{type(exc).__name__}: {exc}".encode()),
                    ftype=RESPONSE, flags=FLAG_END)
            except (StreamCancelled, ConnectionClosed, OSError):
                pass

    def _run_stream(self, conn: Connection, st: Stream,
                    method: str, body: bytes) -> None:
        server_stream = ServerStream(st)
        try:
            self._stream[method](body, server_stream)
            if not st.end_sent and not st.cancelled:
                st.send(b"", ftype=DATA, flags=FLAG_END)
        except StreamCancelled:
            # Cancellation is the expected termination path; the CANCEL_ACK
            # has already been queued by the connection.
            pass
        except (ConnectionClosed, OSError):
            pass
        except Exception as exc:
            try:
                st.send(
                    struct.pack("<B", 1) +
                    f"{type(exc).__name__}: {exc}".encode(),
                    ftype=ERROR, flags=FLAG_END)
            except Exception:
                pass

    def connections_snapshot(self):
        with self._conns_lock:
            return list(self.connections)

    def close(self) -> None:
        self._stopping.set()
        try:
            self._listen.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self._listen.close()
        except OSError:
            pass
        with self._conns_lock:
            conns = list(self.connections)
        for conn in conns:
            conn.close()
