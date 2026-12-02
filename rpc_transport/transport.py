"""Multiplexed connection: reader/writer threads, priority scheduler,
per-stream flow control and cancellation accounting.

Threading model
---------------
* One **reader thread** owns the socket ``recv`` path.  It decodes complete
  frames and either handles control frames directly or routes data frames to
  the owning :class:`Stream` inbox.  It never blocks on application code.
* One **writer thread** owns the socket ``send`` path and a priority
  scheduler: a separate control queue is always eligible first (bounded
  burst priority so a flood of small control frames cannot starve data
  forever), while data frames are served round-robin across streams.
* All queue/credit/lifecycle state is guarded by ``Connection._cv``
  (a :class:`threading.Condition`).  Blocking credit waits release the lock.

Partial writes are handled inside :func:`rpc_transport.framing.write_all`;
a frame is counted as a *complete packet* only after every byte is written.
"""

from __future__ import annotations

import queue
import struct
import threading
import time
from collections import deque
from typing import Callable, Dict, List, Optional, Tuple

from .framing import (
    ACK_OK, ACK_UNKNOWN, CANCEL, CANCEL_ACK, CANCEL_REASON_USER, DATA,
    DATA_TYPES, ERROR, FLAG_END, HEADER_SIZE, PING, PONG, REQUEST,
    RESPONSE, WINDOW_UPDATE, ConnectionClosed, Frame, FrameCodecError,
    read_frame, write_all, set_socket_options,
)
from .ledger import Ledger

DEFAULT_INITIAL_WINDOW = 16 * 1024   # implicit per-direction credit
DEFAULT_MAX_PAYLOAD = 64 * 1024       # bounds head-of-line blocking
CONTROL_BURST_MAX = 4                 # max control frames before one data frame


class StreamError(Exception):
    """A stream-level protocol or transport error."""


class StreamCancelled(StreamError):
    """Raised when an operation touches a stream that was cancelled."""

    def __init__(self, reason: int = 0, ack_status: int = ACK_OK):
        self.reason = reason
        self.ack_status = ack_status
        super().__init__(f"stream cancelled (reason={reason}, ack={ack_status})")


class _ErrorFrame:
    """Inbox marker for an ERROR frame."""

    __slots__ = ("status", "message")

    def __init__(self, payload: bytes):
        self.status = 1
        self.message = ""
        if payload:
            self.status = payload[0]
            self.message = payload[1:].decode("utf-8", "replace")


_END = object()
_CANCELLED = object()
_CLOSED = object()


class ReadGate:
    """Pause/resume switch for the reader thread.

    While paused the reader stops issuing ``recv`` at frame boundaries, so
    bytes accumulate in the kernel socket buffers — this is the test hook
    for "the peer stopped reading data".
    """

    def __init__(self):
        self._cv = threading.Condition()
        self._open = True
        self._closing = False

    def pause(self) -> None:
        with self._cv:
            self._open = False
            self._cv.notify_all()

    def resume(self) -> None:
        with self._cv:
            self._open = True
            self._cv.notify_all()

    def close(self) -> None:
        with self._cv:
            self._closing = True
            self._open = True
            self._cv.notify_all()

    def wait_open(self) -> bool:
        """Block while paused; return once reading may proceed.

        Wakes on :meth:`resume` or :meth:`close`.  It must not time out:
        a paused reader is supposed to stay parked until the test resumes
        the peer.
        """
        with self._cv:
            while not self._open and not self._closing:
                self._cv.wait()
            return True


class FrameItem:
    """One outbound frame waiting in (or being written by) the writer."""

    __slots__ = ("frame", "packet", "sid", "payload_len",
                 "enqueued_at", "write_started_at", "write_finished_at")

    def __init__(self, frame: Frame, packet: bytes):
        self.frame = frame
        self.packet = packet
        self.sid = frame.stream_id
        self.payload_len = len(frame.payload)
        self.enqueued_at = time.perf_counter()
        self.write_started_at: Optional[float] = None
        self.write_finished_at: Optional[float] = None


class Stream:
    """A multiplexed stream: outbound data + inbound chunk inbox.

    The same object is the transport state (guarded by the connection lock
    for queue/credit fields) and the public handle used by RPC code.
    """

    def __init__(self, conn: "Connection", sid: int, window: int,
                 label: str = ""):
        self.conn = conn
        self.sid = sid
        self.label = label

        # outbound
        self.outbox: deque[FrameItem] = deque()
        self.send_credit = window
        self.inflight: Optional[FrameItem] = None
        self.end_sent = False

        # inbound
        self.inbox: "queue.Queue[object]" = queue.Queue()
        self.inbound_bytes = 0
        self.recv_consumed = 0

        # lifecycle / cancellation
        self.cancel_event = threading.Event()   # peer sent CANCEL to us
        self.ack_event = threading.Event()       # our CANCEL got CANCEL_ACK
        self.cancel_sent = False
        self.cancel_sent_at: Optional[float] = None
        self.cancel_reason = 0
        self.ack_at: Optional[float] = None
        self.ack_status = ACK_OK
        self.remote_cancel_at: Optional[float] = None
        self.remote_cancel_reason = 0
        self.is_remote_initiated = False
        self.closed = False

        # per-stream accounting (mirrors the connection ledger)
        self.frames_enqueued = 0
        self.bytes_enqueued = 0
        self.frames_written = 0
        self.bytes_written = 0
        self.frames_dropped = 0
        self.bytes_dropped = 0
        self.cancelled_inflight = 0
        self.late_frames = 0
        self.late_bytes = 0
        self.window_updates = 0

        self.created_at = time.perf_counter()

    # -- user-facing operations --------------------------------------------
    @property
    def cancelled(self) -> bool:
        return self.ack_event.is_set() or self.cancel_event.is_set()

    @property
    def cancel_ack_latency(self) -> Optional[float]:
        if self.cancel_sent_at is not None and self.ack_at is not None:
            return self.ack_at - self.cancel_sent_at
        return None

    def send(self, chunk: bytes = b"", *, end: bool = False,
             ftype: int = DATA, flags: int = 0) -> FrameItem:
        """Send one data-class frame, blocking for flow credit."""
        if end and not flags:
            flags = FLAG_END
        return self.conn.send_data(self.sid, chunk, ftype=ftype, flags=flags)

    def end(self) -> None:
        self.send(b"", end=True)

    def read_chunk(self, timeout: Optional[float] = None) -> Optional[bytes]:
        """Return the next inbound chunk, or ``None`` at clean END.

        Raises :class:`StreamCancelled` / :class:`ConnectionClosed` /
        :class:`StreamError` when the stream terminates abnormally.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if self.ack_event.is_set():
                raise StreamCancelled(self.cancel_reason, self.ack_status)
            if self.cancel_event.is_set():
                raise StreamCancelled(self.remote_cancel_reason)
            if self.closed and self.inbox.empty():
                raise ConnectionClosed("stream connection closed")
            get_timeout = 0.05
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"read_chunk timed out on stream {self.sid}")
                get_timeout = min(0.05, remaining)
            try:
                item = self.inbox.get(timeout=get_timeout)
            except queue.Empty:
                continue
            if item is _END:
                return None
            if item is _CANCELLED:
                raise StreamCancelled(
                    self.cancel_reason, self.ack_status)
            if item is _CLOSED:
                raise ConnectionClosed("connection closed")
            if isinstance(item, _ErrorFrame):
                raise StreamError(f"rpc error {item.status}: {item.message}")
            if isinstance(item, bytes):
                self.conn._on_app_consumed(self.sid, len(item))
                return item
            # Unknown marker — keep waiting.

    def cancel(self, reason: int = CANCEL_REASON_USER) -> "Stream":
        """Send a CANCEL control frame on the priority lane."""
        return self.conn.cancel_stream(self.sid, reason)

    def wait_ack(self, timeout: Optional[float] = None) -> bool:
        return self.ack_event.wait(timeout)

    def stats(self) -> Dict[str, object]:
        with self.conn._cv:
            return {
                "sid": self.sid,
                "label": self.label,
                "outbox_frames": len(self.outbox),
                "send_credit": self.send_credit,
                "inbox_queued": self.inbox.qsize(),
                "inbound_bytes": self.inbound_bytes,
                "recv_consumed": self.recv_consumed,
                "cancel_sent": self.cancel_sent,
                "ack_received": self.ack_event.is_set(),
                "ack_status": self.ack_status,
                "cancel_ack_latency": self.cancel_ack_latency,
                "remote_cancelled": self.cancel_event.is_set(),
                "frames_enqueued": self.frames_enqueued,
                "bytes_enqueued": self.bytes_enqueued,
                "frames_written": self.frames_written,
                "bytes_written": self.bytes_written,
                "frames_dropped": self.frames_dropped,
                "bytes_dropped": self.bytes_dropped,
                "cancelled_inflight": self.cancelled_inflight,
                "late_frames": self.late_frames,
                "late_bytes": self.late_bytes,
                "window_updates": self.window_updates,
            }


class Connection:
    """A multiplexed RPC transport connection over a connected socket."""

    def __init__(self, sock: "socket.socket", *,
                 name: str = "conn",
                 ledger: Optional[Ledger] = None,
                 initial_window: int = DEFAULT_INITIAL_WINDOW,
                 max_payload: int = DEFAULT_MAX_PAYLOAD,
                 read_gate: Optional[ReadGate] = None,
                 on_request: Optional[Callable[["Connection", Frame], None]] = None,
                 sid_seed: int = 1,
                 socket_sndbuf: Optional[int] = None,
                 socket_rcvbuf: Optional[int] = None,
                 nonblocking: bool = True,
                 start_threads: bool = True):
        self.sock = sock
        self.name = name
        self.ledger = ledger or Ledger(name)
        self.window = int(initial_window)
        self.max_payload = int(max_payload)
        self._gate = read_gate or ReadGate()
        self._on_request = on_request

        self._cv = threading.Condition()
        self._ctrl: deque[FrameItem] = deque()
        self._rr: deque[int] = deque()
        self.streams: Dict[int, Stream] = {}
        self._ctrl_burst = 0
        self._closed = False
        self._sid_counter = int(sid_seed)

        self.t0 = time.perf_counter()
        self.write_log: List[Tuple[float, int, int, int, int]] = []
        self._log_lock = threading.Lock()

        self.read_paused_at: Optional[float] = None
        self.read_resumed_at: Optional[float] = None

        set_socket_options(sock, sndbuf=socket_sndbuf, rcvbuf=socket_rcvbuf)
        # Non-blocking + poll-driven I/O in framing lets short writes (and
        # EAGAIN) be counted and retried explicitly instead of freezing the
        # writer inside an uninterruptible send.  Blocking mode is supported
        # too (framing handles short writes in its send loop).
        self._nonblocking = bool(nonblocking)
        if self._nonblocking:
            try:
                sock.setblocking(False)
            except OSError:
                pass

        self._reader_thread: Optional[threading.Thread] = None
        self._writer_thread: Optional[threading.Thread] = None
        if start_threads:
            self.start()

    # -- construction helpers ----------------------------------------------
    @classmethod
    def connect(cls, host: str = "127.0.0.1", port: int = 0, **kwargs) -> "Connection":
        import socket as _socket
        sock = _socket.create_connection((host, int(port)))
        sock.settimeout(None)
        name = kwargs.pop("name", f"client-{host}:{port}")
        return cls(sock, name=name, **kwargs)

    def start(self) -> None:
        if self._reader_thread is not None:
            return
        self._reader_thread = threading.Thread(
            target=self._reader_loop, name=f"{self.name}-reader", daemon=True)
        self._writer_thread = threading.Thread(
            target=self._writer_loop, name=f"{self.name}-writer", daemon=True)
        self._reader_thread.start()
        self._writer_thread.start()

    # -- stream lifecycle ---------------------------------------------------
    def alloc_sid(self) -> int:
        with self._cv:
            sid = self._sid_counter
            self._sid_counter += 2
            return sid

    def create_stream(self, sid: Optional[int] = None, *,
                      label: str = "") -> Stream:
        with self._cv:
            if sid is None:
                sid = self._sid_counter
                self._sid_counter += 2
            st = self.streams.get(sid)
            if st is None:
                st = Stream(self, sid, self.window, label=label)
                self.streams[sid] = st
            return st

    def stream(self, sid: int) -> Optional[Stream]:
        return self.streams.get(sid)

    # -- outbound API -------------------------------------------------------
    def send_control(self, ftype: int, sid: int,
                     payload: bytes = b"") -> FrameItem:
        frame = Frame(ftype, 0, sid, bytes(payload))
        item = FrameItem(frame, frame.encode())
        with self._cv:
            if self._closed:
                raise ConnectionClosed(f"{self.name} is closed")
            self._ctrl.append(item)
            self.ledger.buffer_adjust(len(item.packet))
            self._cv.notify_all()
        return item

    def send_data(self, sid: int, payload: bytes, *,
                  ftype: int = DATA, flags: int = 0,
                  timeout: Optional[float] = None) -> FrameItem:
        if ftype not in DATA_TYPES:
            raise StreamError(f"send_data requires a data-class type, got {ftype}")
        payload = bytes(payload)
        if len(payload) > self.max_payload:
            raise StreamError(
                f"payload {len(payload)} exceeds max_payload {self.max_payload}")
        frame = Frame(ftype, flags, sid, payload)
        packet = frame.encode()
        if len(packet) > self.max_payload + HEADER_SIZE:
            raise StreamError("encoded frame too large")

        st = self.create_stream(sid)
        deadline = None if timeout is None else time.monotonic() + timeout

        with self._cv:
            while True:
                if self._closed:
                    raise ConnectionClosed(f"{self.name} is closed")
                if st.cancel_event.is_set():
                    raise StreamCancelled(st.remote_cancel_reason)
                if st.ack_event.is_set() and st.cancel_sent:
                    raise StreamCancelled(st.cancel_reason, st.ack_status)
                if st.send_credit >= len(payload):
                    break
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(
                            f"flow-control credit wait timed out on sid {sid}")
                    self._cv.wait(timeout=min(0.1, remaining))
                else:
                    self._cv.wait(timeout=0.1)

            st.send_credit -= len(payload)
            if flags & FLAG_END:
                st.end_sent = True
            item = FrameItem(frame, packet)
            st.outbox.append(item)
            st.frames_enqueued += 1
            st.bytes_enqueued += len(payload)
            if len(st.outbox) == 1:
                self._rr.append(sid)
            self.ledger.buffer_adjust(len(packet))
            self._cv.notify_all()
        return item

    def cancel_stream(self, sid: int,
                      reason: int = CANCEL_REASON_USER) -> Stream:
        """Send CANCEL on the high-priority control lane (idempotent)."""
        st = self.create_stream(sid)
        with self._cv:
            if st.cancel_sent:
                return st
            st.cancel_sent = True
            st.cancel_sent_at = time.perf_counter()
            st.cancel_reason = reason & 0xFF
            payload = struct.pack("<B", reason & 0xFF)
            frame = Frame(CANCEL, 0, sid, payload)
            item = FrameItem(frame, frame.encode())
            self._ctrl.append(item)
            self.ledger.buffer_adjust(len(item.packet))
            self._cv.notify_all()
        return st

    def pause_reads(self) -> float:
        """Stop the reader thread from draining the socket (test hook)."""
        self._gate.pause()
        self.read_paused_at = time.perf_counter()
        return self.read_paused_at

    def resume_reads(self) -> float:
        """Let the reader drain the socket again (test hook)."""
        self._gate.resume()
        self.read_resumed_at = time.perf_counter()
        return self.read_resumed_at

    # -- inbound flow-control accounting ------------------------------------
    def _on_app_consumed(self, sid: int, n: int) -> None:
        """The application consumed ``n`` inbound bytes; grant them back."""
        if n <= 0:
            return
        with self._cv:
            st = self.streams.get(sid)
            if st is None:
                return
            st.recv_consumed += n
            self.ledger.buffer_adjust(-n)  # inbound chunk leaves our buffer
            inc = struct.pack("<I", min(n, 0xFFFFFFFF))
            frame = Frame(WINDOW_UPDATE, 0, sid, inc)
            item = FrameItem(frame, frame.encode())
            self._ctrl.append(item)
            self.ledger.buffer_adjust(len(item.packet))
            self._cv.notify_all()

    # -- writer thread + scheduler ------------------------------------------
    def _pick_next_item(self) -> Optional[FrameItem]:
        with self._cv:
            while True:
                if self._closed:
                    return None

                # High-priority control lane.  It always wins when data has
                # nothing queued (the window-exhausted case).  Under a
                # continuous control flood we cap the burst and then serve a
                # data frame so the body cannot be starved long-term.
                if self._ctrl and (
                        self._ctrl_burst < CONTROL_BURST_MAX or not self._rr):
                    item = self._ctrl.popleft()
                    self._ctrl_burst += 1
                    return item

                item = self._pick_data_locked()
                if item is not None:
                    self._ctrl_burst = 0
                    return item

                if self._ctrl:
                    # Burst cap reached but no data is ready right now.
                    item = self._ctrl.popleft()
                    self._ctrl_burst += 1
                    return item

                self._cv.wait(timeout=0.1)

    def _pick_data_locked(self) -> Optional[FrameItem]:
        """Round-robin pick among streams that have queued data frames."""
        while self._rr:
            sid = self._rr[0]
            st = self.streams.get(sid)
            if st is None or not st.outbox:
                self._rr.popleft()
                continue
            item = st.outbox.popleft()
            st.inflight = item
            if st.outbox:
                self._rr.rotate(-1)  # fairness: move this stream to the back
            else:
                self._rr.popleft()
            return item
        return None

    def _writer_loop(self) -> None:
        while True:
            item = self._pick_next_item()
            if item is None:
                return
            item.write_started_at = time.perf_counter()
            try:
                _sent, syscalls, partials = write_all(
                    self.sock, item.packet,
                    on_sent=lambda n: self.ledger.buffer_adjust(-n),
                    on_partial=lambda short: (
                        self.ledger.add("partial_write_events"),
                        self.ledger.add("partial_write_bytes", short)))
            except ConnectionClosed as exc:
                self._fail_connection(f"writer: {exc}")
                return
            item.write_finished_at = time.perf_counter()

            self.ledger.add("write_syscalls", syscalls)
            self.ledger.record_written(
                item.frame.type, item.payload_len, len(item.packet))
            with self._cv:
                st = self.streams.get(item.sid) if item.sid else None
                # Only data-plane frames belong to a stream's packet book;
                # control frames that merely target this sid (CANCEL_ACK,
                # WINDOW_UPDATE) are accounted in the global control ledger.
                if st is not None and item.frame.type in DATA_TYPES:
                    st.frames_written += 1
                    st.bytes_written += item.payload_len
                if st is not None and st.inflight is item:
                    st.inflight = None
            self._log_write(item, syscalls, partials)

    def _log_write(self, item: FrameItem, syscalls: int,
                   partials: int) -> None:
        rec = (time.perf_counter() - self.t0, item.frame.type,
               item.sid, item.payload_len, partials)
        with self._log_lock:
            self.write_log.append(rec)
            if len(self.write_log) > 8192:
                del self.write_log[:4096]

    def write_order(self) -> List[Tuple[float, int, int, int, int]]:
        with self._log_lock:
            return list(self.write_log)

    # -- reader thread + dispatch -------------------------------------------
    def _reader_loop(self) -> None:
        while True:
            self._gate.wait_open()
            try:
                frame = read_frame(self.sock, self.max_payload)
            except FrameCodecError as exc:
                self._fail_connection(f"codec: {exc}")
                return
            except ConnectionClosed as exc:
                self._fail_connection(f"reader: {exc}")
                return
            if frame is None:
                self._fail_connection("peer EOF")
                return
            self.ledger.record_read(frame)
            try:
                self._dispatch(frame)
            except Exception as exc:  # a dispatch bug must not kill the reader
                self._fail_connection(f"dispatch: {exc!r}")
                return

    def _dispatch(self, frame: Frame) -> None:
        t = frame.type
        if t == WINDOW_UPDATE:
            self._handle_window_update(frame)
        elif t == CANCEL:
            self._handle_remote_cancel(frame)
        elif t == CANCEL_ACK:
            self._handle_cancel_ack(frame)
        elif t == PING:
            # Control lane liveness: answer immediately on the same lane.
            self.send_control(PONG, frame.stream_id, frame.payload)
        elif t == PONG:
            pass  # RTT is observable via write/read logs if needed
        elif t in (DATA, RESPONSE, ERROR):
            self._route_inbound_data(frame)
        elif t == REQUEST:
            self._handle_request(frame)
        elif t == HELLO:
            pass
        else:
            self.ledger.add("frames_unknown_stream")

    def _handle_window_update(self, frame: Frame) -> None:
        inc = 0
        if len(frame.payload) >= 4:
            inc = struct.unpack("<I", frame.payload[:4])[0]
        with self._cv:
            st = self.streams.get(frame.stream_id)
            if st is not None and inc:
                st.send_credit += inc
                st.window_updates += 1
                self._cv.notify_all()

    def _route_inbound_data(self, frame: Frame) -> None:
        with self._cv:
            st = self.streams.get(frame.stream_id)
            if st is None:
                self.ledger.add("frames_unknown_stream")
                return
            # A CANCEL we originated is in flight / acknowledged: anything
            # still arriving belongs to the cross-cancellation window and is
            # counted separately instead of being delivered.
            if st.cancel_sent:
                self.ledger.add("late_data_frames")
                self.ledger.add("late_data_bytes", len(frame.payload))
                st.late_frames += 1
                st.late_bytes += len(frame.payload)
                if frame.flags & FLAG_END:
                    st.inbox.put(_END)
                return
            if frame.type == ERROR:
                st.inbox.put(_ErrorFrame(frame.payload))
            elif frame.payload:
                st.inbox.put(frame.payload)
                st.inbound_bytes += len(frame.payload)
                self.ledger.buffer_adjust(len(frame.payload))
            if frame.flags & FLAG_END:
                st.end_recv = True
                st.inbox.put(_END)

    def _handle_request(self, frame: Frame) -> None:
        st = self.create_stream(frame.stream_id)
        st.is_remote_initiated = True
        if self._on_request is not None:
            self._on_request(self, frame)

    def _handle_remote_cancel(self, frame: Frame) -> None:
        reason = frame.payload[0] if frame.payload else 0
        status = ACK_OK
        with self._cv:
            st = self.streams.get(frame.stream_id)
            if st is None:
                status = ACK_UNKNOWN
            else:
                st.remote_cancelled = True
                st.remote_cancel_at = time.perf_counter()
                st.remote_cancel_reason = reason
                st.cancel_event.set()

                # --- 待发帧 (still in the per-stream outbox): drop now ---
                dropped_f = dropped_b = 0
                while st.outbox:
                    item = st.outbox.popleft()
                    dropped_f += 1
                    dropped_b += item.payload_len
                    self.ledger.buffer_adjust(-len(item.packet))
                    st.frames_dropped += 1
                    st.bytes_dropped += item.payload_len
                if frame.stream_id in self._rr:
                    try:
                        self._rr.remove(frame.stream_id)
                    except ValueError:
                        pass

                # --- 已发/在发帧 (already dequeued by writer) ---
                if st.inflight is not None:
                    st.cancelled_inflight += 1
                    self.ledger.add("cancelled_inflight_frames")
                    self.ledger.add(
                        "cancelled_inflight_bytes", st.inflight.payload_len)

                self.ledger.add("cancelled_pending_frames", dropped_f)
                self.ledger.add("cancelled_pending_bytes", dropped_b)
                self._cv.notify_all()

        # The receipt goes out on the priority control lane after any frame
        # currently being written finishes (framing cannot be interleaved).
        self.send_control(
            CANCEL_ACK, frame.stream_id, struct.pack("<B", status))
        if st is not None:
            st.inbox.put(_CANCELLED)

    def _handle_cancel_ack(self, frame: Frame) -> None:
        status = frame.payload[0] if frame.payload else ACK_OK
        with self._cv:
            st = self.streams.get(frame.stream_id)
            if st is None:
                return
            st.ack_status = status
            st.ack_at = time.perf_counter()
            st.ack_event.set()
            self._cv.notify_all()
        if st is not None:
            # Discard chunks that were already received and sitting in the
            # inbox when cancellation completed; balance the buffer gauge.
            dropped_b = 0
            dropped_f = 0
            while True:
                try:
                    item = st.inbox.get_nowait()
                except queue.Empty:
                    break
                if isinstance(item, bytes):
                    dropped_b += len(item)
                    dropped_f += 1
            if dropped_b:
                self.ledger.buffer_adjust(-dropped_b)
                self.ledger.add("discarded_at_ack_frames", dropped_f)
                self.ledger.add("discarded_at_ack_bytes", dropped_b)
            st.inbox.put(_CANCELLED)

    # -- failure / shutdown -------------------------------------------------
    def _fail_connection(self, reason: str) -> None:
        with self._cv:
            if self._closed:
                return
            self._closed = True
            for st in self.streams.values():
                st.closed = True
                st.cancel_event.set()
                st.ack_event.set()
                st.inbox.put(_CLOSED)
            self._cv.notify_all()
            self._gate.close()
        try:
            self.sock.shutdown(__import__("socket").SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    def close(self, join_timeout: float = 3.0) -> None:
        with self._cv:
            self._closed = True
            self._gate.close()
            self._cv.notify_all()
        try:
            self.sock.shutdown(__import__("socket").SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass
        for t in (self._reader_thread, self._writer_thread):
            if t is not None and t is not threading.current_thread():
                t.join(timeout=join_timeout)

    def is_closed(self) -> bool:
        with self._cv:
            return self._closed

    # -- diagnostics --------------------------------------------------------
    def stream_stats(self) -> List[Dict[str, object]]:
        return [st.stats() for st in list(self.streams.values())]

    def snapshot(self) -> Dict[str, object]:
        snap = self.ledger.snapshot()
        with self._cv:
            snap["closed"] = self._closed
            snap["ctrl_queued"] = len(self._ctrl)
            snap["data_rr"] = list(self._rr)
            snap["streams"] = len(self.streams)
        return snap
