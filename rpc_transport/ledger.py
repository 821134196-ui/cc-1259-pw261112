"""Thread-safe accounting ledger.

The task requires two separate books:

1. **Complete packets** — frames that were fully written to / read from the
   socket (a frame is only counted as complete once its whole header+payload
   has crossed the socket boundary).
2. **Request bytes** — the caller-supplied RPC request body bytes, accounted
   independently of wire/frame bytes.

The ledger also keeps the live userspace buffer gauge and its all-time peak
so the acceptance scenario can check the buffer ceiling.
"""

from __future__ import annotations

import threading
from typing import Dict, Any


class Ledger:
    def __init__(self, name: str = "conn"):
        self.name = name
        self._lock = threading.Lock()

        # --- complete packet counts (one frame = one complete packet) ---
        self.frames_written = 0
        self.frames_read = 0
        self.control_frames_written = 0
        self.control_frames_read = 0
        self.data_frames_written = 0
        self.data_frames_read = 0
        self.request_frames_written = 0
        self.request_frames_read = 0
        self.response_frames_written = 0
        self.response_frames_read = 0

        # --- byte accounts ---
        self.wire_bytes_written = 0   # full encoded frame bytes (hdr+payload)
        self.wire_bytes_read = 0
        self.data_bytes_written = 0   # DATA/RESPONSE/ERROR payload bytes
        self.data_bytes_read = 0
        # The separate "request bytes" book: actual RPC request bodies.
        self.request_bytes_written = 0
        self.request_bytes_read = 0

        # --- partial write handling ---
        self.write_syscalls = 0
        self.partial_write_events = 0  # send() calls shorter than offered
        self.partial_write_bytes = 0   # bytes that needed a follow-up send

        # --- cancellation cross-counts ---
        self.cancelled_pending_frames = 0   # queued in outbox, dropped
        self.cancelled_pending_bytes = 0
        self.cancelled_inflight_frames = 0  # already dequeued/writing at cancel
        self.cancelled_inflight_bytes = 0
        self.late_data_frames = 0           # DATA arriving after local cancel
        self.late_data_bytes = 0
        self.discarded_at_ack_frames = 0    # buffered chunks dropped at ACK
        self.discarded_at_ack_bytes = 0
        self.frames_unknown_stream = 0

        # --- live buffer gauge (bytes owned by our buffers, not the kernel) ---
        self.buffer_bytes = 0
        self.peak_buffer_bytes = 0
        self.buffer_limit: int | None = None
        self.buffer_overrun_events = 0

    # -- low level mutators -------------------------------------------------
    def _bump(self, attr: str, n: int = 1) -> None:
        with self._lock:
            setattr(self, attr, getattr(self, attr) + n)

    def add(self, attr: str, n: int = 1) -> None:
        if n:
            self._bump(attr, int(n))

    def buffer_adjust(self, delta: int) -> None:
        with self._lock:
            self.buffer_bytes += delta
            if self.buffer_bytes < 0:
                # Should never happen; a sign of an accounting bug.
                self.buffer_bytes = 0
            if self.buffer_bytes > self.peak_buffer_bytes:
                self.peak_buffer_bytes = self.buffer_bytes
            if self.buffer_limit is not None and \
                    self.buffer_bytes > self.buffer_limit:
                self.buffer_overrun_events += 1

    def set_buffer_limit(self, limit: int) -> None:
        with self._lock:
            self.buffer_limit = int(limit)

    # -- frame-level recording ---------------------------------------------
    def record_written(self, ftype: int, payload_len: int,
                       packet_len: int) -> None:
        """Book one COMPLETE outbound frame (only after write_all finished).

        Partial-write/syscall counters are bumped live by the writer via
        :meth:`add` so backpressure tests can observe them mid-frame.
        """
        from .framing import CONTROL_TYPES, REQUEST, RESPONSE, DATA, ERROR
        with self._lock:
            self.frames_written += 1
            self.wire_bytes_written += packet_len
            if ftype in CONTROL_TYPES:
                self.control_frames_written += 1
            else:
                self.data_frames_written += 1
                self.data_bytes_written += payload_len
            if ftype == REQUEST:
                self.request_frames_written += 1
            elif ftype == RESPONSE:
                self.response_frames_written += 1

    def record_read(self, frame) -> None:
        from .framing import CONTROL_TYPES, REQUEST, RESPONSE
        with self._lock:
            self.frames_read += 1
            self.wire_bytes_read += 13 + len(frame.payload)  # HEADER_SIZE
            if frame.type in CONTROL_TYPES:
                self.control_frames_read += 1
            else:
                self.data_frames_read += 1
                self.data_bytes_read += len(frame.payload)
            if frame.type == REQUEST:
                self.request_frames_read += 1
            elif frame.type == RESPONSE:
                self.response_frames_read += 1

    def record_request_bytes(self, n: int, written: bool) -> None:
        self._bump("request_bytes_written" if written
                   else "request_bytes_read", int(n))

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {k: v for k, v in self.__dict__.items()
                    if not k.startswith("_")}

    def summary_line(self) -> str:
        s = self.snapshot()
        return (
            f"frames(w/r)={s['frames_written']}/{s['frames_read']} "
            f"packets; request_bytes(w/r)="
            f"{s['request_bytes_written']}/{s['request_bytes_read']}; "
            f"wire_bytes(w/r)={s['wire_bytes_written']}/"
            f"{s['wire_bytes_read']}; partial_writes={s['partial_write_events']} "
            f"({s['write_syscalls']} syscalls); "
            f"buffer peak={s['peak_buffer_bytes']}B "
            f"(now={s['buffer_bytes']}B, overruns={s['buffer_overrun_events']}); "
            f"cancel pending drop={s['cancelled_pending_frames']}f/"
            f"{s['cancelled_pending_bytes']}B, inflight crossed="
            f"{s['cancelled_inflight_frames']}f/"
            f"{s['cancelled_inflight_bytes']}B, late="
            f"{s['late_data_frames']}f/{s['late_data_bytes']}B"
        )
