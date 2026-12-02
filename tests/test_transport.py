"""Deterministic unit + real-socket integration tests for rpc_transport.

Run from /workspace::

    python3 -m unittest discover -s tests -v

Coverage map
------------
* framing: 13-byte header layout, codec round-trip matrix, bad magic /
  truncated frames, byte-at-a-time reassembly over a real socketpair with
  the non-blocking EAGAIN + poll path exercised.
* write_all: deterministic short writes via a FakeSocket (exact syscall /
  partial-event / short-byte accounting), simulated EAGAIN retry through
  select.poll, and a real loopback TCP slow-drain test proving integrity.
* ledger: live buffer gauge, peak, overrun counting/clamping, and the two
  separate books (complete packets vs caller request bytes).
* ReadGate: pause blocks the reader, resume/close release it.
* scheduler white-box: control burst cap (4) then one data frame, control
  lane always served when the data RR is empty, round-robin fairness.
* cancellation white-box: remote CANCEL drains the outbox with separate
  pending/inflight counts, queues exactly one CANCEL_ACK, sets lifecycle
  markers; unknown stream answers ACK_UNKNOWN.
* end-to-end over real 127.0.0.1 TCP: unary echo / handler error mapping,
  ordered streaming, multiplexing unary alongside a stream, request-byte
  parity, ERROR frames, clean shutdown with thread join.
* flow control: credit window bounds enqueued frames and WINDOW_UPDATE
  recovery resumes a blocked handler.
* reader-gate stop/resume recovery with a live collector.
* integrated cross-cancellation with deep deterministic pending queues plus
  a surviving sibling lane, conservation invariants and real partial
  writes.
"""

from __future__ import annotations

import errno
import os
import socket
import struct
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rpc_transport import (  # noqa: E402
    CANCEL,
    CANCEL_ACK,
    CONTROL_BURST_MAX,
    DATA,
    ERROR,
    FLAG_END,
    FLAG_STREAM,
    HEADER_SIZE,
    HEADER_STRUCT,
    MAGIC,
    PING,
    REQUEST,
    RESPONSE,
    VERSION,
    WINDOW_UPDATE,
    Connection,
    ConnectionClosed,
    Frame,
    FrameCodecError,
    FrameItem,
    Ledger,
    ReadGate,
    RpcClient,
    RpcError,
    RpcServer,
    StreamCancelled,
    StreamError,
    read_frame,
    write_all,
)
from rpc_transport.framing import ACK_OK, ACK_UNKNOWN  # noqa: E402
from rpc_transport.rpc import (  # noqa: E402
    decode_rpc_request,
    decode_rpc_response,
    encode_rpc_request,
    encode_rpc_response,
)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def wait_until(pred, timeout=5.0, interval=0.01):
    """Poll ``pred`` until truthy; return the final predicate value."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if pred():
                return True
        except Exception:
            raise
        time.sleep(interval)
    return bool(pred())


def tcp_loopback_pair():
    """Return two connected TCP sockets on 127.0.0.1 ephemeral ports."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    client = socket.create_connection(("127.0.0.1", port))
    server, _addr = listener.accept()
    listener.close()
    return client, server


class BufferSocket:
    """In-memory socket double: ``recv(n)`` serves the encoded byte stream."""

    def __init__(self, data: bytes):
        self._data = bytes(data)
        self._pos = 0

    def recv(self, n: int) -> bytes:
        if self._pos >= len(self._data):
            return b""
        chunk = self._data[self._pos:self._pos + n]
        self._pos += len(chunk)
        return chunk


class FakeSocket:
    """Socket double for :func:`write_all`.

    * ``chunk_size`` caps every successful ``send`` return (short writes).
    * ``eagain_times`` makes the first N ``send`` calls raise EAGAIN; the
      poll wait then uses ``poll_sock.fileno()`` (a real writable fd).
    """

    def __init__(self, chunk_size=None, eagain_times=0, poll_sock=None):
        self.chunk_size = chunk_size
        self.eagain_left = eagain_times
        self.poll_sock = poll_sock
        self.sent = bytearray()
        self.send_calls = 0

    def send(self, data: memoryview | bytes) -> int:
        self.send_calls += 1
        if self.eagain_left > 0:
            self.eagain_left -= 1
            raise BlockingIOError(errno.EAGAIN, "simulated EAGAIN")
        if self.chunk_size is None:
            n = len(data)
        else:
            n = min(self.chunk_size, len(data))
        self.sent.extend(bytes(data[:n]))
        return n

    def fileno(self) -> int:
        return self.poll_sock.fileno() if self.poll_sock is not None else -1


def patterned_chunk(seq: int, size: int) -> bytes:
    return struct.pack("<I", seq) + bytes([(seq * 7 + 3) & 0xFF]) * (size - 4)


def parse_chunk(chunk: bytes):
    return struct.unpack("<I", chunk[:4])[0], chunk[4:]


# ---------------------------------------------------------------------------
# framing codec
# ---------------------------------------------------------------------------

class TestFramingCodec(unittest.TestCase):

    def test_header_layout(self):
        self.assertEqual(HEADER_SIZE, 13)
        raw = HEADER_STRUCT.pack(MAGIC, VERSION, DATA, FLAG_END,
                                 0x12345678, 0)
        # "<H" stores the magic little-endian: 0x5250 -> wire bytes 50 52.
        self.assertEqual(raw[:2], MAGIC.to_bytes(2, "little"))
        self.assertEqual(raw[2], VERSION)
        magic, ver, ftype, flags, sid, length = HEADER_STRUCT.unpack(raw)
        self.assertEqual((magic, ver, ftype, flags, sid, length),
                         (MAGIC, VERSION, DATA, FLAG_END, 0x12345678, 0))
        # The u32 fields are little-endian too.
        self.assertEqual(raw[5:9], (0x12345678).to_bytes(4, "little"))

    def test_roundtrip_matrix(self):
        cases = [
            (PING, 0, 0, b""),
            (DATA, FLAG_END, 1, b"a"),
            (REQUEST, FLAG_STREAM, 7, b"req-body"),
            (RESPONSE, FLAG_END, 0xFFFFFFFF, bytes(range(256))),
            (DATA, 0, 12345, b"\x00\x01\x02" * 1000),
            (ERROR, FLAG_END, 99, b"x" * 70000),
            (CANCEL, 0, 42, struct.pack("<B", 0)),
            (CANCEL_ACK, 0, 42, struct.pack("<B", ACK_OK)),
            (WINDOW_UPDATE, 0, 42, struct.pack("<I", 16384)),
        ]
        for ftype, flags, sid, payload in cases:
            with self.subTest(ftype=ftype, sid=sid, n=len(payload)):
                packet = Frame(ftype, flags, sid, payload).encode()
                self.assertEqual(len(packet), HEADER_SIZE + len(payload))
                got = read_frame(BufferSocket(packet), max_payload=1 << 20)
                self.assertIsNotNone(got)
                self.assertEqual(
                    (got.type, got.flags, got.stream_id, got.payload),
                    (ftype, flags, sid, payload))

    def test_encode_rejects_out_of_range_stream_id(self):
        with self.assertRaises(FrameCodecError):
            Frame(DATA, 0, 1 << 32, b"x").encode()

    def test_read_bad_magic_raises_codec_error(self):
        reader, writer = socket.socketpair()
        try:
            writer.sendall(
                HEADER_STRUCT.pack(0xDEAD, VERSION, PING, 0, 0, 0))
            with self.assertRaises(FrameCodecError):
                read_frame(reader)
        finally:
            reader.close()
            writer.close()

    def test_read_bad_version_raises_codec_error(self):
        reader, writer = socket.socketpair()
        try:
            writer.sendall(
                HEADER_STRUCT.pack(MAGIC, 99, PING, 0, 0, 0))
            with self.assertRaises(FrameCodecError):
                read_frame(reader)
        finally:
            reader.close()
            writer.close()

    def test_read_oversize_payload_rejected(self):
        reader, writer = socket.socketpair()
        try:
            writer.sendall(
                HEADER_STRUCT.pack(MAGIC, VERSION, DATA, 0, 1, 100000))
            with self.assertRaises(FrameCodecError):
                read_frame(reader, max_payload=1024)
        finally:
            reader.close()
            writer.close()

    def test_read_truncated_frame_raises_closed(self):
        reader, writer = socket.socketpair()
        try:
            writer.sendall(
                HEADER_STRUCT.pack(MAGIC, VERSION, DATA, 0, 1, 100)
                + b"01234")
            writer.close()
            with self.assertRaises(ConnectionClosed):
                read_frame(reader)
        finally:
            try:
                reader.close()
            except OSError:
                pass
            try:
                writer.close()
            except OSError:
                pass

    def test_byte_at_a_time_reassembly_with_eagain(self):
        """One byte per send on a non-blocking reader exercises poll retry."""
        reader, writer = socket.socketpair()
        reader.setblocking(False)
        payload = bytes((i * 13 + 1) & 0xFF for i in range(300))
        packet = Frame(DATA, FLAG_END, 42, payload).encode()

        def slow_sender():
            for byte in packet:
                writer.send(bytes([byte]))
                time.sleep(0.0002)

        sender = threading.Thread(target=slow_sender, daemon=True)
        sender.start()
        try:
            got = read_frame(reader, max_payload=1 << 20)
        finally:
            sender.join(5)
            reader.close()
            writer.close()
        self.assertIsNotNone(got)
        self.assertEqual(got.type, DATA)
        self.assertEqual(got.flags, FLAG_END)
        self.assertEqual(got.stream_id, 42)
        self.assertEqual(got.payload, payload)


# ---------------------------------------------------------------------------
# write_all partial-write loop
# ---------------------------------------------------------------------------

class TestWriteAll(unittest.TestCase):

    def test_deterministic_three_byte_short_writes(self):
        fake = FakeSocket(chunk_size=3)
        data = bytes(range(10))
        shortfalls = []
        sent_sizes = []
        total, syscalls, events = write_all(
            fake, data,
            on_sent=lambda n: sent_sizes.append(n),
            on_partial=lambda short: shortfalls.append(short))
        self.assertEqual(total, 10)
        self.assertEqual(syscalls, 4)          # 3 + 3 + 3 + 1
        self.assertEqual(events, 3)           # last call accepted all
        self.assertEqual(shortfalls, [7, 4, 1])
        self.assertEqual(sum(shortfalls), 12)
        self.assertEqual(sent_sizes, [3, 3, 3, 1])
        self.assertEqual(sum(sent_sizes), 10)
        self.assertEqual(bytes(fake.sent), data)
        self.assertEqual(fake.send_calls, 4)

    def test_one_byte_chunks_account_every_shortfall(self):
        fake = FakeSocket(chunk_size=1)
        data = b"z" * 100
        short_sum = 0

        def on_partial(short):
            nonlocal short_sum
            short_sum += short

        total, syscalls, events = write_all(fake, data, on_partial=on_partial)
        self.assertEqual((total, syscalls, events), (100, 100, 99))
        # shortfall on call with remaining r (r=100..2) is r-1
        self.assertEqual(short_sum, sum(range(1, 100)))
        self.assertEqual(bytes(fake.sent), data)

    def test_eagain_is_retried_via_poll_without_losing_position(self):
        poll_a, poll_b = socket.socketpair()
        try:
            fake = FakeSocket(eagain_times=2, poll_sock=poll_a)
            data = b"abc123" * 200
            total, syscalls, events = write_all(fake, data)
            self.assertEqual(total, len(data))
            self.assertEqual(syscalls, 1)       # only the success counts
            self.assertEqual(events, 0)
            self.assertEqual(fake.send_calls, 3)  # 2 EAGAIN + 1 full accept
            self.assertEqual(bytes(fake.sent), data)
        finally:
            poll_a.close()
            poll_b.close()

    def test_real_tcp_backpressure_short_writes_and_integrity(self):
        """Real loopback TCP with tiny buffers: genuine short writes, then
        drain and byte-exact reassembly."""
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]
        receiver = socket.create_connection(("127.0.0.1", port))
        sender, _ = listener.accept()
        listener.close()
        try:
            sender.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            receiver.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sender.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 16384)
            receiver.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
            sender.setblocking(False)

            payload = bytes((i * 37 + 5) & 0xFF for i in range(128 * 1024))
            partial_seen = threading.Event()
            info = {}

            def writer():
                try:
                    info["result"] = write_all(
                        sender, payload,
                        on_partial=lambda short: partial_seen.set())
                except BaseException as exc:  # captured for the assertion
                    info["error"] = repr(exc)

            thread = threading.Thread(target=writer, daemon=True)
            thread.start()
            self.assertTrue(partial_seen.wait(5),
                            "a short send was never observed under backpressure")

            got = bytearray()
            deadline = time.monotonic() + 25
            while len(got) < len(payload) and time.monotonic() < deadline:
                chunk = receiver.recv(65536)
                if not chunk:
                    break
                got.extend(chunk)

            thread.join(15)
            self.assertFalse(thread.is_alive(), "write_all writer thread hung")
            self.assertNotIn("error", info, info.get("error"))
            self.assertEqual(len(got), len(payload))
            self.assertEqual(bytes(got), payload)
            _total, syscalls, events = info["result"]
            self.assertGreaterEqual(events, 1)
            self.assertGreaterEqual(syscalls, 2)
        finally:
            sender.close()
            receiver.close()


# ---------------------------------------------------------------------------
# ledger
# ---------------------------------------------------------------------------

class TestLedger(unittest.TestCase):

    def test_buffer_gauge_peak_overrun_and_clamp(self):
        led = Ledger("unit")
        led.set_buffer_limit(100)
        led.buffer_adjust(60)
        led.buffer_adjust(60)  # 120 > 100 -> one overrun event
        led.buffer_adjust(-120)
        led.buffer_adjust(-5)  # would go negative -> clamped to 0
        self.assertEqual(led.buffer_bytes, 0)
        self.assertEqual(led.peak_buffer_bytes, 120)
        self.assertEqual(led.buffer_overrun_events, 1)

    def test_packet_book_and_request_byte_book_are_separate(self):
        led = Ledger("unit")
        inbound = Frame(DATA, 0, 3, b"hello")  # 5 payload + 13 header
        led.record_read(inbound)
        led.record_written(RESPONSE, 4, HEADER_SIZE + 4)
        led.record_request_bytes(195, written=True)
        led.record_request_bytes(195, written=False)
        snap = led.snapshot()
        self.assertEqual(snap["frames_read"], 1)
        self.assertEqual(snap["wire_bytes_read"], HEADER_SIZE + 5)
        self.assertEqual(snap["data_bytes_read"], 5)
        self.assertEqual(snap["frames_written"], 1)
        self.assertEqual(snap["wire_bytes_written"], HEADER_SIZE + 4)
        self.assertEqual(snap["response_frames_written"], 1)
        self.assertEqual(snap["request_bytes_written"], 195)
        self.assertEqual(snap["request_bytes_read"], 195)

    def test_cancel_counters_accumulate(self):
        led = Ledger("unit")
        led.add("cancelled_pending_frames", 14)
        led.add("cancelled_pending_bytes", 14 * 4096)
        led.add("cancelled_inflight_frames", 1)
        led.add("cancelled_inflight_bytes", 4096)
        led.add("late_data_frames", 10)
        self.assertEqual(led.cancelled_pending_frames, 14)
        self.assertEqual(led.cancelled_inflight_frames, 1)
        self.assertEqual(led.late_data_frames, 10)
        line = led.summary_line()
        self.assertIn("cancel pending drop=14f", line)
        self.assertIn("inflight crossed=1f/4096B", line)


# ---------------------------------------------------------------------------
# ReadGate
# ---------------------------------------------------------------------------

class TestReadGate(unittest.TestCase):

    def test_pause_blocks_and_resume_releases(self):
        gate = ReadGate()
        gate.pause()
        released = threading.Event()

        def waiter():
            gate.wait_open()
            released.set()

        thread = threading.Thread(target=waiter, daemon=True)
        thread.start()
        time.sleep(0.15)
        self.assertFalse(released.wait(0.2), "wait_open returned while paused")
        gate.resume()
        self.assertTrue(released.wait(2), "resume did not release wait_open")
        thread.join(2)

    def test_close_releases_paused_waiter(self):
        gate = ReadGate()
        gate.pause()
        released = threading.Event()
        thread = threading.Thread(
            target=lambda: (gate.wait_open(), released.set()), daemon=True)
        thread.start()
        time.sleep(0.1)
        gate.close()
        self.assertTrue(released.wait(2), "close did not release wait_open")
        thread.join(2)


# ---------------------------------------------------------------------------
# white-box scheduler
# ---------------------------------------------------------------------------

class WhiteBoxConnection:
    """Context manager giving a no-thread Connection over a socketpair."""

    def __init__(self):
        self.read_end, self.write_end = socket.socketpair()
        self.conn = Connection(self.read_end, name="whitebox",
                               start_threads=False)

    def close(self):
        self.conn.close()
        try:
            self.write_end.close()
        except OSError:
            pass

    def __enter__(self):
        return self.conn

    def __exit__(self, *exc):
        self.close()
        return False


class TestSchedulerWhiteBox(unittest.TestCase):

    def _pick_types(self, conn, n):
        types = []
        for _ in range(n):
            item = conn._pick_next_item()
            self.assertIsNotNone(item, "scheduler returned None while items queued")
            types.append(item.frame.type)
        return types

    def test_control_burst_cap_then_one_data_frame(self):
        with WhiteBoxConnection() as conn:
            for _ in range(6):
                conn.send_control(PING, 0, b"ping")
            conn.send_data(1, b"x" * 10, ftype=DATA)
            seq = self._pick_types(conn, 7)
            # 4 control frames fill the burst; the 5th pick must be data;
            # the remaining 2 control frames then go on the priority lane.
            self.assertEqual(
                seq,
                [PING, PING, PING, PING, DATA, PING, PING])
            self.assertEqual(conn._ctrl_burst, 2)

    def test_control_flood_without_data_is_never_starved_or_capped(self):
        with WhiteBoxConnection() as conn:
            for _ in range(10):
                conn.send_control(PING, 0, b"p")
            seq = self._pick_types(conn, 10)
            self.assertEqual(seq, [PING] * 10)
            self.assertEqual(conn._ctrl_burst, 10)

    def test_round_robin_fairness_between_data_streams(self):
        with WhiteBoxConnection() as conn:
            for _ in range(3):
                conn.send_data(1, b"a" * 8)
            for _ in range(3):
                conn.send_data(2, b"b" * 8)
            sids = []
            for _ in range(6):
                item = conn._pick_next_item()
                self.assertIsNotNone(item)
                sids.append(item.sid)
            self.assertEqual(sids, [1, 2, 1, 2, 1, 2])
            self.assertEqual(list(conn._rr), [])

    def test_pick_returns_none_after_close(self):
        box = WhiteBoxConnection()
        conn = box.conn
        conn.send_control(PING, 0, b"p")
        conn.close()
        self.assertIsNone(conn._pick_next_item())
        try:
            box.write_end.close()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# white-box cancellation accounting
# ---------------------------------------------------------------------------

class TestRemoteCancelWhiteBox(unittest.TestCase):

    def test_remote_cancel_drains_pending_and_counts_inflight(self):
        box = WhiteBoxConnection()
        conn = box.conn
        try:
            sid = 7
            st = conn.create_stream(sid, label="wb")

            p1 = Frame(DATA, 0, sid, b"01234").encode()
            p2 = Frame(DATA, FLAG_END, sid, b"6789012345").encode()
            it1 = FrameItem(Frame(DATA, 0, sid, b"01234"), p1)
            it2 = FrameItem(Frame(DATA, FLAG_END, sid, b"6789012345"), p2)
            st.outbox.append(it1)
            st.outbox.append(it2)
            conn._rr.append(sid)
            # Mirror the enqueue-time gauge adjustment in send_data.
            conn.ledger.buffer_adjust(len(p1) + len(p2))

            inflight_packet = Frame(DATA, 0, sid, b"z" * 7).encode()
            inflight = FrameItem(Frame(DATA, 0, sid, b"z" * 7),
                                 inflight_packet)
            st.inflight = inflight

            conn._handle_remote_cancel(Frame(CANCEL, 0, sid, b"\x00"))

            # Per-stream separate books.
            self.assertEqual(st.frames_dropped, 2)
            self.assertEqual(st.bytes_dropped, 15)
            self.assertEqual(st.cancelled_inflight, 1)
            self.assertTrue(st.cancel_event.is_set())
            self.assertIsNotNone(st.remote_cancel_at)
            self.assertNotIn(sid, conn._rr)

            # Global ledger cross-cancel counts.
            self.assertEqual(conn.ledger.cancelled_pending_frames, 2)
            self.assertEqual(conn.ledger.cancelled_pending_bytes, 15)
            self.assertEqual(conn.ledger.cancelled_inflight_frames, 1)
            self.assertEqual(conn.ledger.cancelled_inflight_bytes, 7)

            # Exactly one receipt, on the control lane, targeting the sid.
            self.assertEqual(len(conn._ctrl), 1)
            ack_item = conn._ctrl[0]
            self.assertEqual(ack_item.frame.type, CANCEL_ACK)
            self.assertEqual(ack_item.frame.stream_id, sid)
            self.assertEqual(ack_item.frame.payload,
                             struct.pack("<B", ACK_OK))

            # The application inbox receives the terminal marker.
            marker = st.inbox.get_nowait()
            from rpc_transport.transport import _CANCELLED
            self.assertIs(marker, _CANCELLED)
        finally:
            box.close()

    def test_remote_cancel_unknown_stream_acks_unknown(self):
        with WhiteBoxConnection() as conn:
            conn._handle_remote_cancel(Frame(CANCEL, 0, 999, b"\x00"))
            self.assertEqual(len(conn._ctrl), 1)
            ack = conn._ctrl[0]
            self.assertEqual(ack.frame.type, CANCEL_ACK)
            self.assertEqual(ack.frame.stream_id, 999)
            self.assertEqual(ack.frame.payload,
                             struct.pack("<B", ACK_UNKNOWN))
            self.assertEqual(conn.ledger.frames_unknown_stream, 0)


# ---------------------------------------------------------------------------
# RPC envelope codec
# ---------------------------------------------------------------------------

class TestRpcEnvelope(unittest.TestCase):

    def test_request_envelope_unicode_method_and_binary_body(self):
        for method in ("echo", "回声/stream", "x" * 200):
            body = bytes(range(256)) * 4
            packet = encode_rpc_request(method, body)
            got_method, got_body = decode_rpc_request(packet)
            self.assertEqual(got_method, method)
            self.assertEqual(got_body, body)

    def test_response_envelope_status_and_body(self):
        packet = encode_rpc_response(0, b"ok" * 100)
        status, body = decode_rpc_response(packet)
        self.assertEqual((status, body), (0, b"ok" * 100))
        packet = encode_rpc_response(7, "boom".encode())
        status, body = decode_rpc_response(packet)
        self.assertEqual((status, body), (7, b"boom"))


# ---------------------------------------------------------------------------
# end-to-end over real loopback TCP
# ---------------------------------------------------------------------------

class RpcLoopbackCase(unittest.TestCase):
    """Spin up an RpcServer + RpcClient pair and close both on teardown."""

    def start_rpc(self, conn_kwargs=None, unary=None, streams=None):
        server = RpcServer(port=0, conn_kwargs=dict(conn_kwargs or {}))
        for name, handler in (unary or {}).items():
            server.register_unary(name, handler)
        for name, handler in (streams or {}).items():
            server.register_stream(name, handler)
        server.start()
        client = RpcClient.connect("127.0.0.1", server.port,
                                   **dict(conn_kwargs or {}))
        self.addCleanup(self._close_pair, client, server)
        self.assertTrue(
            wait_until(lambda: len(server.connections) >= 1, timeout=5),
            "server never accepted the client connection")
        return server, client

    @staticmethod
    def _close_pair(client, server):
        try:
            client.close()
        except Exception:
            pass
        try:
            server.close()
        except Exception:
            pass

    def drain_stream(self, client_stream, count, size, timeout=15.0):
        """Read ``count`` patterned chunks and validate seq/payload."""
        data = client_stream.read_all(timeout=timeout)
        self.assertEqual(len(data), count * size)
        for i in range(count):
            chunk = data[i * size:(i + 1) * size]
            seq, rest = parse_chunk(chunk)
            self.assertEqual(seq, i)
            self.assertEqual(rest, bytes([(i * 7 + 3) & 0xFF]) * (size - 4))
        return data


class TestRpcEndToEnd(RpcLoopbackCase):

    def test_unary_echo_and_handler_error_maps_to_rpc_error(self):
        def echo(req):
            return req[::-1]

        def boom(_req):
            raise ValueError("kaboom")

        _srv, cli = self.start_rpc(unary={"echo": echo, "boom": boom})
        body = bytes((i * 7) & 0xFF for i in range(5000))
        self.assertEqual(cli.call("echo", body, timeout=5), body[::-1])
        with self.assertRaises(RpcError) as caught:
            cli.call("boom", b"x", timeout=5)
        self.assertIn("ValueError", str(caught.exception))
        self.assertIn("kaboom", str(caught.exception))

    def test_unknown_method_returns_error_response(self):
        _srv, cli = self.start_rpc(unary={"echo": lambda r: r})
        with self.assertRaises(RpcError) as caught:
            cli.call("does-not-exist", b"", timeout=5)
        self.assertIn("unknown method", str(caught.exception))

    def test_ordered_stream_chunks_with_end(self):
        n, chunk_size = 40, 2048

        def handler(_body, stream):
            for i in range(n):
                stream.send(patterned_chunk(i, chunk_size))
            stream.end()

        _srv, cli = self.start_rpc(streams={"bulk": handler})
        cs = cli.open_stream("bulk", b"")
        self.drain_stream(cs, n, chunk_size)

    def test_stream_handler_exception_becomes_error_frame(self):
        def bad_handler(_body, stream):
            stream.send(b"before-failure")
            raise RuntimeError("stream boom")

        _srv, cli = self.start_rpc(streams={"bad": bad_handler})
        cs = cli.open_stream("bad", b"")
        self.assertEqual(cs.read_chunk(timeout=5), b"before-failure")
        with self.assertRaises(StreamError) as caught:
            cs.read_chunk(timeout=5)
        self.assertIn("RuntimeError", str(caught.exception))
        self.assertIn("stream boom", str(caught.exception))

    def test_unary_and_stream_multiplex_on_one_connection(self):
        n, chunk_size = 100, 512

        def bulk_handler(_body, stream):
            for i in range(n):
                stream.send(patterned_chunk(i, chunk_size))
            stream.end()

        _srv, cli = self.start_rpc(
            unary={"echo": lambda req: req},
            streams={"bulk": bulk_handler})
        cs = cli.open_stream("bulk", b"")
        result = {}

        def reader():
            result["data"] = cs.read_all(timeout=15)

        reader_thread = threading.Thread(target=reader, daemon=True)
        reader_thread.start()
        # Interleave unary calls while the stream is flowing on the same conn.
        for i in range(8):
            payload = struct.pack("<I", i) + bytes([i & 0xFF]) * 96
            self.assertEqual(cli.call("echo", payload, timeout=5), payload)
        reader_thread.join(15)
        self.assertFalse(reader_thread.is_alive())
        data = result["data"]
        self.assertEqual(len(data), n * chunk_size)
        for i in range(n):
            chunk = data[i * chunk_size:(i + 1) * chunk_size]
            self.assertEqual(struct.unpack("<I", chunk[:4])[0], i)

    def test_request_body_bytes_parity_between_ledgers(self):
        bodies = [b"a" * 100, b"bb" * 200, b""]

        def echo(req):
            return req

        def ping(_body, stream):
            stream.end()

        server, cli = self.start_rpc(
            unary={"echo": echo}, streams={"ping": ping})
        for body in bodies:
            self.assertEqual(cli.call("echo", body, timeout=5), body)
        cs = cli.open_stream("ping", b"1234567")
        self.assertIsNone(cs.read_chunk(timeout=5))

        expected = sum(len(b) for b in bodies) + 7  # 500 + 7
        self.assertEqual(cli.conn.ledger.request_bytes_written, expected)
        self.assertEqual(server.connections[0].ledger.request_bytes_read,
                         expected)

    def test_clean_close_terminates_reader_and_writer_threads(self):
        server, cli = self.start_rpc(unary={"echo": lambda r: r})
        cli.call("echo", b"hi", timeout=5)
        client_conn = cli.conn
        server_conn = server.connections[0]
        cli.close()
        server.close()
        self.assertFalse(client_conn._reader_thread.is_alive())
        self.assertFalse(client_conn._writer_thread.is_alive())
        self.assertFalse(server_conn._reader_thread.is_alive())
        self.assertFalse(server_conn._writer_thread.is_alive())


# ---------------------------------------------------------------------------
# flow control
# ---------------------------------------------------------------------------

class TestFlowControl(RpcLoopbackCase):

    def test_credit_window_bounds_enqueue_then_wu_recovers(self):
        window = 4096
        chunk_size = 1024
        n = 20
        holder = {}

        def handler(_body, stream):
            holder["stream"] = stream
            for i in range(n):
                stream.send(patterned_chunk(i, chunk_size))
            stream.end()

        server, cli = self.start_rpc(
            conn_kwargs={"initial_window": window},
            streams={"bulk": handler})
        cs = cli.open_stream("bulk", b"")
        self.assertTrue(wait_until(lambda: "stream" in holder, 5))
        server_st = holder["stream"].stream
        sconn = server.connections[0]
        self.assertIs(sconn.stream(cs.sid), server_st)

        # The application never reads: after exactly one window the handler
        # must be blocked in the credit wait and no more frames enqueued.
        exhausted = wait_until(
            lambda: server_st.stats()["send_credit"] == 0
            and server_st.stats()["frames_enqueued"] == window // chunk_size,
            timeout=5)
        self.assertTrue(exhausted, server_st.stats())
        time.sleep(0.2)
        self.assertEqual(server_st.stats()["frames_enqueued"],
                         window // chunk_size)

        # Draining through the public API consumes bytes and grants credit.
        self.drain_stream(cs, n, chunk_size, timeout=15)

        self.assertTrue(
            wait_until(lambda: server_st.stats()["frames_written"] == n + 1,
                       timeout=5),
            server_st.stats())
        stats = server_st.stats()
        self.assertEqual(stats["frames_enqueued"], n + 1)
        self.assertEqual(stats["frames_dropped"], 0)
        self.assertGreaterEqual(stats["window_updates"], 1)


# ---------------------------------------------------------------------------
# reader-gate stop / resume
# ---------------------------------------------------------------------------

class TestReadGateEndToEnd(RpcLoopbackCase):

    def test_pause_before_open_then_resume_delivers_all(self):
        n, chunk_size = 16, 2048

        def handler(_body, stream):
            for i in range(n):
                stream.send(patterned_chunk(i, chunk_size))
            stream.end()

        _server, cli = self.start_rpc(
            conn_kwargs={"initial_window": 16 * 1024},
            streams={"gated": handler})
        cconn = cli.conn
        cconn.pause_reads()  # before the request is even sent
        cs = cli.open_stream("gated", b"")

        seqs = []
        errors = []
        finished = threading.Event()

        def collector():
            while not finished.is_set():
                try:
                    chunk = cs.read_chunk(timeout=0.25)
                except TimeoutError:
                    continue
                except BaseException as exc:  # pragma: no cover - test fails
                    errors.append(exc)
                    finished.set()
                    return
                if chunk is None:
                    finished.set()
                    return
                seqs.append(struct.unpack("<I", chunk[:4])[0])

        thread = threading.Thread(target=collector, daemon=True)
        thread.start()
        time.sleep(0.5)
        # The gate is checked at frame boundaries: at most one frame could
        # have been dispatched before the reader parked.
        self.assertLess(len(seqs), n,
                        f"gate did not stop dispatch, got {len(seqs)}")

        cconn.resume_reads()
        self.assertTrue(finished.wait(10), "collector did not finish")
        thread.join(2)
        self.assertEqual(errors, [])
        self.assertEqual(seqs, list(range(n)))
        self.assertIsNotNone(cconn.read_resumed_at)


# ---------------------------------------------------------------------------
# cancellation integration
# ---------------------------------------------------------------------------

class TestCancellationIntegration(RpcLoopbackCase):

    def test_cancel_unblocks_credit_wait_and_surfaces_cancelled(self):
        window = 4096
        chunk_size = 1024
        n = 30
        holder = {}

        def handler(_body, stream):
            holder["server_stream"] = stream
            try:
                for i in range(n):
                    stream.send(patterned_chunk(i, chunk_size))
                stream.end()
            except StreamCancelled:
                holder["stopped"] = True
                raise

        _server, cli = self.start_rpc(
            conn_kwargs={"initial_window": window},
            streams={"bulk": handler})
        cs = cli.open_stream("bulk", b"")
        self.assertTrue(wait_until(lambda: "server_stream" in holder, 5))
        server_st = holder["server_stream"].stream

        self.assertTrue(
            wait_until(lambda: server_st.stats()["send_credit"] == 0, 5),
            server_st.stats())
        time.sleep(0.1)
        self.assertEqual(server_st.stats()["frames_enqueued"],
                         window // chunk_size)

        # No application reads: cancel crosses the stalled credit wait.
        cs.cancel()
        self.assertTrue(cs.wait_ack(5), "CANCEL_ACK not received")
        self.assertEqual(cs.stream.ack_status, ACK_OK)
        self.assertTrue(
            wait_until(lambda: holder.get("stopped") is True, 5),
            "server handler was not released by cancellation")

        with self.assertRaises(StreamCancelled):
            cs.read_chunk(timeout=3)

        stats = server_st.stats()
        self.assertEqual(stats["frames_enqueued"],
                         stats["frames_written"] + stats["frames_dropped"])
        self.assertGreaterEqual(
            cli.conn.ledger.discarded_at_ack_frames, 1)

    def test_deep_pending_cancel_with_surviving_sibling_lane(self):
        """Mirror of verify_scenario S2, shrunk for the unit suite.

        Large credit window + small socket buffers + a paused client reader
        make the cancelled lane deterministically accumulate queued frames,
        so the pending-drop / inflight-cross accounting is exercised over
        a real TCP socket with genuine partial writes.
        """
        sock_buf = 16 * 1024
        n = 24
        chunk_size = 4096
        conn_kw = dict(initial_window=128 * 1024, max_payload=32 * 1024,
                       socket_sndbuf=sock_buf, socket_rcvbuf=sock_buf)
        holders = {}

        def make_handler(tag):
            def handler(_body, stream):
                holders[tag] = stream
                for i in range(n):
                    if stream.cancelled:
                        return
                    try:
                        stream.send(patterned_chunk(i, chunk_size))
                    except StreamCancelled:
                        return
                stream.end()
            return handler

        server, cli = self.start_rpc(
            conn_kwargs=conn_kw,
            streams={"laneA": make_handler("A"), "laneB": make_handler("B")})
        cconn = cli.conn
        sconn = server.connections[0]

        cconn.pause_reads()
        a = cli.open_stream("laneA", b"A")
        b = cli.open_stream("laneB", b"B")

        a_errors = []
        a_finished = threading.Event()

        def collect_a():
            while not a_finished.is_set():
                try:
                    chunk = a.read_chunk(timeout=0.25)
                except TimeoutError:
                    continue
                except BaseException as exc:
                    a_errors.append(exc)
                    a_finished.set()
                    return
                if chunk is None:
                    a_finished.set()
                    return

        b_seqs = []
        b_finished = threading.Event()

        def collect_b():
            while not b_finished.is_set():
                try:
                    chunk = b.read_chunk(timeout=0.25)
                except TimeoutError:
                    continue
                except BaseException:
                    b_finished.set()
                    return
                if chunk is None:
                    b_finished.set()
                    return
                b_seqs.append(struct.unpack("<I", chunk[:4])[0])

        threading.Thread(target=collect_a, daemon=True).start()
        threading.Thread(target=collect_b, daemon=True).start()

        self.assertTrue(
            wait_until(
                lambda: holders.get("A") is not None
                and holders["A"].stream.stats()["outbox_frames"] >= 5,
                timeout=5),
            "lane A outbox never accumulated pending frames")
        time.sleep(0.2)

        a.cancel()
        self.assertTrue(
            wait_until(
                lambda: holders["A"].stream.stats()["remote_cancelled"],
                timeout=5),
            "server never processed the CANCEL")
        time.sleep(0.3)  # let the cross-cancel window settle while paused

        cconn.resume_reads()
        self.assertTrue(a.wait_ack(8), "lane A CANCEL_ACK did not arrive")
        self.assertTrue(a_finished.wait(8), "lane A consumer did not terminate")
        self.assertTrue(
            any(isinstance(exc, StreamCancelled) for exc in a_errors),
            f"lane A ended without StreamCancelled: {a_errors!r}")

        # The sibling lane must recover and deliver the whole sequence.
        self.assertTrue(b_finished.wait(15), "lane B did not finish")
        self.assertEqual(b_seqs, list(range(n)))

        # Cross-cancellation conservation on the cancelled lane.
        astats = holders["A"].stream.stats()
        self.assertEqual(astats["frames_enqueued"],
                         astats["frames_written"] + astats["frames_dropped"],
                         astats)
        self.assertGreaterEqual(
            astats["frames_dropped"] + astats["cancelled_inflight"], 1,
            astats)
        self.assertGreaterEqual(
            sconn.ledger.cancelled_pending_frames
            + sconn.ledger.cancelled_inflight_frames, 1)

        # Sibling lane: every chunk plus its END was enqueued/written,
        # nothing dropped.  The client observing END does not by itself
        # order against the server writer's post-write bookkeeping
        # (frames_written is bumped just after write_all returns), so wait
        # for the writer's counters to settle.
        self.assertTrue(
            wait_until(
                lambda: holders["B"].stream.stats()["frames_written"]
                == n + 1,
                timeout=5),
            holders["B"].stream.stats())
        bstats = holders["B"].stream.stats()
        self.assertEqual(bstats["frames_enqueued"], n + 1)
        self.assertEqual(bstats["frames_dropped"], 0)
        self.assertEqual(bstats["frames_written"], n + 1)

        # The real socket path really saw short writes at least once.
        self.assertGreaterEqual(sconn.ledger.partial_write_events, 1)
        self.assertGreater(sconn.ledger.partial_write_bytes, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
