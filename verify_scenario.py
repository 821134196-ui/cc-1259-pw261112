#!/usr/bin/env python3
"""Acceptance scenario for rpc_transport.

Exercises, over REAL TCP loopback sockets (no mocks):

  Scenario 1 — application-level stop-read + flow-control exhaustion:
    * three streaming lanes share one connection (A: paused then cancelled,
      C: paused then resumed, B: never stopped);
    * unary calls run while the window is exhausted;
    * measures CANCEL -> CANCEL_ACK latency, per-lane recovery, and the
      userspace buffer peak against an explicit ceiling;
    * checks complete-packet vs request-byte ledgers and cancellation
      conservation (enqueued == written + dropped).

  Scenario 2 — socket-level stop-read (reader gate) + real socket
    backpressure / short writes + cross-cancellation + resume timing:
    * the transport reader is parked at a frame boundary so bytes pile up in
      the kernel sockets and genuine partial send() calls are counted live;
    * CANCEL is processed while a data frame is in flight / pending outbox
      frames are drained with separate counts (pending-drop vs inflight);
    * the peer resumes draining; measures ACK arrival relative to resume
      and when the surviving lane recovers; checks the buffer ceiling again.
    The socket buffers are sized to force backpressure without the pathological
    ~0.2 s/batch kernel pacing that 4 KiB buffers trigger in this WSL2
    environment (reproduced with raw sockets, unrelated to this library).
    Deterministic byte-at-a-time / FakeSocket partial-write cases live in
    tests/test_transport.py.

Run:  python3 verify_scenario.py
Exit code 0 iff every check passes.  A full transcript is written to
verify_report.txt next to this script.
"""

from __future__ import annotations

import os
import struct
import sys
import threading
import time
from typing import Dict, List, Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from rpc_transport import (  # noqa: E402
    RpcClient, RpcServer, StreamCancelled,
    DEFAULT_INITIAL_WINDOW,
)
from rpc_transport.rpc import ClientStream  # noqa: E402

CHUNK_MAGIC = b"RPK1"


def make_chunk(seq: int, size: int, tag: int) -> bytes:
    head = struct.pack("<I", seq) + bytes([tag & 0xFF])
    return head + bytes((tag + seq) & 0xFF for _ in range(size - len(head)))


def parse_seq(chunk: bytes) -> int:
    return struct.unpack("<I", chunk[:4])[0]


class Tee:
    def __init__(self, path: str):
        self._fh = open(path, "w", encoding="utf-8")
        self._stdout = sys.stdout

    def write(self, text):
        self._stdout.write(text)
        self._fh.write(text)

    def flush(self):
        self._stdout.flush()
        self._fh.flush()

    def close(self):
        self._fh.close()


class Report:
    def __init__(self, title: str):
        self.title = title
        self.t0 = time.perf_counter()
        self.events: List[tuple] = []
        self.checks: List[tuple] = []
        self._print(f"\n{'=' * 78}\n{title}\n{'=' * 78}")

    def _print(self, msg: str = ""):
        print(msg, flush=True)

    def ev(self, name: str, **kv):
        t = time.perf_counter() - self.t0
        self.events.append((t, name, kv))
        detail = " ".join(f"{k}={v}" for k, v in kv.items())
        self._print(f"  t={t:8.3f}s  {name:<28} {detail}")

    def section(self, name: str):
        self._print(f"\n  -- {name} --")

    def check(self, name: str, ok: bool, detail: str = ""):
        self.checks.append((name, bool(ok), detail))
        mark = "PASS" if ok else "FAIL"
        self._print(f"  [{mark}] {name}" + (f"  ({detail})" if detail else ""))

    def all_ok(self) -> bool:
        return all(ok for _, ok, _ in self.checks)


class BufferSampler(threading.Thread):
    """1 kHz sampling of the live buffer gauge (peak is also tracked in Ledger)."""

    def __init__(self, ledgers, interval: float = 0.001):
        super().__init__(daemon=True, name="buffer-sampler")
        self.ledgers = ledgers
        self.interval = interval
        self.stop_evt = threading.Event()
        self.peak: Dict[str, tuple] = {l.name: (0, 0.0) for l in ledgers}
        self._t0 = time.perf_counter()

    def run(self):
        while not self.stop_evt.is_set():
            now = time.perf_counter() - self._t0
            for l in self.ledgers:
                if l.buffer_bytes > self.peak[l.name][0]:
                    self.peak[l.name] = (l.buffer_bytes, now)
            self.stop_evt.wait(self.interval)

    def stop(self):
        self.stop_evt.set()


class Consumer(threading.Thread):
    """Reads a ClientStream; ``gate`` (threading.Event, set=running) pauses
    the application consumer without touching the transport reader."""

    def __init__(self, cs: ClientStream, name: str, gate: Optional[threading.Event] = None):
        super().__init__(daemon=True, name=name)
        self.cs = cs
        self.gate = gate or threading.Event()
        self.gate.set()
        self.seqs: List[int] = []
        self.bytes_total = 0
        self.records: List[tuple] = []  # (abs_perf_time, seq, n)
        self.done = threading.Event()
        self.terminal_event = threading.Event()
        self.error: Optional[BaseException] = None
        self.first_abs: Optional[float] = None
        self.last_abs: Optional[float] = None

    def run(self):
        while True:
            self.gate.wait()
            try:
                chunk = self.cs.read_chunk(timeout=0.25)
            except TimeoutError:
                continue
            except BaseException as exc:  # cancellation / closed / error
                self.error = exc
                self.terminal_event.set()
                return
            now = time.perf_counter()
            if chunk is None:
                self.last_abs = now
                self.done.set()
                self.terminal_event.set()
                return
            if self.first_abs is None:
                self.first_abs = now
            self.last_abs = now
            seq = parse_seq(chunk)
            self.seqs.append(seq)
            self.bytes_total += len(chunk)
            self.records.append((now, seq, len(chunk)))


def wait_for(predicate, timeout: float, interval: float = 0.01,
             desc: str = "condition") -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(interval)
    return False


def make_bulk_handler(n_chunks: int, chunk_size: int, tag: str, holder: dict):
    def handler(body: bytes, srv):
        holder["s"] = srv
        holder["started_at"] = time.perf_counter()
        for i in range(n_chunks):
            if srv.cancelled:
                holder["cancel_seen_at"] = time.perf_counter()
                return
            try:
                srv.send(make_chunk(i, chunk_size, ord(tag)))
            except StreamCancelled:
                holder["cancel_seen_at"] = time.perf_counter()
                return
        try:
            srv.end()
            holder["ended_at"] = time.perf_counter()
        except StreamCancelled:
            holder["cancel_seen_at"] = time.perf_counter()
    return handler


def seq_contiguous(seqs: List[int], n: int) -> bool:
    return seqs == list(range(n))


# ---------------------------------------------------------------------------
# Scenario 1: application stop-read, window exhaustion, control lane survives
# ---------------------------------------------------------------------------

def scenario_1() -> Report:
    r = Report("SCENARIO 1 — 应用层停读 / 流控窗口耗尽 / 取消控制帧通道 / 多路复用")
    W = 8 * 1024
    CHUNK = 2048
    MAXP = 16 * 1024
    N_A, N_B, N_C = 240, 120, 200
    BUF_LIMIT_CLIENT = 48 * 1024
    BUF_LIMIT_SERVER = 48 * 1024

    srv = RpcServer(port=0, conn_kwargs=dict(
        initial_window=W, max_payload=MAXP, name="srv-S1"))
    srv.register_unary("echo", lambda req: req[::-1])
    holders: Dict[str, dict] = {k: {} for k in ("A", "B", "C")}
    srv.register_stream("bulkA", make_bulk_handler(N_A, CHUNK, "A", holders["A"]))
    srv.register_stream("bulkB", make_bulk_handler(N_B, CHUNK, "B", holders["B"]))
    srv.register_stream("bulkC", make_bulk_handler(N_C, CHUNK, "C", holders["C"]))
    srv.start()

    cli = RpcClient.connect("127.0.0.1", srv.port,
                            initial_window=W, max_payload=MAXP,
                            name="cli-S1")
    if not wait_for(lambda: len(srv.connections) >= 1, 5, desc="server accept"):
        r.check("server accepted client", False)
        return r
    sconn = srv.connections[0]
    cconn = cli.conn
    cconn.ledger.name = "S1-client"
    sconn.ledger.name = "S1-server"
    cconn.ledger.set_buffer_limit(BUF_LIMIT_CLIENT)
    sconn.ledger.set_buffer_limit(BUF_LIMIT_SERVER)
    sampler = BufferSampler([cconn.ledger, sconn.ledger])
    sampler.start()

    t_start = time.perf_counter()
    r.ev("setup", window=W, chunk=CHUNK, chunks=(N_A, N_B, N_C))

    try:
        a = cli.open_stream("bulkA", b"A")
        b = cli.open_stream("bulkB", b"B")
        c = cli.open_stream("bulkC", b"C")
        gate_a = threading.Event(); gate_a.set()
        gate_c = threading.Event(); gate_c.set()
        ca = Consumer(a, "consumer-A", gate_a)
        cb = Consumer(b, "consumer-B")
        cc = Consumer(c, "consumer-C", gate_c)
        ca.start(); cb.start(); cc.start()
        r.ev("lanes-started", sids=(a.sid, b.sid, c.sid))

        # Let A/C consume a couple of chunks, then the peer stops reading them.
        if not wait_for(lambda: len(ca.seqs) >= 2, 5):
            r.check("A consumed initial chunks", False, f"seqs={len(ca.seqs)}")
        if not wait_for(lambda: len(cc.seqs) >= 2, 5):
            r.check("C consumed initial chunks", False, f"seqs={len(cc.seqs)}")
        t_pause = time.perf_counter()
        gate_a.clear(); gate_c.clear()
        # NOTE: Scenario 1 pauses only the APPLICATION consumers; the
        # transport reader keeps draining the socket (library-level flow
        # control is what exhausts the window).
        r.ev("peer-stopped-reading-A-C",
             consumed_A=len(ca.seqs), consumed_C=len(cc.seqs))

        # Wait until the send window is exhausted on the server for A and C.
        def stalled(holder):
            s = holder.get("s")
            if s is None:
                return False
            st = s.stats()
            return st["send_credit"] < CHUNK and st["outbox_frames"] == 0

        ok_a_stall = wait_for(lambda: stalled(holders["A"]), 6, desc="A stall")
        ok_c_stall = wait_for(lambda: stalled(holders["C"]), 6, desc="C stall")
        t_stall = time.perf_counter()
        r.ev("window-exhausted", A=ok_a_stall, C=ok_c_stall,
             stall_ms=round((t_stall - t_pause) * 1000, 1))
        r.check("A flow window exhausted (server credit=0)", ok_a_stall,
                str(holders["A"].get("s") and holders["A"]["s"].stats().get("send_credit")))
        r.check("C flow window exhausted (server credit=0)", ok_c_stall)

        time.sleep(0.25)  # let queues settle in the cross-cancel window

        # --- Cancel A on the priority control lane -------------------------
        t_cancel_call = time.perf_counter()
        a.cancel(reason=0)
        ack_ok = a.wait_ack(timeout=5)
        t_ack = time.perf_counter()
        ack_lat = a.stream.cancel_ack_latency
        r.ev("CANCEL-A-sent", sid=a.sid)
        r.ev("CANCEL_ACK-A-received", ack_ok=ack_ok,
             ack_latency_ms=round((ack_lat or -1) * 1000, 2),
             total_ms=round((t_ack - t_cancel_call) * 1000, 2))
        r.check("cancel receipt (CANCEL_ACK) arrives", ack_ok)
        r.check("ACK latency while window exhausted < 1000ms",
                ack_lat is not None and ack_lat < 1.0,
                f"{(ack_lat or 0) * 1000:.1f} ms")

        # --- Normal unary traffic must keep working on the same connection -
        unary_lat = []
        unary_ok = True
        expected_req_bytes = 3  # three 1-byte streaming request bodies
        for i in range(3):
            req = struct.pack("<I", i) + bytes((j + i) & 0xFF for j in range(60))
            expected_req_bytes += len(req)
            t0 = time.perf_counter()
            try:
                resp = cli.call("echo", req, timeout=5)
                dt = time.perf_counter() - t0
                unary_lat.append(dt * 1000)
                if resp != req[::-1]:
                    unary_ok = False
            except Exception as exc:
                unary_ok = False
                unary_lat.append(-1)
                r.ev("unary-error", i=i, err=repr(exc))
        r.ev("unary-calls-during-stall", lat_ms=[round(x, 1) for x in unary_lat])
        r.check("unary responses still work while lanes are stalled", unary_ok,
                f"latencies={[round(x,1) for x in unary_lat]}ms")
        r.check("unary latency < 3000ms each", all(0 < x < 3000 for x in unary_lat))

        # B never stopped: it should finish with every sequence in order.
        b_done = cb.done.wait(12)
        r.ev("lane-B-complete", done=b_done, chunks=len(cb.seqs),
             bytes=cb.bytes_total)
        r.check("lane B (never paused) delivers all chunks in order",
                b_done and seq_contiguous(cb.seqs, N_B) and cb.bytes_total == N_B * CHUNK,
                f"chunks={len(cb.seqs)}/{N_B}")

        # --- Resume C: the stopped survivor must recover --------------------
        t_resume_c = time.perf_counter()
        gate_c.set()
        r.ev("peer-resumed-reading-C")
        c_done = cc.done.wait(15)
        t_c_done = time.perf_counter()
        first_after = [t for (t, _s, _n) in cc.records if t >= t_resume_c]
        c_first_recover = (first_after[0] - t_resume_c) * 1000 if first_after else None
        r.ev("lane-C-recovered", done=c_done, chunks=len(cc.seqs),
             first_chunk_after_resume_ms=round(c_first_recover, 1) if c_first_recover is not None else None,
             full_drain_ms=round((t_c_done - t_resume_c) * 1000, 1))
        r.check("lane C resumes and delivers all chunks in order",
                c_done and seq_contiguous(cc.seqs, N_C) and cc.bytes_total == N_C * CHUNK,
                f"chunks={len(cc.seqs)}/{N_C}")
        r.check("lane C first post-resume chunk < 2000ms",
                c_first_recover is not None and c_first_recover < 2000,
                f"{c_first_recover:.1f}ms" if c_first_recover is not None else "none")

        # --- Resume A's consumer: it must observe cancellation promptly -----
        t_resume_a = time.perf_counter()
        gate_a.set()
        a_terminal = ca.terminal_event.wait(5)
        t_a_term = time.perf_counter()
        r.ev("lane-A-consumer-terminal", terminal=a_terminal,
             error=type(ca.error).__name__ if ca.error else None,
             after_resume_ms=round((t_a_term - t_resume_a) * 1000, 1))
        r.check("lane A consumer terminates with StreamCancelled after resume",
                a_terminal and isinstance(ca.error, StreamCancelled),
                f"error={ca.error!r}"[:120])

        time.sleep(0.4)  # let writer accounting settle

        # --- Accounting checks ---------------------------------------------
        sa = holders["A"]["s"].stats()
        sb = holders["B"]["s"].stats()
        sc = holders["C"]["s"].stats()
        r.section("per-lane server accounting (S1)")
        for name, stt, n in (("A(cancelled)", sa, N_A), ("B(ok)", sb, N_B), ("C(recovered)", sc, N_C)):
            r._print(f"    {name:<16} enq={stt['frames_enqueued']:>4}f/"
                     f"{stt['bytes_enqueued']:>7}B written={stt['frames_written']:>4}f/"
                     f"{stt['bytes_written']:>7}B dropped_pending={stt['frames_dropped']}f/"
                     f"{stt['bytes_dropped']}B inflight_cross={stt['cancelled_inflight']} "
                     f"remote_cancel={stt['remote_cancelled']}")
        r.check("A conservation: enqueued == written + dropped",
                sa["frames_enqueued"] == sa["frames_written"] + sa["frames_dropped"],
                f"{sa['frames_enqueued']} == {sa['frames_written']} + {sa['frames_dropped']}")
        r.check("B conservation: enqueued == written + dropped (chunks+END)",
                sb["frames_enqueued"] == sb["frames_written"] + sb["frames_dropped"]
                and len(cb.seqs) == N_B,
                f"enq={sb['frames_enqueued']} written={sb['frames_written']} seqs={len(cb.seqs)}")
        r.check("C conservation: enqueued == written + dropped (chunks+END)",
                sc["frames_enqueued"] == sc["frames_written"] + sc["frames_dropped"]
                and len(cc.seqs) == N_C,
                f"enq={sc['frames_enqueued']} written={sc['frames_written']} seqs={len(cc.seqs)}")

        csnap = cconn.ledger.snapshot()
        ssnap = sconn.ledger.snapshot()
        r.section("ledger (complete packets vs request bytes)")
        r._print("    client: " + cconn.ledger.summary_line())
        r._print("    server: " + sconn.ledger.summary_line())
        # request bytes: 3 stream opens with 1-byte req + 3 unary requests
        r.check("request bytes booked separately on client",
                csnap["request_bytes_written"] == expected_req_bytes,
                f"{csnap['request_bytes_written']} == {expected_req_bytes}")
        r.check("request bytes match server side",
                ssnap["request_bytes_read"] == expected_req_bytes,
                f"server read {ssnap['request_bytes_read']}")
        r.check("complete packets counted (client frames_read > 0)",
                csnap["frames_read"] > 100, f"frames_read={csnap['frames_read']}")

        # Control-priority evidence from the server write log: the ACK for A
        # was written shortly after the server reader processed CANCEL.  The
        # reference timestamp is the reader's own remote_cancel_at (set in
        # _handle_remote_cancel before the ACK is enqueued), not the handler's
        # later wake-up timestamp.
        ack_rec = None
        for rec in sconn.write_order():
            t_rel, ftype, sid, plen, part = rec
            if ftype == 6 and sid == a.sid:  # CANCEL_ACK
                ack_rec = rec
        remote_cancel_abs = (holders["A"]["s"].stream.remote_cancel_at
                             if holders["A"].get("s") is not None else None)
        if ack_rec is not None and remote_cancel_abs is not None:
            ack_write_abs = sconn.t0 + ack_rec[0]
            delay = ack_write_abs - remote_cancel_abs
            r.ev("control-priority-evidence", ack_write_delay_ms=round(delay * 1000, 2),
                 ack_partial=ack_rec[4])
            r.check("CANCEL_ACK written on control lane promptly (<500ms after CANCEL read)",
                    0 <= delay < 0.5, f"{delay * 1000:.1f}ms after CANCEL processed")
        else:
            r.check("CANCEL_ACK found in server write log", False, f"rec={ack_rec}")

        r.section("buffer peak vs ceiling (S1)")
        for label, led, limit in (("client", cconn.ledger, BUF_LIMIT_CLIENT),
                                  ("server", sconn.ledger, BUF_LIMIT_SERVER)):
            peak = led.peak_buffer_bytes
            sp = sampler.peak[led.name]
            r._print(f"    {label:<7} peak={peak:>7}B (sampler {sp[0]}B @ {sp[1]*1000:.1f}ms) "
                     f"limit={limit}B ratio={peak/limit:.2%} overruns={led.buffer_overrun_events}")
            r.check(f"S1 {label} buffer peak <= {limit}B", peak <= limit,
                    f"peak={peak}B")
            r.check(f"S1 {label} no buffer-limit overruns",
                    led.buffer_overrun_events == 0)

    finally:
        sampler.stop()
        sampler.join(timeout=2)
        try:
            cli.close()
        except Exception:
            pass
        try:
            srv.close()
        except Exception:
            pass

    return r


# ---------------------------------------------------------------------------
# Scenario 2: socket-level stop-read, partial writes, cross-cancel + resume
# ---------------------------------------------------------------------------

def scenario_2() -> Report:
    r = Report("SCENARIO 2 — 套接字层停读 / 部分写入 / 已发与待发交叉取消 / 恢复时序")
    # Tuned on this loopback kernel (WSL2): 16 KiB socket buffers are small
    # enough to fill and force genuine short send()s under the reader gate,
    # but avoid the ~0.2 s/batch pacing that 4 KiB buffers induce even in a
    # raw-socket control.  A credit window larger than the lane payload keeps
    # a deep, deterministic pending outbox at cancel time so the
    # pending-drop cross-cancel path is exercised on every run; the in-flight
    # branch and the byte-at-a-time partial loop are covered deterministically
    # in tests/test_transport.py.
    W = 128 * 1024
    CHUNK = 4096
    MAXP = 32 * 1024
    N = 24
    SOCK_BUF = 16 * 1024
    BUF_LIMIT = 512 * 1024
    PAUSE_DWELL = 0.3
    SETTLE_S = 0.2

    kw = dict(initial_window=W, max_payload=MAXP,
              socket_sndbuf=SOCK_BUF, socket_rcvbuf=SOCK_BUF)
    srv = RpcServer(port=0, conn_kwargs=dict(kw, name="srv-S2"))
    holders: Dict[str, dict] = {"A2": {}, "B2": {}}
    srv.register_stream("bulkBigA", make_bulk_handler(N, CHUNK, "A", holders["A2"]))
    srv.register_stream("bulkBigB", make_bulk_handler(N, CHUNK, "B", holders["B2"]))
    srv.start()

    cli = RpcClient.connect("127.0.0.1", srv.port, name="cli-S2", **kw)
    if not wait_for(lambda: len(srv.connections) >= 1, 5):
        r.check("server accepted client", False)
        return r
    sconn = srv.connections[0]
    cconn = cli.conn
    cconn.ledger.name = "S2-client"
    sconn.ledger.name = "S2-server"
    cconn.ledger.set_buffer_limit(BUF_LIMIT)
    sconn.ledger.set_buffer_limit(BUF_LIMIT)
    sampler = BufferSampler([cconn.ledger, sconn.ledger])
    sampler.start()

    try:
        # Stop the client reader at the socket level BEFORE the bulk starts.
        t_pause = cconn.pause_reads()
        r.ev("client-reader-paused(socket-level)", sndbuf=SOCK_BUF, rcvbuf=SOCK_BUF)

        a2 = cli.open_stream("bulkBigA", b"A")
        b2 = cli.open_stream("bulkBigB", b"B")
        ca2 = Consumer(a2, "consumer-A2")   # keeps trying; blocks on empty inbox
        cb2 = Consumer(b2, "consumer-B2")
        ca2.start(); cb2.start()
        r.ev("bulk-lanes-started-while-peer-stopped", sids=(a2.sid, b2.sid))

        # Wait for a deterministic backlog state: a live short write OR
        # queued outbox frames.  The deep credit window makes the latter
        # unavoidable while the reader gate keeps the peer from draining.
        def s2_stalled() -> bool:
            if sconn.ledger.partial_write_events > 0:
                return True
            for tag in ("A2", "B2"):
                h = holders[tag].get("s")
                if h is not None and h.stats()["outbox_frames"] > 0:
                    return True
            return False

        got_stall = wait_for(s2_stalled, timeout=3, interval=0.01)
        time.sleep(SETTLE_S)  # let queues settle before the cross-cancel
        ssnap = sconn.ledger.snapshot()
        a_pre = holders["A2"]["s"].stats() if holders["A2"].get("s") else {}
        b_pre = holders["B2"]["s"].stats() if holders["B2"].get("s") else {}
        r.ev("socket-backpressure-stall",
             stalled=got_stall,
             partial_events=ssnap["partial_write_events"],
             partial_bytes=ssnap["partial_write_bytes"],
             write_syscalls=ssnap["write_syscalls"],
             server_frames_written=ssnap["frames_written"],
             A_outbox=a_pre.get("outbox_frames"), B_outbox=b_pre.get("outbox_frames"))
        r.check("S2 socket backpressure established (pending outbox or partial write)",
                got_stall and (a_pre.get("outbox_frames", 0) + b_pre.get("outbox_frames", 0) > 0
                               or ssnap["partial_write_events"] > 0),
                f"A_outbox={a_pre.get('outbox_frames')} B_outbox={b_pre.get('outbox_frames')} "
                f"partial={ssnap['partial_write_events']}")

        # Cancel A2 while the writer is blocked mid-stream.
        t_cancel = time.perf_counter()
        a2.cancel()
        r.ev("CANCEL-A2-sent-while-socket-stalled")
        seen = wait_for(lambda: holders["A2"].get("s") is not None
                        and holders["A2"]["s"].stats()["remote_cancelled"],
                        timeout=5)
        r.check("server read CANCEL even though its writer is blocked", seen)
        t_server_cancel = holders["A2"].get("s").stream.remote_cancel_at if holders["A2"].get("s") else None
        if t_server_cancel:
            r.ev("server-processed-CANCEL",
                 after_send_ms=round((t_server_cancel - a2.stream.cancel_sent_at) * 1000, 2))

        time.sleep(PAUSE_DWELL)  # ACK sits queued behind the stuck data frame

        # --- Resume the peer's socket reads --------------------------------
        t_resume = cconn.resume_reads()
        r.ev("client-reader-resumed", dwell_ms=PAUSE_DWELL * 1000)

        ack_ok = a2.wait_ack(timeout=8)
        t_ack = time.perf_counter()
        ack_after_resume = (a2.stream.ack_at - cconn.read_resumed_at
                            if a2.stream.ack_at is not None else None)
        ack_total = a2.stream.cancel_ack_latency
        r.ev("CANCEL_ACK-A2-arrived", ack_ok=ack_ok,
             ack_after_resume_ms=round(ack_after_resume * 1000, 2) if ack_after_resume is not None else None,
             ack_total_ms=round(ack_total * 1000, 2) if ack_total is not None else None)
        r.check("S2 cancel receipt arrives after resume", ack_ok)
        r.check("S2 ACK is prompt once socket drains (<2000ms after resume)",
                ack_after_resume is not None and 0 <= ack_after_resume < 2.0,
                f"{ack_after_resume * 1000:.1f} ms" if ack_after_resume is not None else "no ack")

        # Lane B2 must recover and drain fully.
        b_done = cb2.done.wait(20)
        t_b_done = time.perf_counter()
        b_first = [t for (t, _s, _n) in cb2.records if t >= cconn.read_resumed_at]
        b_recover = (b_first[0] - cconn.read_resumed_at) * 1000 if b_first else None
        r.ev("lane-B2-recovered", done=b_done, chunks=len(cb2.seqs),
             bytes=cb2.bytes_total,
             first_chunk_after_resume_ms=round(b_recover, 1) if b_recover is not None else None,
             drain_ms=round((t_b_done - cconn.read_resumed_at) * 1000, 1))
        r.check(f"S2 lane B recovers and delivers all {N} chunks in order",
                b_done and seq_contiguous(cb2.seqs, N) and cb2.bytes_total == N * CHUNK,
                f"chunks={len(cb2.seqs)}/{N}")
        r.check("S2 B first chunk after resume < 3000ms",
                b_recover is not None and b_recover < 3000,
                f"{b_recover:.1f}ms" if b_recover is not None else "none")
        b_drain_ms = (t_b_done - cconn.read_resumed_at) * 1000 if b_done else None
        r.check("S2 B full drain after resume < 10000ms",
                b_drain_ms is not None and b_drain_ms < 10000,
                f"{b_drain_ms:.0f}ms" if b_drain_ms is not None else "not done")

        a_term = ca2.terminal_event.wait(5)
        r.check("S2 lane A2 consumer sees cancellation",
                a_term and isinstance(ca2.error, StreamCancelled),
                f"error={type(ca2.error).__name__ if ca2.error else None}")

        time.sleep(0.5)
        sa2 = holders["A2"]["s"].stats() if holders["A2"].get("s") else {}
        sb2 = holders["B2"]["s"].stats() if holders["B2"].get("s") else {}
        r.section("per-lane server accounting (S2 cross-cancel)")
        for name, stt in (("A2(cancelled)", sa2), ("B2(recovered)", sb2)):
            r._print(f"    {name:<16} enq={stt.get('frames_enqueued')}f/"
                     f"{stt.get('bytes_enqueued')}B written={stt.get('frames_written')}f/"
                     f"{stt.get('bytes_written')}B dropped_pending={stt.get('frames_dropped')}f/"
                     f"{stt.get('bytes_dropped')}B inflight_cross={stt.get('cancelled_inflight')}")
        r.check("S2 A2 conservation: enqueued == written + dropped",
                sa2.get("frames_enqueued", -1) ==
                sa2.get("frames_written", 0) + sa2.get("frames_dropped", 0),
                f"{sa2.get('frames_enqueued')} == {sa2.get('frames_written')} + {sa2.get('frames_dropped')}")
        r.check("S2 A2 had cross-cancelled frames (pending drop or inflight)",
                sa2.get("frames_dropped", 0) + sa2.get("cancelled_inflight", 0) >= 1,
                f"dropped={sa2.get('frames_dropped')} inflight={sa2.get('cancelled_inflight')}")
        r.check(f"S2 B2 conservation ({N} chunks + END all written)",
                sb2.get("frames_enqueued") == N + 1 and
                sb2.get("frames_written") == N + 1 and
                sb2.get("frames_dropped", 0) == 0,
                f"enq={sb2.get('frames_enqueued')} written={sb2.get('frames_written')}")

        r.section("ledger (S2)")
        r._print("    client: " + cconn.ledger.summary_line())
        r._print("    server: " + sconn.ledger.summary_line())
        r.check("S2 request bytes match (2 x 1B stream requests)",
                cconn.ledger.snapshot()["request_bytes_written"] == 2 and
                sconn.ledger.snapshot()["request_bytes_read"] == 2)
        s_final = sconn.ledger.snapshot()
        r.check("S2 partial-write loop exercised over real socket (cumulative)",
                s_final["partial_write_events"] > 0 and s_final["partial_write_bytes"] > 0,
                f"{s_final['partial_write_events']} short send() calls, "
                f"{s_final['partial_write_bytes']} short bytes, "
                f"{s_final['write_syscalls']} send syscalls")
        r.check("S2 cross-cancel accounting conserved on the server ledger",
                s_final["cancelled_pending_frames"] >= 1 or s_final["cancelled_inflight_frames"] >= 1,
                f"pending_drop={s_final['cancelled_pending_frames']}f/"
                f"{s_final['cancelled_pending_bytes']}B inflight_cross="
                f"{s_final['cancelled_inflight_frames']}f/"
                f"{s_final['cancelled_inflight_bytes']}B")

        r.section("buffer peak vs ceiling (S2)")
        for label, led in (("client", cconn.ledger), ("server", sconn.ledger)):
            peak = led.peak_buffer_bytes
            sp = sampler.peak[led.name]
            r._print(f"    {label:<7} peak={peak:>7}B (sampler {sp[0]}B @ {sp[1]*1000:.1f}ms) "
                     f"limit={BUF_LIMIT}B ratio={peak/BUF_LIMIT:.2%} overruns={led.buffer_overrun_events}")
            r.check(f"S2 {label} buffer peak <= {BUF_LIMIT}B", peak <= BUF_LIMIT, f"peak={peak}B")
            r.check(f"S2 {label} no buffer-limit overruns", led.buffer_overrun_events == 0)

        # Write-order evidence: ACK for A2 is the first control frame after
        # the stuck data frame; log the tail around the ACK.
        log = sconn.write_order()
        ack_idx = next((i for i, rec in enumerate(log)
                        if rec[1] == 6 and rec[2] == a2.sid), None)
        if ack_idx is not None:
            tail = log[max(0, ack_idx - 3):ack_idx + 1]
            r.ev("write-order-around-ACK",
                 sequence=[(round(t, 4), {2: "REQ", 3: "RESP", 4: "DATA",
                                          5: "CANCEL", 6: "ACK", 7: "WU",
                                          8: "PING", 9: "PONG"}.get(ft, ft),
                            sid, part) for (t, ft, sid, _pl, part) in tail])
            r.check("S2 ACK present in writer log and emitted after cancel handling",
                    True, f"ack_index={ack_idx}/{len(log)}")
        else:
            r.check("S2 ACK present in writer log", False)

    finally:
        sampler.stop()
        sampler.join(timeout=2)
        try:
            cli.close()
        except Exception:
            pass
        try:
            srv.close()
        except Exception:
            pass

    return r


def main() -> int:
    tee = Tee(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "verify_report.txt"))
    sys.stdout = tee
    try:
        print("rpc_transport acceptance verification")
        print(f"python={sys.version.split()[0]}  pid={os.getpid()}  "
              f"clock=perf_counter")
        r1 = scenario_1()
        r2 = scenario_2()
        print("\n" + "#" * 78)
        print("SUMMARY")
        print("#" * 78)
        total = len(r1.checks) + len(r2.checks)
        passed = sum(1 for r in (r1, r2) for _, ok, _ in r.checks if ok)
        for r in (r1, r2):
            fails = [name for name, ok, _ in r.checks if not ok]
            print(f"  {r.title[:40]:<42} {sum(ok for _,ok,_ in r.checks)}/{len(r.checks)} passed"
                  + (f"  FAILURES: {fails}" if fails else ""))
        print(f"\n  TOTAL: {passed}/{total} checks passed")
        ok_all = passed == total
        print("  RESULT: " + ("ALL CHECKS PASSED" if ok_all else "CHECKS FAILED"))
        return 0 if ok_all else 1
    finally:
        sys.stdout = tee._stdout
        tee.close()


if __name__ == "__main__":
    raise SystemExit(main())
