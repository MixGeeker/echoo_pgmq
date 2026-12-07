#!/usr/bin/env python3
"""High-throughput end-to-end AMQP 1.0 benchmark for echoo_pgmq (100x comparison harness).

Runs strictly identical durability, TLS, SASL EXTERNAL, manual SECOND settlement,
full-byte payload verification, exact BitSet ID reconciliation, and zero-backlog
drain assertions across both unmodified HEAD and optimized builds.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import platform
import queue
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import zlib

import psutil
import psycopg

REPO = Path(__file__).resolve().parents[1]
WORKER_JS = Path(__file__).resolve().parent / "throughput_rhea_worker.js"
sys.path.insert(0, str(REPO / "scripts"))
from make_test_certs import generate as generate_certs


SCENARIOS = {
    "S1-1KiB-8P8C": {
        "mode": "steady",
        "queues": 1,
        "producers": 8,
        "consumers": 8,
        "payload_bytes": 1024,
        "description": "Single queue, 8P x 8C, 1KiB payload, pipelined window",
    },
    "S2-64B-8P8C": {
        "mode": "steady",
        "queues": 1,
        "producers": 8,
        "consumers": 8,
        "payload_bytes": 64,
        "description": "Single queue, 8P x 8C, 64B payload, engine throughput ceiling",
    },
    "S3-1KiB-1P1C": {
        "mode": "steady",
        "queues": 1,
        "producers": 1,
        "consumers": 1,
        "payload_bytes": 1024,
        "description": "Single queue, 1P x 1C, 1KiB payload, single-connection pipeline",
    },
    "S4-1KiB-8Q-Multi": {
        "mode": "steady",
        "queues": 8,
        "producers": 8,
        "consumers": 8,
        "payload_bytes": 1024,
        "description": "8 queues x (1P + 1C), 1KiB payload, multi-queue lock scalability",
    },
    "S5-Backlog-Drain": {
        "mode": "backlog",
        "queues": 1,
        "producers": 8,
        "consumers": 8,
        "payload_bytes": 1024,
        "description": "Preload N x 1KiB durable messages, then drain with 8C x window",
    },
}


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def pg_quote(value) -> str:
    return "'" + str(value).replace("\\", "/").replace("'", "''") + "'"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def run_cmd(cmd, **kwargs):
    return subprocess.run([str(c) for c in cmd], check=True, **kwargs)


def percentile_ms(samples_us: list[float], p: float) -> float | None:
    if not samples_us:
        return None
    idx = min(len(samples_us) - 1, int((len(samples_us) - 1) * p))
    return round(samples_us[idx] / 1000.0, 4)


def merge_latency(summaries: list[dict]) -> dict:
    total_count = sum(s["count"] for s in summaries)
    total_sum = sum(s["sum_us"] for s in summaries)
    mins = [s["min_us"] for s in summaries if s["min_us"] is not None]
    maxs = [s["max_us"] for s in summaries if s["max_us"] is not None]
    merged: list[float] = []
    for s in summaries:
        merged.extend(s["samples_us"])
    merged.sort()
    return {
        "count": total_count,
        "sample_count": len(merged),
        "mean_ms": round((total_sum / total_count) / 1000.0, 4) if total_count else None,
        "min_ms": round(min(mins) / 1000.0, 4) if mins else None,
        "p50_ms": percentile_ms(merged, 0.50),
        "p95_ms": percentile_ms(merged, 0.95),
        "p99_ms": percentile_ms(merged, 0.99),
        "max_ms": round(max(maxs) / 1000.0, 4) if maxs else None,
    }


def decode_bitset(b64_str: str) -> bytes:
    if not b64_str:
        return b""
    return zlib.decompress(base64.b64decode(b64_str))


def popcount_bytes(buf: bytes) -> int:
    return sum(b.bit_count() for b in buf)


def trim_trailing_zeros(buf: bytearray | bytes) -> bytes:
    end = len(buf)
    while end > 0 and buf[end - 1] == 0:
        end -= 1
    return bytes(buf[:end])


def reconcile_bitsets(prod_done: list[dict], cons_done: list[dict]) -> dict:
    total_attempted = sum(p["attempted"] for p in prod_done)
    total_accepted = sum(p["accepted"] for p in prod_done)
    total_rejected = sum(p["rejected"] for p in prod_done)
    total_corrupt = sum(c["corrupt_count"] for c in cons_done)
    intra_consumer_dups = sum(c["duplicate_received"] for c in cons_done)
    cross_consumer_dups = 0
    missing_count = 0
    unexpected_count = 0

    if total_rejected != 0:
        raise RuntimeError(f"publish rejections detected: {total_rejected}")
    if total_attempted != total_accepted:
        raise RuntimeError(f"attempted ({total_attempted}) != accepted ({total_accepted})")
    if total_corrupt != 0:
        raise RuntimeError(f"payload corruptions detected: {total_corrupt}")

    prod_by_idx = {p["index"]: p for p in prod_done}
    seen_prod_keys: set[int] = set(prod_by_idx.keys())
    for c in cons_done:
        for k in c["settled_bitmaps_b64"].keys():
            seen_prod_keys.add(int(k))

    for pidx in sorted(seen_prod_keys):
        p = prod_by_idx.get(pidx)
        acc_raw = trim_trailing_zeros(decode_bitset(p["accepted_bitmap_b64"])) if p else b""
        if p and popcount_bytes(acc_raw) != p["accepted"]:
            raise RuntimeError(
                f"producer {pidx} accepted bitmap popcount {popcount_bytes(acc_raw)} != {p['accepted']}"
            )

        max_len = len(acc_raw)
        cons_chunks = []
        for c in cons_done:
            raw = trim_trailing_zeros(decode_bitset(c["settled_bitmaps_b64"].get(str(pidx), "")))
            if raw:
                cons_chunks.append(raw)
                if len(raw) > max_len:
                    max_len = len(raw)

        union = bytearray(max_len)
        sum_individual_bits = 0
        for raw in cons_chunks:
            sum_individual_bits += popcount_bytes(raw)
            for i, b in enumerate(raw):
                union[i] |= b

        union_trimmed = trim_trailing_zeros(union)
        union_bits = popcount_bytes(union_trimmed)
        cross_consumer_dups += sum_individual_bits - union_bits

        acc_padded = acc_raw.ljust(max_len, b"\x00")
        uni_padded = union_trimmed.ljust(max_len, b"\x00")
        for a_byte, u_byte in zip(acc_padded, uni_padded):
            missing_count += (a_byte & ~u_byte).bit_count()
            unexpected_count += (u_byte & ~a_byte).bit_count()

    if missing_count != 0 or unexpected_count != 0:
        raise RuntimeError(
            f"BitSet ID reconciliation failed: missing={missing_count}, unexpected={unexpected_count}"
        )

    return {
        "attempted": total_attempted,
        "accepted": total_accepted,
        "rejected": total_rejected,
        "settled_unique": total_accepted - missing_count,
        "missing": missing_count,
        "unexpected": unexpected_count,
        "corrupt": total_corrupt,
        "intra_consumer_duplicates": intra_consumer_dups,
        "cross_consumer_duplicates": cross_consumer_dups,
    }


class WorkerHandle:
    def __init__(self, role: str, index: int, queue_name: str, proc: subprocess.Popen, event_q: queue.Queue):
        self.role = role
        self.index = index
        self.queue_name = queue_name
        self.proc = proc
        self.stderr_lines: list[str] = []
        self.ready = False
        self.done_payload: dict | None = None
        self.settled_unique = 0

        self._stdout_thread = threading.Thread(
            target=self._read_stdout, args=(event_q,), daemon=True
        )
        self._stderr_thread = threading.Thread(target=self._read_stderr, daemon=True)
        self._stdout_thread.start()
        self._stderr_thread.start()

    def _read_stdout(self, event_q: queue.Queue):
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            s = line.strip()
            if not s:
                continue
            try:
                msg = json.loads(s)
            except json.JSONDecodeError:
                msg = {"event": "malformed", "raw": s}
            event_q.put((self, msg))
        event_q.put((self, {"event": "eof"}))

    def _read_stderr(self):
        assert self.proc.stderr is not None
        for line in self.proc.stderr:
            self.stderr_lines.append(line.rstrip())

    def send_cmd(self, payload: dict):
        assert self.proc.stdin is not None
        if self.proc.poll() is None:
            try:
                self.proc.stdin.write(json.dumps(payload) + "\n")
                self.proc.stdin.flush()
            except BrokenPipeError:
                pass

    def close_and_join(self, timeout: float = 10.0):
        try:
            if self.proc.stdin:
                self.proc.stdin.close()
        except OSError:
            pass
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=5)
        self._stdout_thread.join(timeout=2)
        self._stderr_thread.join(timeout=2)


def spawn_workers(
    node_bin: str,
    role: str,
    queues: list[str],
    count: int,
    url: str,
    cert_dir: Path,
    run_id: str,
    payload_bytes: int,
    window: int,
    node_path: str | None,
    event_q: queue.Queue,
    target_counts: list[int] | None = None,
) -> list[WorkerHandle]:
    handles: list[WorkerHandle] = []
    for i in range(count):
        qname = queues[i % len(queues)]
        cmd = [
            node_bin,
            str(WORKER_JS),
            "--role", role,
            "--index", str(i),
            "--queue", qname,
            "--url", url,
            "--cert-dir", str(cert_dir),
            "--run-id", run_id,
            "--payload-bytes", str(payload_bytes),
            "--window", str(window),
        ]
        if node_path:
            cmd += ["--node-path", node_path]
        if target_counts is not None:
            cmd += ["--target-count", str(target_counts[i])]
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        handles.append(WorkerHandle(role, i, qname, proc, event_q))
    return handles


def wait_for_ready(handles: list[WorkerHandle], event_q: queue.Queue, timeout: float = 30.0):
    deadline = time.monotonic() + timeout
    remaining = len(handles)
    while remaining > 0:
        left = deadline - time.monotonic()
        if left <= 0:
            raise RuntimeError("timed out waiting for Node AMQP workers to become ready")
        try:
            handle, ev = event_q.get(timeout=min(0.2, left))
        except queue.Empty:
            continue
        etype = ev.get("event")
        if etype == "ready":
            py_now = time.perf_counter_ns()
            node_now = int(ev["now_ns"])
            skew_ms = abs(node_now - py_now) / 1e6
            if skew_ms > 500.0:
                raise RuntimeError(
                    f"monotonic clock mismatch between Python and Node ({skew_ms:.1f} ms); cannot compute cross-process E2E"
                )
            handle.ready = True
            remaining -= 1
        elif etype == "error":
            raise RuntimeError(f"worker {handle.role}-{handle.index} error during startup: {ev.get('error')}")
        elif etype == "eof":
            rc = handle.proc.poll()
            raise RuntimeError(
                f"worker {handle.role}-{handle.index} exited prematurely (rc={rc}): {'; '.join(handle.stderr_lines[-5:])}"
            )


def detect_node_path(explicit: str | None) -> str | None:
    if explicit:
        return explicit
    candidates = [
        REPO / "tests" / "interop" / "node_modules",
        Path("/tmp/repo/tests/interop/node_modules"),
    ]
    for path in candidates:
        if (path / "rhea").exists():
            return str(path)
    return None


def get_wal_insert_lsn(conn) -> str:
    return str(conn.execute("SELECT pg_current_wal_insert_lsn()").fetchone()[0])


def wal_diff(conn, after_lsn: str, before_lsn: str) -> int:
    return int(conn.execute("SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)", (after_lsn, before_lsn)).fetchone()[0])


def verify_db_invariants(conn, expected_window: int):
    settings = dict(
        conn.execute(
            """SELECT name, setting FROM pg_settings WHERE name IN (
                'fsync', 'full_page_writes', 'synchronous_commit', 'wal_level', 'autovacuum',
                'echoo_pgmq.poll_interval_ms', 'echoo_pgmq.max_inflight_per_link',
                'echoo_pgmq.max_connections', 'echoo_pgmq.max_buffer_bytes'
            )"""
        ).fetchall()
    )
    for key in ("fsync", "full_page_writes", "synchronous_commit", "autovacuum"):
        if settings.get(key) != "on":
            raise RuntimeError(f"non-negotiable PG setting {key}={settings.get(key)!r} != 'on'")
    if settings.get("wal_level") != "replica":
        raise RuntimeError(f"wal_level={settings.get('wal_level')!r} != 'replica'")
    if settings.get("echoo_pgmq.poll_interval_ms") != "50":
        raise RuntimeError(f"poll_interval_ms={settings.get('echoo_pgmq.poll_interval_ms')!r} != '50'")
    if settings.get("echoo_pgmq.max_inflight_per_link") != str(expected_window):
        raise RuntimeError(
            f"max_inflight_per_link={settings.get('echoo_pgmq.max_inflight_per_link')!r} != {expected_window!r}"
        )
    relp = conn.execute(
        """SELECT c.relpersistence FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = 'echoo_pgmq' AND c.relname = 'messages'"""
    ).fetchone()
    if not relp or relp[0] != "p":
        raise RuntimeError(f"echoo_pgmq.messages relpersistence={relp!r} != 'p' (must be WAL-logged)")
    return settings


def assert_zero_backlog(conn, timeout: float = 15.0):
    deadline = time.monotonic() + timeout
    while True:
        msg_cnt = conn.execute("SELECT count(*) FROM echoo_pgmq.messages").fetchone()[0]
        q_cnt, q_bytes = conn.execute(
            "SELECT COALESCE(sum(message_count), 0), COALESCE(sum(total_bytes), 0) FROM echoo_pgmq.queues"
        ).fetchone()
        lim = conn.execute("SELECT message_count, total_bytes FROM echoo_pgmq.limits").fetchone()
        lim_cnt, lim_bytes = lim if lim else (0, 0)
        if msg_cnt == 0 and q_cnt == 0 and q_bytes == 0 and lim_cnt == 0 and lim_bytes == 0:
            return
        if time.monotonic() > deadline:
            raise RuntimeError(
                f"non-zero post-drain DB state: messages={msg_cnt}, queues=({q_cnt},{q_bytes}), limits=({lim_cnt},{lim_bytes})"
            )
        time.sleep(0.05)


def run_steady_scenario(
    name: str,
    spec: dict,
    conn,
    worker_proc: psutil.Process,
    node_bin: str,
    node_path: str | None,
    amqp_url: str,
    cert_dir: Path,
    window: int,
    warmup_s: float,
    measure_s: float,
) -> dict:
    run_id = f"{name.lower()}-{uuid.uuid4().hex[:8]}"
    queues = [f"bench_{name.lower().replace('-', '_')}_q{i}" for i in range(spec["queues"])]
    for q in queues:
        conn.execute("SELECT echoo_pgmq.create_queue(%s, 100000, 268435456)", (q,))
        conn.execute("SELECT echoo_pgmq.grant_queue(%s, 'echoo_test_user')", (q,))

    event_q: queue.Queue = queue.Queue()
    consumers = spawn_workers(
        node_bin, "consumer", queues, spec["consumers"], amqp_url, cert_dir,
        run_id, spec["payload_bytes"], window, node_path, event_q,
    )
    producers = spawn_workers(
        node_bin, "producer", queues, spec["producers"], amqp_url, cert_dir,
        run_id, spec["payload_bytes"], window, node_path, event_q,
    )
    all_workers = consumers + producers
    try:
        wait_for_ready(all_workers, event_q, timeout=30.0)
        start_base_ns = time.perf_counter_ns()
        measure_start_ns = start_base_ns + int(warmup_s * 1e9)
        measure_end_ns = measure_start_ns + int(measure_s * 1e9)
        start_cmd = {
            "cmd": "start",
            "measure_start_ns": str(measure_start_ns),
            "measure_end_ns": str(measure_end_ns),
        }
        for w in consumers:
            w.send_cmd(start_cmd)
        for w in producers:
            w.send_cmd(start_cmd)

        def pump_events(until_ns: int):
            while True:
                now = time.perf_counter_ns()
                if now >= until_ns:
                    break
                wait_s = min(0.02, (until_ns - now) / 1e9)
                try:
                    handle, ev = event_q.get(timeout=max(0.001, wait_s))
                except queue.Empty:
                    continue
                etype = ev.get("event")
                if etype == "progress":
                    handle.settled_unique = int(ev["settled_unique"])
                elif etype == "done":
                    handle.done_payload = ev
                elif etype == "error":
                    raise RuntimeError(f"{handle.role}-{handle.index} failed: {ev.get('error')}")
                elif etype == "malformed":
                    raise RuntimeError(f"{handle.role}-{handle.index} emitted malformed JSON: {ev.get('raw', '')[:200]}")
                elif etype == "eof" and handle.done_payload is None:
                    raise RuntimeError(
                        f"{handle.role}-{handle.index} exited without done (rc={handle.proc.poll()}): {'; '.join(handle.stderr_lines[-5:])}"
                    )

        # Wait through warmup, then capture clean steady-state start counters
        pump_events(measure_start_ns)
        cpu_before = worker_proc.cpu_times()
        wal_before = get_wal_insert_lsn(conn)
        actual_m0 = time.perf_counter_ns()

        # Wait through measurement window, then capture steady-state end counters
        pump_events(measure_end_ns)
        cpu_after = worker_proc.cpu_times()
        wal_after = get_wal_insert_lsn(conn)
        actual_m1 = time.perf_counter_ns()

        # Wait for all producers to finish draining their in-flight publishes
        drain_deadline = time.monotonic() + 60.0
        while any(p.done_payload is None for p in producers):
            if time.monotonic() > drain_deadline:
                raise RuntimeError("timed out waiting for producers to finish in-flight publishes")
            try:
                handle, ev = event_q.get(timeout=0.05)
            except queue.Empty:
                continue
            etype = ev.get("event")
            if etype == "progress":
                handle.settled_unique = int(ev["settled_unique"])
            elif etype == "done":
                handle.done_payload = ev
            elif etype == "error":
                raise RuntimeError(f"{handle.role}-{handle.index} failed: {ev.get('error')}")
            elif etype == "eof" and handle.done_payload is None:
                raise RuntimeError(
                    f"{handle.role}-{handle.index} exited without done: {'; '.join(handle.stderr_lines[-5:])}"
                )

        prod_done = [p.done_payload for p in producers if p.done_payload is not None]
        total_accepted = sum(p["accepted"] for p in prod_done)

        for c in consumers:
            c.send_cmd({"cmd": "drain"})

        # Wait until all consumers have settled every accepted message
        cons_drain_deadline = time.monotonic() + 90.0
        while sum(c.settled_unique for c in consumers) < total_accepted:
            if time.monotonic() > cons_drain_deadline:
                got = sum(c.settled_unique for c in consumers)
                raise RuntimeError(
                    f"timed out draining consumers: settled={got} < accepted={total_accepted}"
                )
            try:
                handle, ev = event_q.get(timeout=0.05)
            except queue.Empty:
                continue
            etype = ev.get("event")
            if etype == "progress":
                handle.settled_unique = int(ev["settled_unique"])
            elif etype == "done":
                handle.done_payload = ev
            elif etype == "error":
                raise RuntimeError(f"{handle.role}-{handle.index} failed: {ev.get('error')}")
            elif etype == "eof" and handle.done_payload is None:
                raise RuntimeError(
                    f"{handle.role}-{handle.index} exited without done: {'; '.join(handle.stderr_lines[-5:])}"
                )

        for c in consumers:
            c.send_cmd({"cmd": "stop"})

        stop_deadline = time.monotonic() + 30.0
        while any(c.done_payload is None for c in consumers):
            if time.monotonic() > stop_deadline:
                raise RuntimeError("timed out waiting for consumers to exit cleanly")
            try:
                handle, ev = event_q.get(timeout=0.05)
            except queue.Empty:
                continue
            etype = ev.get("event")
            if etype == "done":
                handle.done_payload = ev
            elif etype == "error":
                raise RuntimeError(f"{handle.role}-{handle.index} failed: {ev.get('error')}")
            elif etype == "eof" and handle.done_payload is None:
                raise RuntimeError(
                    f"{handle.role}-{handle.index} exited without done: {'; '.join(handle.stderr_lines[-5:])}"
                )
    finally:
        for w in all_workers:
            w.close_and_join(timeout=5.0)

    cons_done = [c.done_payload for c in consumers if c.done_payload is not None]
    accounting = reconcile_bitsets(prod_done, cons_done)
    assert_zero_backlog(conn)

    measured_settled = sum(c["measured_settled_unique"] for c in cons_done)
    measured_published = sum(p["measured_accepted"] for p in prod_done)
    worker_cpu_s = (cpu_after.user + cpu_after.system) - (cpu_before.user + cpu_before.system)
    wal_bytes = wal_diff(conn, wal_after, wal_before)
    actual_window_s = (actual_m1 - actual_m0) / 1e9

    pub_lat = merge_latency([p["publish_latency"] for p in prod_done])
    e2e_recv_lat = merge_latency([c["e2e_recv_latency"] for c in cons_done])
    e2e_settled_lat = merge_latency([c["e2e_settled_latency"] for c in cons_done])

    e2e_settled_per_s = measured_settled / measure_s
    confirmed_publish_per_s = measured_published / measure_s
    denom_msgs = max(1, measured_settled)

    return {
        "scenario": name,
        "mode": "steady",
        "description": spec["description"],
        "queues": spec["queues"],
        "producers": spec["producers"],
        "consumers": spec["consumers"],
        "payload_bytes": spec["payload_bytes"],
        "window": window,
        "warmup_s": warmup_s,
        "measure_s": measure_s,
        "actual_sample_window_s": round(actual_window_s, 4),
        "measured_published": measured_published,
        "measured_settled": measured_settled,
        "e2e_settled_per_s": round(e2e_settled_per_s, 2),
        "confirmed_publish_per_s": round(confirmed_publish_per_s, 2),
        "publish_p50_ms": pub_lat["p50_ms"],
        "publish_p95_ms": pub_lat["p95_ms"],
        "publish_p99_ms": pub_lat["p99_ms"],
        "e2e_p50_ms": e2e_settled_lat["p50_ms"],
        "e2e_p95_ms": e2e_settled_lat["p95_ms"],
        "e2e_p99_ms": e2e_settled_lat["p99_ms"],
        "e2e_recv_p50_ms": e2e_recv_lat["p50_ms"],
        "e2e_recv_p95_ms": e2e_recv_lat["p95_ms"],
        "e2e_recv_p99_ms": e2e_recv_lat["p99_ms"],
        "publish_latency": pub_lat,
        "e2e_settled_latency": e2e_settled_lat,
        "e2e_recv_latency": e2e_recv_lat,
        "worker_cpu_s": round(worker_cpu_s, 4),
        "worker_one_core_cpu_pct": round(100.0 * worker_cpu_s / actual_window_s, 2),
        "worker_us_per_msg": round((worker_cpu_s * 1e6) / denom_msgs, 2),
        "wal_bytes_lsn": wal_bytes,
        "wal_bytes_per_msg": round(wal_bytes / denom_msgs, 2),
        "accounting": accounting,
        "status": "passed",
    }


def run_backlog_scenario(
    name: str,
    spec: dict,
    conn,
    worker_proc: psutil.Process,
    node_bin: str,
    node_path: str | None,
    amqp_url: str,
    cert_dir: Path,
    window: int,
    backlog_count: int,
) -> dict:
    run_id = f"{name.lower()}-{uuid.uuid4().hex[:8]}"
    qname = f"bench_{name.lower().replace('-', '_')}_q0"
    conn.execute("SELECT echoo_pgmq.create_queue(%s, %s, 268435456)", (qname, max(100000, backlog_count + 1000)))
    conn.execute("SELECT echoo_pgmq.grant_queue(%s, 'echoo_test_user')", (qname,))

    # Phase 1: Preload durable messages with 8 producers (no consumers yet)
    pcount = spec["producers"]
    base = backlog_count // pcount
    rem = backlog_count % pcount
    targets = [base + (1 if i < rem else 0) for i in range(pcount)]

    pub_q: queue.Queue = queue.Queue()
    producers = spawn_workers(
        node_bin, "producer", [qname], pcount, amqp_url, cert_dir,
        run_id, spec["payload_bytes"], window, node_path, pub_q, target_counts=targets,
    )
    try:
        wait_for_ready(producers, pub_q, timeout=30.0)
        preload_start_ns = time.perf_counter_ns()
        for p in producers:
            p.send_cmd({"cmd": "start", "measure_start_ns": "0", "measure_end_ns": "0"})
        deadline = time.monotonic() + 180.0
        while any(p.done_payload is None for p in producers):
            if time.monotonic() > deadline:
                raise RuntimeError("timed out preloading backlog messages")
            try:
                handle, ev = pub_q.get(timeout=0.05)
            except queue.Empty:
                continue
            etype = ev.get("event")
            if etype == "done":
                handle.done_payload = ev
            elif etype == "error":
                raise RuntimeError(f"preload producer-{handle.index} failed: {ev.get('error')}")
            elif etype == "eof" and handle.done_payload is None:
                raise RuntimeError(f"preload producer-{handle.index} exited prematurely")
        preload_end_ns = time.perf_counter_ns()
    finally:
        for p in producers:
            p.close_and_join(timeout=5.0)

    prod_done = [p.done_payload for p in producers if p.done_payload is not None]
    preloaded_in_db = conn.execute("SELECT count(*) FROM echoo_pgmq.messages").fetchone()[0]
    if preloaded_in_db != backlog_count:
        raise RuntimeError(f"preloaded DB count {preloaded_in_db} != expected {backlog_count}")

    preload_s = (preload_end_ns - preload_start_ns) / 1e9
    pub_lat = merge_latency([p["publish_latency"] for p in prod_done])

    # Phase 2: Full-speed drain with 8 consumers
    cons_q: queue.Queue = queue.Queue()
    consumers = spawn_workers(
        node_bin, "consumer", [qname], spec["consumers"], amqp_url, cert_dir,
        run_id, spec["payload_bytes"], window, node_path, cons_q, target_counts=[backlog_count] * spec["consumers"],
    )
    try:
        wait_for_ready(consumers, cons_q, timeout=30.0)
        cpu_before = worker_proc.cpu_times()
        wal_before = get_wal_insert_lsn(conn)
        drain_start_ns = time.perf_counter_ns()
        for c in consumers:
            c.send_cmd({"cmd": "start", "measure_start_ns": "0", "measure_end_ns": "0"})
            c.send_cmd({"cmd": "drain"})

        drain_deadline = time.monotonic() + 180.0
        while sum(c.settled_unique for c in consumers) < backlog_count:
            if time.monotonic() > drain_deadline:
                got = sum(c.settled_unique for c in consumers)
                raise RuntimeError(f"timed out draining backlog: settled={got}/{backlog_count}")
            try:
                handle, ev = cons_q.get(timeout=0.02)
            except queue.Empty:
                continue
            etype = ev.get("event")
            if etype == "progress":
                handle.settled_unique = int(ev["settled_unique"])
            elif etype == "done":
                handle.done_payload = ev
            elif etype == "error":
                raise RuntimeError(f"drain consumer-{handle.index} failed: {ev.get('error')}")
            elif etype == "eof" and handle.done_payload is None:
                raise RuntimeError(f"drain consumer-{handle.index} exited prematurely")

        wall_drain_end_ns = time.perf_counter_ns()
        cpu_after = worker_proc.cpu_times()
        wal_after = get_wal_insert_lsn(conn)

        for c in consumers:
            c.send_cmd({"cmd": "stop"})

        stop_deadline = time.monotonic() + 30.0
        while any(c.done_payload is None for c in consumers):
            if time.monotonic() > stop_deadline:
                raise RuntimeError("timed out waiting for drain consumers to exit")
            try:
                handle, ev = cons_q.get(timeout=0.05)
            except queue.Empty:
                continue
            etype = ev.get("event")
            if etype == "done":
                handle.done_payload = ev
            elif etype == "error":
                raise RuntimeError(f"drain consumer-{handle.index} failed: {ev.get('error')}")
            elif etype == "eof" and handle.done_payload is None:
                raise RuntimeError(f"drain consumer-{handle.index} exited prematurely")
    finally:
        for c in consumers:
            c.close_and_join(timeout=5.0)

    cons_done = [c.done_payload for c in consumers if c.done_payload is not None]
    accounting = reconcile_bitsets(prod_done, cons_done)
    assert_zero_backlog(conn)

    last_settled_vals = [int(c["last_settled_ns"]) for c in cons_done if int(c["last_settled_ns"]) > 0]
    exact_drain_end_ns = max(last_settled_vals) if last_settled_vals else wall_drain_end_ns
    drain_s = max(1e-6, (exact_drain_end_ns - drain_start_ns) / 1e9)
    worker_cpu_s = (cpu_after.user + cpu_after.system) - (cpu_before.user + cpu_before.system)
    wal_bytes = wal_diff(conn, wal_after, wal_before)

    e2e_recv_lat = merge_latency([c["e2e_recv_latency"] for c in cons_done])
    e2e_settled_lat = merge_latency([c["e2e_settled_latency"] for c in cons_done])

    return {
        "scenario": name,
        "mode": "backlog",
        "description": spec["description"],
        "queues": 1,
        "producers": pcount,
        "consumers": spec["consumers"],
        "payload_bytes": spec["payload_bytes"],
        "window": window,
        "backlog_count": backlog_count,
        "preload_seconds": round(preload_s, 4),
        "drain_seconds": round(drain_s, 4),
        "e2e_settled_per_s": round(backlog_count / drain_s, 2),
        "confirmed_publish_per_s": round(backlog_count / preload_s, 2),
        "publish_p50_ms": pub_lat["p50_ms"],
        "publish_p95_ms": pub_lat["p95_ms"],
        "publish_p99_ms": pub_lat["p99_ms"],
        "e2e_p50_ms": e2e_settled_lat["p50_ms"],
        "e2e_p95_ms": e2e_settled_lat["p95_ms"],
        "e2e_p99_ms": e2e_settled_lat["p99_ms"],
        "e2e_recv_p50_ms": e2e_recv_lat["p50_ms"],
        "e2e_recv_p95_ms": e2e_recv_lat["p95_ms"],
        "e2e_recv_p99_ms": e2e_recv_lat["p99_ms"],
        "latency_includes_preload": True,
        "publish_latency": pub_lat,
        "e2e_settled_latency": e2e_settled_lat,
        "e2e_recv_latency": e2e_recv_lat,
        "worker_cpu_s": round(worker_cpu_s, 4),
        "worker_one_core_cpu_pct": round(100.0 * worker_cpu_s / drain_s, 2),
        "worker_us_per_msg": round((worker_cpu_s * 1e6) / max(1, backlog_count), 2),
        "wal_bytes_lsn": wal_bytes,
        "wal_bytes_per_msg": round(wal_bytes / max(1, backlog_count), 2),
        "accounting": accounting,
        "status": "passed",
    }


def print_summary_table(results: list[dict], module_sha: str):
    print("\n=== echoo_pgmq 100x Throughput Benchmark Summary ===", flush=True)
    print(f"module_sha256: {module_sha}", flush=True)
    header = (
        f"{'Scenario':<18} | {'E2E Settled/s':>13} | {'Pub Acc/s':>10} | "
        f"{'Pub p50/p95/p99 (ms)':>22} | {'E2E p50/p95/p99 (ms)':>22} | "
        f"{'CPU us/msg':>10} | {'WAL B/msg':>9}"
    )
    print(header, flush=True)
    print("-" * len(header), flush=True)
    for r in results:
        pub_s = f"{r['publish_p50_ms']}/{r['publish_p95_ms']}/{r['publish_p99_ms']}"
        e2e_s = f"{r['e2e_p50_ms']}/{r['e2e_p95_ms']}/{r['e2e_p99_ms']}"
        print(
            f"{r['scenario']:<18} | {r['e2e_settled_per_s']:>13.2f} | {r['confirmed_publish_per_s']:>10.2f} | "
            f"{pub_s:>22} | {e2e_s:>22} | {r['worker_us_per_msg']:>10.2f} | {r['wal_bytes_per_msg']:>9.1f}",
            flush=True,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenarios",
        nargs="+",
        choices=list(SCENARIOS.keys()),
        default=list(SCENARIOS.keys()),
        help="Scenarios to execute (default: all 5)",
    )
    parser.add_argument("--warmup-s", type=float, default=3.0)
    parser.add_argument("--measure-s", type=float, default=12.0)
    parser.add_argument("--backlog-count", type=int, default=2000)
    parser.add_argument("--window", type=int, default=256)
    parser.add_argument("--work-dir", type=Path, default=None)
    parser.add_argument("--pg-config", default="pg_config")
    parser.add_argument("--node-path", default=None, help="Path to node_modules directory containing rhea")
    parser.add_argument("--json-out", type=Path, default=None)
    parser.add_argument("--keep", action="store_true", help="Keep disposable PG work-dir after shutdown")
    args = parser.parse_args()

    if hasattr(os, "geteuid") and os.geteuid() == 0:
        parser.error("initdb must run as an unprivileged OS user (e.g., postgres)")

    node_bin = shutil.which("node")
    if not node_bin:
        parser.error("Node.js binary 'node' not found in PATH")
    node_path = detect_node_path(args.node_path)

    pg_version = subprocess.check_output([args.pg_config, "--version"], text=True).strip()
    pg_major = int(pg_version.split()[1].split(".")[0])
    bindir = Path(subprocess.check_output([args.pg_config, "--bindir"], text=True).strip())
    pkglibdir = Path(subprocess.check_output([args.pg_config, "--pkglibdir"], text=True).strip())
    mod_file = pkglibdir / ("echoo_pgmq.dll" if os.name == "nt" else "echoo_pgmq.so")
    if not mod_file.exists():
        raise RuntimeError(f"installed extension module not found: {mod_file}")
    module_sha = sha256_file(mod_file)

    def pg_bin(name: str) -> Path:
        return bindir / (name + (".exe" if os.name == "nt" else ""))

    created_temp = args.work_dir is None
    root = args.work_dir.resolve() if args.work_dir else Path(tempfile.mkdtemp(prefix="echoo-100x-"))
    root.mkdir(parents=True, exist_ok=True)
    data = root / "data"
    certs = root / "certs"
    pglog = root / "postgres.log"
    if data.exists() or certs.exists():
        parser.error(f"refusing to reuse existing data/certs in {root}")

    generate_certs(certs)
    pgport, amqpport = free_port(), free_port()
    while amqpport == pgport:
        amqpport = free_port()

    base_env = dict(os.environ)
    base_env["PATH"] = str(bindir) + os.pathsep + base_env.get("PATH", "")

    run_cmd([pg_bin("initdb"), "-D", data, "-U", "echoo_admin", "-A", "trust", "--encoding=UTF8", "--no-locale"],
            env=base_env, stdout=subprocess.DEVNULL)

    hba = data / "pg_hba.conf"
    reject = "host all echoo_pgmq_worker 0.0.0.0/0 reject\nhost all echoo_pgmq_worker ::0/0 reject\n"
    if os.name != "nt":
        reject = "local all echoo_pgmq_worker reject\n" + reject
    hba.write_text(reject + hba.read_text(encoding="utf-8"), encoding="utf-8")

    with (data / "postgresql.conf").open("a", encoding="utf-8") as conf:
        conf.write(f"\nlisten_addresses='127.0.0.1'\nport={pgport}\n")
        if os.name != "nt":
            conf.write("unix_socket_directories=''\n")
        conf.write(
            "fsync=on\nfull_page_writes=on\nsynchronous_commit=on\nwal_level=replica\n"
            "autovacuum=on\nshared_buffers='512MB'\nmax_wal_size='2GB'\n"
            "checkpoint_timeout='5min'\nmax_connections=64\n"
            "track_io_timing=on\ntrack_wal_io_timing=on\n"
            "log_min_messages=warning\nlog_line_prefix='%m [%p] %b '\n"
        )

    started = False
    results: list[dict] = []
    report: dict = {
        "schema": 1,
        "platform": platform.platform(),
        "logical_cpus": os.cpu_count(),
        "memory_bytes": psutil.virtual_memory().total,
        "postgres_version": pg_version,
        "module_path": str(mod_file),
        "module_sha256": module_sha,
        "window": args.window,
        "warmup_s": args.warmup_s,
        "measure_s": args.measure_s,
        "backlog_count": args.backlog_count,
        "results": results,
        "status": "running",
    }

    try:
        run_cmd([pg_bin("pg_ctl"), "-D", data, "-l", pglog, "-w", "start"], env=base_env, stdout=subprocess.DEVNULL)
        started = True
        admin_dsn = f"host=127.0.0.1 port={pgport} dbname=postgres user=echoo_admin"
        with psycopg.connect(admin_dsn, autocommit=True) as conn:
            conn.execute("CREATE DATABASE echoo_bench")
        dsn = admin_dsn.replace("dbname=postgres", "dbname=echoo_bench")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION echoo_pgmq VERSION '0.1.0'")
            conn.execute(
                f"CREATE ROLE echoo_pgmq_worker {'NOLOGIN' if pg_major >= 17 else 'LOGIN'} "
                "NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION"
            )
            conn.execute("CREATE ROLE echoo_test_user LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION")
            conn.execute("GRANT USAGE ON SCHEMA echoo_pgmq TO echoo_pgmq_worker")
            conn.execute(
                """GRANT EXECUTE ON FUNCTION echoo_pgmq.publish(text,bytea,text),
                   echoo_pgmq.claim(text,text,uuid,integer),
                   echoo_pgmq.settle(text,bigint,bigint,uuid,text,text),
                   echoo_pgmq.authorize(text,text,text) TO echoo_pgmq_worker"""
            )
            if args.backlog_count > 90000:
                conn.execute("INSERT INTO echoo_pgmq.limits DEFAULT VALUES ON CONFLICT (singleton) DO NOTHING")
                conn.execute(
                    "UPDATE echoo_pgmq.limits SET max_messages = GREATEST(max_messages, %s)",
                    (args.backlog_count + 10000,),
                )

        with (data / "postgresql.conf").open("a", encoding="utf-8") as conf:
            ext_settings = {
                "shared_preload_libraries": "echoo_pgmq",
                "echoo_pgmq.enabled": "on",
                "echoo_pgmq.database": "echoo_bench",
                "echoo_pgmq.role": "echoo_pgmq_worker",
                "echoo_pgmq.listen_address": "127.0.0.1",
                "echoo_pgmq.port": amqpport,
                "echoo_pgmq.tls_certificate": certs / "server.pem",
                "echoo_pgmq.tls_private_key": certs / "server.key",
                "echoo_pgmq.tls_ca_file": certs / "ca.pem",
                "echoo_pgmq.poll_interval_ms": 50,
                "echoo_pgmq.visibility_seconds": 60,
                "echoo_pgmq.max_connections": 48,
                "echoo_pgmq.max_links_per_connection": 16,
                "echoo_pgmq.max_inflight_per_link": args.window,
                "echoo_pgmq.max_buffer_bytes": 268435456,
                "echoo_pgmq.max_message_bytes": 1048576,
            }
            for k, v in ext_settings.items():
                conf.write(f"{k}={pg_quote(v)}\n")

        run_cmd([pg_bin("pg_ctl"), "-D", data, "-m", "fast", "-w", "restart", "-l", pglog],
                env=base_env, stdout=subprocess.DEVNULL)

        deadline = time.monotonic() + 30.0
        while True:
            try:
                with socket.create_connection(("127.0.0.1", amqpport), timeout=1.0):
                    break
            except OSError:
                if time.monotonic() > deadline:
                    raise RuntimeError("echoo_pgmq AMQP listener did not start; check postgres.log")
                time.sleep(0.1)

        amqp_url = f"amqps://localhost:{amqpport}"
        with psycopg.connect(dsn, autocommit=True) as conn:
            report["verified_settings"] = verify_db_invariants(conn, args.window)
            pid_row = conn.execute(
                "SELECT pid FROM pg_stat_activity WHERE usename='echoo_pgmq_worker'"
            ).fetchone()
            if not pid_row:
                raise RuntimeError("echoo_pgmq_worker not found in pg_stat_activity")
            worker_pid = int(pid_row[0])
            worker_proc = psutil.Process(worker_pid)
            report["worker_pid"] = worker_pid

            for name in args.scenarios:
                spec = SCENARIOS[name]
                print(f"\n>>> Running {name}: {spec['description']} ...", flush=True)
                if spec["mode"] == "steady":
                    res = run_steady_scenario(
                        name, spec, conn, worker_proc, node_bin, node_path,
                        amqp_url, certs, args.window, args.warmup_s, args.measure_s,
                    )
                else:
                    res = run_backlog_scenario(
                        name, spec, conn, worker_proc, node_bin, node_path,
                        amqp_url, certs, args.window, args.backlog_count,
                    )
                cur_pid = conn.execute(
                    "SELECT pid FROM pg_stat_activity WHERE usename='echoo_pgmq_worker'"
                ).fetchone()
                if not cur_pid or int(cur_pid[0]) != worker_pid:
                    raise RuntimeError(f"worker PID changed during {name}: {worker_pid} -> {cur_pid}")
                results.append(res)
                print(
                    f"    PASS {name}: e2e_settled={res['e2e_settled_per_s']} msg/s, "
                    f"pub_acc={res['confirmed_publish_per_s']} msg/s, "
                    f"pub_p95={res['publish_p95_ms']}ms, e2e_p95={res['e2e_p95_ms']}ms, "
                    f"cpu={res['worker_us_per_msg']}us/msg, wal={res['wal_bytes_per_msg']}B/msg",
                    flush=True,
                )

        report["status"] = "passed"
        print_summary_table(results, module_sha)
    except BaseException as exc:
        report["status"] = "failed"
        report["error"] = repr(exc)
        if pglog.exists():
            print("\n--- PostgreSQL log tail ---\n" + pglog.read_text(encoding="utf-8", errors="replace")[-4000:], flush=True)
        raise
    finally:
        if args.json_out:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        if started:
            subprocess.run([str(pg_bin("pg_ctl")), "-D", str(data), "-m", "fast", "-w", "stop"],
                           env=base_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if not args.keep and created_temp:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
