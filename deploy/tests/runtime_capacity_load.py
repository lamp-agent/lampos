"""Open-loop business traffic with separately signed application receipts."""

import concurrent.futures
import contextlib
from collections import Counter
from dataclasses import dataclass
import hashlib
import hmac
import http.client
from http.server import ThreadingHTTPServer
import json
import math
import os
import random
import re
import threading
import time
import urllib.error

from phase4_recovery import LOOPBACK, Model, request


TENANTS = ("hot", "quiet")
AGENT = "dot-default"


@dataclass
class Offer:
    ticket: str
    tenant: str
    due: float = 0
    sent: float = 0
    ack: float = 0
    model_start: float = 0
    worker: str = ""
    run: str = ""
    session: str = ""
    received: float = 0
    event: dict | None = None
    replays: int = 0
    error: str = ""

    def result(self):
        if self.error:
            return self.error
        if not self.event:
            return "no_callback"
        e = self.event
        if not self.ack or not self.run or not self.session or (
            e.get("app_id"), e.get("agent_id"), e.get("trigger_external_message_id"),
            e.get("external_session_key"), e.get("session_id"), e.get("run_id")
        ) != (self.tenant, AGENT, self.ticket, self.ticket, self.session, self.run):
            return "correlation"
        if e.get("event_type") != "run.completed":
            return "non_success"
        if not self.worker or not self.due <= self.sent <= self.model_start <= self.received:
            return "missing_execution"
        if not isinstance(e.get("payload"), dict) or e["payload"].get("text") != "Completed " + self.ticket:
            return "wrong_reply"
        return "ok"


def plan(batch, count, seed):
    """One quiet tenant every five slots, shuffled reproducibly within the block."""
    rng = random.Random(seed + batch)
    for block in range(count // 5):
        quiet = rng.randrange(5)
        for slot in range(5):
            yield Offer(f"case-{batch}-{5 * block + slot}", "quiet" if slot == quiet else "hot")


class Receipts:
    """Correlate only live offers, including a previous window still draining."""

    def __init__(self, keys, nodes, model_ms):
        self.keys, self.nodes = keys, nodes
        self.hold = model_ms / 1000
        self.changed = threading.Condition()
        self.rows = {}
        self.violations = Counter()
        self.replays = 0

    def begin(self, rows):
        with self.changed:
            self.rows = {q.ticket: q for q in rows}
            self.replays = 0
            self.model_calls = Counter()

    def drain(self, timeout):
        with self.changed:
            rows = self.rows.values()
            if not self.changed.wait_for(lambda: all(q.error or q.event for q in rows), timeout):
                # A late webhook can arrive during the database audit. It must
                # never turn a missed deadline into a faster apparent success.
                for q in rows:
                    if not q.error and not q.event:
                        q.error = "no_callback"

    def register(self, rows):
        with self.changed:
            for q in rows:
                if q.ticket in self.rows:
                    raise ValueError("overlapping ticket")
                self.rows[q.ticket] = q

    def drain_batch(self, rows, deadline):
        with self.changed:
            self.changed.wait_for(lambda: all(q.error or q.event for q in rows),
                                  max(0, deadline - time.monotonic()))
            for q in rows:
                if not q.error and (not q.event or q.received > deadline):
                    q.error = "no_callback"

    def retire(self, rows, elapsed, slo_ms):
        with self.changed:
            for q in rows:
                if self.rows.pop(q.ticket) is not q:
                    raise ValueError("receipt ownership changed")
            return summarize(rows, elapsed, slo_ms, self, batch=True)

    def execution(self, body):
        user = [m["content"] for m in body["messages"] if m["role"] == "user"]
        matches = re.findall(r"\bcase-\d+-\d+\b", json.dumps(user))
        with self.changed:
            q = self.rows.get(matches[0]) if len(matches) == 1 else None
            if not q or not q.sent or body["model"] not in self.nodes:
                self.violations["unknown_inference"] += 1
                return None
            self.model_calls[body["model"]] += 1
            if q.worker:
                self.violations["repeated_inference"] += 1
            else:
                q.worker, q.model_start = body["model"], time.monotonic()
        return q.ticket

    def receive(self, path, headers, raw):
        tenant = path.removeprefix("/events/")
        key = self.keys.get(tenant)
        with self.changed:
            if key is None or not hmac.compare_digest(
                    headers.get("X-Lamp-Signature-256", ""),
                    "sha256=" + hmac.new(key.encode(), raw, hashlib.sha256).hexdigest()):
                self.violations["signature"] += 1
                return 403
            try:
                event = json.loads(raw)
                if not isinstance(event, dict) or not isinstance(event.get("trigger_external_message_id"), str):
                    raise ValueError
            except ValueError:
                self.violations["invalid_envelope"] += 1
                return 400
            q = self.rows.get(event.get("trigger_external_message_id"))
            if not q or not q.sent or q.tenant != tenant or not event.get("event_id") or (
                    event["event_id"] != headers.get("X-Lamp-Event-ID")):
                self.violations["unexpected_delivery"] += 1
                return 400
            if q.event is not None:
                if q.event != event:
                    self.violations["conflicting_delivery"] += 1
                    return 409
                self.replays += 1
                q.replays += 1
            else:
                q.event, q.received = event, time.monotonic()
                self.changed.notify_all()
            return 204


class Fixture(Model):
    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        evidence = self.server.evidence
        if self.path.startswith("/events/"):
            self.send_response(evidence.receive(self.path, self.headers, raw))
            self.end_headers()
            return
        ticket = evidence.execution(json.loads(raw))
        if not ticket:
            self.send_error(400)
            return
        time.sleep(evidence.hold)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.frame({"content": "Completed " + ticket}, "stop")
        self.wfile.write(b'data: {"choices":[],"usage":{"prompt_tokens":120,"completion_tokens":8,'
                         b'"total_tokens":128}}\n\ndata: [DONE]\n\n')


@contextlib.contextmanager
def fixture(evidence):
    class LocalServer(ThreadingHTTPServer):
        request_queue_size = 128

    with LocalServer((LOOPBACK, 0), Fixture) as server:
        server.evidence = evidence
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def submit(api, headers, q):
    q.sent = time.monotonic()
    try:
        data = {"external_session_key": q.ticket, "external_message_id": q.ticket, "upsert_session": True,
                "text": "Acknowledge " + q.ticket}
        with request(api + "/agents/" + AGENT + "/messages", headers=headers, data=data) as response:
            receipt = json.load(response)
            if response.status != 202 or not isinstance(receipt, dict) or not all(
                isinstance(receipt.get(k), str) and receipt[k] for k in ("run_id", "session_id")
            ):
                q.error = "invalid_ack"
                return
            q.run, q.session, q.ack = receipt["run_id"], receipt["session_id"], time.monotonic()
    except urllib.error.HTTPError as exc:
        exc.close()
        q.error = "http_" + str(exc.code)
    except (OSError, ValueError, http.client.HTTPException):
        q.error = "transport"


def drive(api, headers, evidence, rows, rate, clients, timeout):
    """Bound the sender backlog. Never defer an offer until a previous run finishes."""
    evidence.begin(rows)
    permits = threading.BoundedSemaphore(clients)
    pending = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
        start = time.monotonic()
        for i, q in enumerate(rows):
            q.due = start + i / rate
            time.sleep(max(0, q.due - time.monotonic()))
            if not permits.acquire(blocking=False):
                q.error = "client_overflow"
                continue
            future = pool.submit(submit, api, headers[q.tenant], q)
            future.add_done_callback(lambda _: permits.release())
            pending.append(future)
        for future in pending:
            future.result()
    # Repeating windows cannot start before the last slot has elapsed.
    time.sleep(max(0, start + len(rows) / rate - time.monotonic()))
    evidence.drain(timeout)
    return time.monotonic() - start


def percentiles(seconds):
    """Nearest rank, in milliseconds. Never turn a missing observation into zero."""
    ordered = sorted(seconds)
    return {f"p{k}": round(ordered[math.ceil(k * len(ordered) / 100) - 1] * 1000, 3)
            for k in (50, 95, 99)} if ordered else None


def metrics(rows, slo_ms):
    results = Counter(q.result() for q in rows)
    good = [q for q in rows if q.result() == "ok"]
    latencies = [q.received - q.due for q in good]
    return {
        "offered": len(rows), "sent": sum(bool(q.sent) for q in rows), "accepted": sum(bool(q.ack) for q in rows),
        "confirmed": results.pop("ok", 0), "errors": dict(results),
        "error_fraction": round(1 - len(good) / len(rows), 6),
        "within_slo_fraction": round(sum(t * 1000 <= slo_ms for t in latencies) / len(rows), 6),
        "send_lag_ms": percentiles(q.sent - q.due for q in rows if q.sent),
        "admission_ms": percentiles(q.ack - q.sent for q in rows if q.ack),
        "to_model_ms": percentiles(q.model_start - q.due for q in rows if q.model_start),
        "end_to_end_ms": percentiles(latencies),
    }


def summarize(rows, elapsed, slo_ms, evidence, *, batch=False):
    result = metrics(rows, slo_ms)
    tenants = {tenant: metrics([q for q in rows if q.tenant == tenant], slo_ms) for tenant in TENANTS}
    rates = [t["within_slo_fraction"] for t in tenants.values()]
    total = sum(r * r for r in rates)
    unique = [q.run for q in rows if q.run]
    deliveries = [q.event["event_id"] for q in rows if q.event]
    sessions = [q.session for q in rows if q.session]
    distinct = all(len(ids) == len(set(ids)) for ids in (unique, deliveries, sessions))
    calls = Counter(q.worker for q in rows if q.worker) if batch else evidence.model_calls
    result.update({
        "elapsed_s": round(elapsed, 6),
        "confirmed_per_s": round(result["confirmed"] / elapsed, 3),
        "per_tenant": tenants, "jain_within_slo": round(sum(rates) ** 2 / (len(rates) * total), 6) if total else None,
        "per_worker_model_calls": {node: calls[node] for node in evidence.nodes},
        "serving_replicas": len(calls),
        "replayed_deliveries": sum(q.replays for q in rows) if batch else evidence.replays,
        "protocol_errors": dict(evidence.violations),
        "distinct_receipts": distinct,
        "passed": not result["errors"] and not evidence.violations and distinct,
    })
    return result


def attach_samples(result, samples):
    result["wal_bytes"] = samples[-1]["wal"] - samples[0]["wal"]
    result["service_cpu_s"] = round((samples[-1]["cpu_ticks"] - samples[0]["cpu_ticks"])
                                    / os.sysconf("SC_CLK_TCK"), 3)
    fields = samples[0].keys() - {"wal", "cpu_ticks"}
    result["sampled_peak"] = {k: max(s[k] for s in samples) for k in fields}
    result["final_sample"] = {k: samples[-1][k] for k in fields}
    result["sample_count"] = len(samples)


def gate(result, opts, replicas):
    failures = []
    if not result["passed"]:
        failures.append("receipts")
    if not all(n == result["accepted"] for n in result["database"].values()):
        failures.append("database")
    if any(t["within_slo_fraction"] < opts.min_on_time / 100 for t in result["per_tenant"].values()):
        failures.append("tenant_slo")
    if opts.require_all_workers and result["serving_replicas"] != replicas:
        failures.append("worker_coverage")
    result.update(passed=not failures, failed_checks=failures)
