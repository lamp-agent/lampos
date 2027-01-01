"""Verify one complete LampOS Runtime soak report, streaming one JSON object at a time."""

import argparse
from collections import deque
import hashlib
import json
import math
import re
import secrets
from statistics import median
import sys
import time

from runtime_capacity_load import TENANTS, plan

PROTOCOL = "lamp-runtime-capacity-v1"
FULL_SECONDS = 72 * 3600
NS = 1_000_000_000
MAX_LAG = 2 * NS
MAX_SAMPLE_GAP = 5 * NS
MAX_READY_GAP = 15 * NS
HEX = re.compile("[0-9a-f]{64}")
ZERO = "0" * 64


def slots(seconds, rate, runs):
    return (seconds * rate + runs - 1) // runs * runs


def encode(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def stimulus(rows):
    return hashlib.sha256(encode([(q.ticket, q.tenant) for q in rows])).hexdigest()


def require(ok, message):
    if not ok:
        raise ValueError(message)


def integer(n):
    return type(n) is int and n >= 0


def metrics(row, count, threshold):
    require(all(row[k] == count for k in ("offered", "sent", "accepted", "confirmed")) and
            row["errors"] == {} and row["error_fraction"] == 0, "missing successful delivery")
    fraction = row["within_slo_fraction"]
    on_time = round(fraction * count)
    require(threshold <= fraction <= 1 and fraction == round(on_time / count, 6), "invalid on-time share")
    for key in ("send_lag_ms", "admission_ms", "to_model_ms", "end_to_end_ms"):
        p = row[key]
        require(0 <= p["p50"] <= p["p95"] <= p["p99"] and math.isfinite(p["p99"]), "invalid latency")
    return on_time


class Evidence:
    """The live writer and the offline reader enforce the same trajectory."""

    def __init__(self):
        self.next_kind = "config"
        self.batch = self.samples = self.last_send = self.max_lag = self.active = 0
        self.workers = set()

    def accept(self, r):
        require(self.next_kind is not None and r["kind"] == self.next_kind and r.get("passed", True) is True,
                "missing, failed or reordered record")
        if self.next_kind in ("stack", "window", "audit"):
            require(r["trial"] == 1 and r["replicas"] == self.replicas and r["volume_free_bytes"] >= 512 << 20,
                    "trial changed or disk reserve exhausted")
        if self.next_kind == "config":
            self.configure(r)
        elif self.next_kind == "stack":
            self.stack(r)
        elif self.next_kind == "window":
            self.window(r)
        elif self.next_kind == "audit":
            total = self.batch * self.c["runs"] + 5
            require(r["passed"] and r["generation_sha256"] == self.generation and
                    r["expected_with_warmup"] == r["runs"] == r["outbox_rows"] == total and
                    r["unfinished"] == r["undelivered"] == 0 and r["protocol_errors"] == {},
                    "incomplete terminal audit")
            self.storage(r["valkey"])
            self.next_kind = "summary" if self.c["skip_recovery"] else "recovery"
        elif self.next_kind == "recovery":
            require(r["passed"] and r["signal"] == "SIGKILL" and r["committed_effects"] == 1 and
                    r["wire_attempts"] == 2 and r["total_credits"] == 7, "invalid recovery evidence")
            self.next_kind = "summary"
        elif self.next_kind == "summary":
            require(r["passed"] and r["recovery"] == ("skipped" if self.c["skip_recovery"] else "passed"),
                    "missing summary or recovery")
            for key, value in self.totals().items():
                require(type(r[key]) is type(value) and r[key] == value, "summary disagrees with measured windows")
            self.next_kind = None

    def configure(self, r):
        for key, low, high in (("soak_seconds", 1, FULL_SECONDS), ("runs", 5, 2000), ("rate", 1, 200),
                               ("clients", 1, 64), ("workers", 1, 8), ("model_ms", 0, 2000), ("seed", 0, 2**31-1),
                               ("timeout", 5, 300), ("slo_ms", 1, 120000), ("min_on_time", 0, 100)):
            require(integer(r[key]) and low <= r[key] <= high, "invalid configuration")
        require(len(r["replicas"]) == r["rounds"] == 1 and r["replicas"][0] in (1, 2, 4, 8) and
                type(r["skip_recovery"]) is type(r["require_all_workers"]) is bool and r["runs"] % 5 == 0,
                "expected one fixed replica count and one trial")
        require(r["topology"] == "single_host_loopback" and r["tenant_mix"] == [4, 1] and
                r["model"] == "scripted_stream" and r["pg_sample_period_ms"] == 250 and
                r["pg_pool_limit_per_runtime"] == 6 and r["session_cache_ttl_s"] == 300,
                "incompatible measurement profile")
        for role in ("lamp-runtime", "lamp-gateway", "lamp-scheduler"):
            require(HEX.fullmatch(r["binaries_sha256"][role]), "missing binary digest")
        count = slots(r["soak_seconds"], r["rate"], r["runs"])
        require(r["runs"] <= r["soak_seconds"] * r["rate"] and count <= 2_000_000, "invalid schedule")
        self.c, self.replicas, self.batches = r, r["replicas"][0], count // r["runs"]
        self.next_kind = "stack"

    def stack(self, r):
        self.generation = r["generation_sha256"]
        self.origin = self.previous = r["clock"]
        self.cache = r["valkey"]
        require(HEX.fullmatch(self.generation) and self.origin["at_ns"] == 0 and
                self.origin["ready_checks"] == 1 and self.origin["last_ready_ns"] == 0 and
                r["cross_tenant_reads_denied"] is True and int(r["postgres"]["version"]) // 10000 == 17 and
                r["data_mount"] == "volume" and r["database_bytes"] > 0 and
                self.cache["maxmemory_policy"] == "noeviction" and self.cache["maxmemory"] > 0 and
                self.cache["evicted_keys"] == self.cache["oom_errors"] == 0, "invalid storage or process baseline")
        self.initial_cache_uptime = self.cache["uptime_in_seconds"]
        self.next_kind = "window"

    def storage(self, v):
        require(v["generation_sha256"] == self.cache["generation_sha256"] and
                v["total_commands_processed"] > self.cache["total_commands_processed"] and
                v["uptime_in_seconds"] >= self.cache["uptime_in_seconds"] and
                v["evicted_keys"] == v["oom_errors"] == 0 and v["maxmemory"] == self.cache["maxmemory"] and
                v["maxmemory_policy"] == "noeviction" and v["connected_clients"] > 0,
                "storage reset, eviction or memory exhaustion")

    def continuity(self, r, end):
        c, old, v = r["clock"], self.previous, r["valkey"]
        at = c["at_ns"]
        require(r["generation_sha256"] == self.generation, "process generation changed")
        self.storage(v)
        require(integer(at) and old["at_ns"] < at and end <= at <= end + MAX_SAMPLE_GAP and
                r["live_seconds"] == round(at / NS, 3), "window time disagrees with slot coverage")
        # A laptop suspend does not count as continuous traffic. VM wall
        # clocks can slew, so use them as corroboration, never as the timer.
        require(abs(c["boot_ns"] - self.origin["boot_ns"] - at) < 2 * NS, "suspend or boot change")
        for elapsed in (c["wall_ns"] - self.origin["wall_ns"], (c["pg_us"] - self.origin["pg_us"]) * 1000,
                        (v["uptime_in_seconds"] - self.initial_cache_uptime) * NS):
            require(abs(elapsed - at) <= 30 * NS + at // 20, "independent clocks disagree")
        span = at - old["at_ns"]
        for step in (c["wall_ns"] - old["wall_ns"], (c["pg_us"] - old["pg_us"]) * 1000,
                     (v["uptime_in_seconds"] - self.cache["uptime_in_seconds"]) * NS):
            require(abs(step - span) <= 30 * NS + span // 20, "window clock discontinuity")
        samples = r["sample_count"]
        require(integer(samples) and samples >= 2 and 0 < c["sample_gap_ns"] <= MAX_SAMPLE_GAP and
                samples * MAX_SAMPLE_GAP >= at - old["at_ns"], "observation gap")
        checks = c["ready_checks"] - old["ready_checks"]
        require(integer(checks) and old["last_ready_ns"] <= c["last_ready_ns"] <= at and
                c["last_ready_ns"] - old["last_ready_ns"] <= checks * MAX_READY_GAP and
                0 <= c["ready_gap_ns"] <= MAX_READY_GAP and at - c["last_ready_ns"] <= MAX_READY_GAP,
                "readiness gap")
        self.samples += samples
        self.previous, self.cache, self.active = c, v, at

    def window(self, r):
        self.batch += 1
        n, rate = self.c["runs"], self.c["rate"]
        start, end = (self.batch - 1) * n * NS // rate, self.batch * n * NS // rate
        require(r["batch"] == self.batch and r["passed"] and r["failed_checks"] == [] and
                r["protocol_errors"] == {} and r["distinct_receipts"] is True and
                r["stimulus_sha256"] == stimulus(plan(self.batch, n, self.c["seed"])), "inconsistent stimulus")
        self.continuity(r, end)
        first, last, lag = r["first_send_ns"], r["last_send_ns"], r["max_send_lag_ns"]
        last_slot = (self.batch * n - 1) * NS // rate
        require(all(integer(t) for t in (first, last, lag)) and start <= first <= start + lag and
                last_slot <= last <= last_slot + lag and first <= last and lag <= MAX_LAG and
                r["send_lag_ms"]["p99"] <= lag / 1e6 + 0.001 and
                0 <= r["max_send_gap_ns"] <= MAX_LAG + NS // rate + 1 and
                last - first <= (n - 1) * r["max_send_gap_ns"] and
                first - self.last_send <= MAX_LAG + NS // rate + 1, "injection gap or fabricated clock")
        self.last_send, self.max_lag = last, max(lag, self.max_lag)
        require(r["elapsed_s"] >= (end - start) / NS - 1e-6 and
                abs(r["confirmed_per_s"] * r["elapsed_s"] - n) <= 0.001 * (r["elapsed_s"] + 1),
                "invalid throughput")
        require(set(r["per_tenant"]) == set(TENANTS) and metrics(r, n, 0) == sum(
            metrics(r["per_tenant"][t], n * share // 5, self.c["min_on_time"] / 100)
            for t, share in zip(TENANTS, (4, 1))), "tenant totals disagree")
        require(r["database"] == dict(runs=n, completed=n, outbox_rows=n, delivered=n), "SQL mismatch")
        calls = r["per_worker_model_calls"]
        serving = {k for k, v in calls.items() if v}
        require(set(calls) == {f"runtime-{i}" for i in range(self.replicas)} and all(map(integer, calls.values())) and
                sum(calls.values()) == n and r["serving_replicas"] == len(serving) and
                (not self.c["require_all_workers"] or len(serving) == self.replicas), "worker coverage mismatch")
        self.workers.update(serving)
        for k in ("pg_clients", "active_queries", "lock_waiters", "running", "queued", "outbox",
                  "runtime_rss_bytes", "gateway_rss_bytes", "scheduler_rss_bytes", "runner_rss_bytes"):
            require(0 <= r["final_sample"][k] <= r["sampled_peak"][k], "missing service sample")
        require(r["wal_bytes"] >= 0 and r["service_cpu_s"] >= 0 and r["database_bytes"] > 0, "absent resource counters")
        if self.batch == self.batches:
            self.next_kind = "audit"

    def totals(self):
        full = self.c["soak_seconds"] == FULL_SECONDS
        if full:
            require(self.active >= FULL_SECONDS * NS and len(self.workers) == self.replicas,
                    "incomplete 72-hour coverage")
        return dict(qualified_72h=full, windows=self.batch, confirmed=self.batch * self.c["runs"],
                    scheduled_seconds=self.batch * self.c["runs"] / self.c["rate"],
                    offered_per_s=round(self.batch * self.c["runs"] * NS / self.active, 6),
                    measured_seconds=round(self.active / NS, 6), samples=self.samples,
                    max_sample_gap_ms=round(self.previous["sample_gap_ns"] / 1e6, 3),
                    max_ready_gap_ms=round(self.previous["ready_gap_ns"] / 1e6, 3),
                    max_send_lag_ms=round(self.max_lag / 1e6, 3), ready_checks=self.previous["ready_checks"])


class Journal:
    """Chain the exact records. An external digest can pin the whole file."""

    def __init__(self):
        self.id, self.previous, self.index = secrets.token_hex(16), ZERO, 0
        self.evidence = Evidence()
        self.failed = False

    def emit(self, kind, **data):
        row = dict(data, protocol=PROTOCOL, kind=kind, exercise_id=self.id,
                   record_index=self.index, previous_sha256=self.previous)
        self.failed |= row.get("passed", True) is not True
        if not self.failed:
            try:
                self.evidence.accept(row)
            except ValueError as error:
                # Preserve the actual failing window for diagnosis.
                row.update(passed=False, evidence_failure=str(error), qualified_72h=False)
                self.failed = True
                self.write(row)
                raise
        self.write(row)

    def write(self, row):
        self.previous = row["record_sha256"] = hashlib.sha256(encode(row)).hexdigest()
        print(encode(row).decode(), flush=True)
        self.index += 1

    def finish(self, passed, recovery):
        totals = self.evidence.totals() if passed and not self.failed else {"qualified_72h": False}
        self.emit("summary", passed=passed and not self.failed, recovery=recovery, **totals)


class WindowStats:
    """A bounded view of accepted windows. Never feeds the qualification decision."""

    # Twelve five-minute windows cover one hour on the reference profile.
    BLOCK = 12

    def __init__(self):
        self.per_tenant = {}
        self.worker_calls = {}
        self.peaks = {}
        self.storage = {}
        self.cpu_seconds = self.wal_bytes = 0
        self.early = []
        self.recent = deque(maxlen=self.BLOCK)

    def observe(self, row):
        if row["kind"] == "stack":
            self.storage["initial_bytes"] = row["database_bytes"]
        if row["kind"] != "window":
            return
        for name in TENANTS:
            sample = row["per_tenant"][name]
            cur = self.per_tenant.setdefault(name, dict(confirmed=0, worst_window_on_time=1, max_window_p99_ms=0))
            cur["confirmed"] += sample["confirmed"]
            cur["worst_window_on_time"] = min(cur["worst_window_on_time"], sample["within_slo_fraction"])
            cur["max_window_p99_ms"] = max(cur["max_window_p99_ms"], sample["end_to_end_ms"]["p99"])
        for name, count in row["per_worker_model_calls"].items():
            self.worker_calls[name] = self.worker_calls.get(name, 0) + count
        for name in ("pg_clients", "active_queries", "lock_waiters", "running", "queued", "outbox",
                     "runtime_rss_bytes", "gateway_rss_bytes", "scheduler_rss_bytes", "runner_rss_bytes"):
            value = row["sampled_peak"][name]
            require(integer(value), "invalid peak sample")
            self.peaks[name] = max(self.peaks.get(name, 0), value)
        self.storage["last_window_bytes"] = row["database_bytes"]
        free = row["volume_free_bytes"]
        self.storage["min_window_free_bytes"] = min(self.storage.get("min_window_free_bytes", free), free)
        self.cpu_seconds += row["service_cpu_s"]
        self.wal_bytes += row["wal_bytes"]

        # Compare end-of-window gauges after warm-up, independently of peaks.
        if row["batch"] > self.BLOCK:
            sample = {k: row["final_sample"][k] for k in (
                "gateway_rss_bytes", "runtime_rss_bytes", "scheduler_rss_bytes", "runner_rss_bytes",
                "pg_clients", "queued", "outbox")}
            sample["database_bytes"] = row["database_bytes"]
            if "used_memory" in row["valkey"]:
                sample["valkey_used_bytes"] = row["valkey"]["used_memory"]
            require(all(map(integer, sample.values())), "invalid end-of-window sample")
            block = self.early if len(self.early) < self.BLOCK else self.recent
            block.append((row["batch"], sample))

    def resource_comparison(self):
        if len(self.recent) < self.BLOCK:
            return None
        early, recent = self.early, self.recent
        metrics = {}
        for key in early[0][1]:
            if any(key not in sample for _, sample in (*early, *recent)):
                continue
            before = median(s[key] for _, s in early)
            after = median(s[key] for _, s in recent)
            metrics[key] = dict(early=before, recent=after, change=after - before)
        return dict(early_windows=[early[0][0], early[-1][0]],
                    recent_windows=[recent[0][0], recent[-1][0]], medians=metrics)

    def snapshot(self, proof):
        return dict(complete=proof.next_kind is None, next_record=proof.next_kind,
                    expected_windows=proof.batches, replicas=proof.replicas, slo_ms=proof.c["slo_ms"],
                    per_tenant=self.per_tenant, per_worker_model_calls=self.worker_calls,
                    resource_comparison=self.resource_comparison(),
                    sampled_peak=self.peaks, database=self.storage, sampled_wal_bytes=self.wal_bytes,
                    sampled_service_cpu_s=round(self.cpu_seconds, 3))


def verify(stream, allow_short=False, expected_sha256=None, watch=False, *, status=False):
    proof, previous, run_id, digest = Evidence(), ZERO, None, hashlib.sha256()
    stats = WindowStats() if status else None
    started = None
    for index, line in enumerate(iter(lambda: stream.readline((1 << 20) + 1), b"")):
        require(len(line) <= 1 << 20 and line.endswith(b"\n"), "truncated or oversized record")
        digest.update(line)
        row = json.loads(line)
        require(encode(row) == line.rstrip(b"\r\n"), "noncanonical evidence")
        if run_id is None:
            require(isinstance(row, dict) and "exercise_id" in row, "expected a chained steady soak report")
            run_id = row["exercise_id"]
            require(re.fullmatch("[0-9a-f]{32}", run_id), "invalid exercise ID")
        require(row["exercise_id"] == run_id and row["record_index"] == index and row["protocol"] == PROTOCOL and
                row["previous_sha256"] == previous, "mixed exercises or missing records")
        previous = row.pop("record_sha256")
        require(hashlib.sha256(encode(row)).hexdigest() == previous, "edited record")
        proof.accept(row)
        if stats:
            stats.observe(row)
        if watch and row["kind"] == "stack":
            started = time.monotonic_ns()
        if watch and row["kind"] == "window":
            # Observe arrival in the reader's process. Only transport jitter
            # can make a report early. Draining a window can make it late.
            behind = time.monotonic_ns() - started - proof.active
            require(-NS // 4 <= behind <= (proof.c["timeout"] + 30) * NS, "live arrival time disagrees")
    if proof.next_kind is not None:
        require(status and run_id is not None and not watch and expected_sha256 is None, "incomplete report")
        return dict(stats.snapshot(proof), qualified_72h=False, windows=proof.batch,
                    confirmed=proof.batch * proof.c["runs"], measured_seconds=round(proof.active / NS, 6),
                    prefix_sha256=digest.hexdigest(), exercise_id=run_id)
    require(expected_sha256 is None or expected_sha256 == digest.hexdigest(), "file digest mismatch")
    result = proof.totals()
    require(result["qualified_72h"] or allow_short, "diagnostic run only, 72 hours required")
    if watch:
        observed = time.monotonic_ns() - started
        require(not result["qualified_72h"] or observed >= FULL_SECONDS * NS, "live observation shorter than 72h")
        result["watched_seconds"] = round(observed / NS, 6)
    if stats:
        result.update(stats.snapshot(proof))
    return dict(result, sha256=digest.hexdigest(), exercise_id=run_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", help="original JSONL file or - for stdin")
    parser.add_argument("--allow-short", action="store_true", help="check diagnostic windows without 72h qualification")
    parser.add_argument("--sha256", help="verify against a separately retained digest of the original JSONL file")
    parser.add_argument("--watch", action="store_true", help="check live arrival cadence using a second monotonic clock")
    parser.add_argument("--status", action="store_true", help="report tenant and resource totals, exit 2 if unfinished")
    args = parser.parse_args()
    if args.watch and args.report != "-":
        parser.error("--watch requires a live pipe on stdin (-)")
    try:
        if args.report == "-":
            result = verify(sys.stdin.buffer, args.allow_short, args.sha256, args.watch, status=args.status)
        else:
            with open(args.report, "rb") as stream:
                result = verify(stream, args.allow_short, args.sha256, status=args.status)
        print(encode(result).decode())
        if args.status and not result["complete"]:
            sys.exit(2)
    except (KeyError, IndexError, TypeError, AttributeError, OSError, OverflowError, ValueError) as exc:
        message = str(exc) if type(exc) is ValueError else type(exc).__name__
        sys.exit("Rejected soak report: " + message)
