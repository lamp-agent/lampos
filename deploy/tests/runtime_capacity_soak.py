"""One uninterrupted admission schedule with independent, bounded receipt checks."""

from collections import deque
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import threading
import time

from golden_services import docker
from phase4_recovery import base, check, status
from runtime_capacity_load import attach_samples, gate, plan, submit
from verify_runtime_soak import MAX_READY_GAP, MAX_SAMPLE_GAP, NS, encode, slots, stimulus


def free_bytes(service):
    line = docker("exec", service, "df", "-Pk", "/var/lib/postgresql/data", timeout=10).splitlines()[-1]
    available = int(line.split()[-3]) * 1024
    check(available >= 512 << 20, "low space on the PostgreSQL volume")
    return available


class Monitor:
    """Track readiness and generation independently of successful admissions."""

    def __init__(self, observer):
        self.db = observer
        mounts = json.loads(docker("inspect", "--format", "{{json .Mounts}}", observer.service))
        check(any(m["Type"] == "volume" and m["Destination"] == "/var/lib/postgresql/data" for m in mounts),
              "expected a disk-backed private PostgreSQL volume")
        self.available = free_bytes(observer.service)
        self.space_checked = 0
        self.processes = self.births()
        self.check_ready()
        self.ready_checks = 1
        self.last_ready = self.last_sample = self.ready_gap = self.sample_gap = 0
        self.origin = self.generation = None

    def births(self):
        ids = {}
        for name, proc in self.db.procs.items():
            check(proc.poll() is None, "a service exited")
            # PID plus process start ticks and the boot ID distinguish PID reuse.
            ids[name] = (proc.pid, Path(f"/proc/{proc.pid}/stat").read_text().split()[21])
        return ids

    def volume(self, at_ns):
        # The verifier owns this probe. Docker startup latency must not
        # pause the sender or charge the workload for the observer's I/O.
        if at_ns - self.space_checked >= 600 * NS:
            self.available = free_bytes(self.db.service)
            self.space_checked = at_ns
        return self.available

    def check_ready(self):
        check(self.processes == self.births(), "service generation changed")
        for name, port in self.db.addresses.items():
            check(status(base(port) + "/readyz", timeout=2) == 200, f"{name} failed readiness")

    def sample(self):
        if time.monotonic_ns() - self.origin - self.last_ready >= 5 * NS:
            self.check_ready()
            now = time.monotonic_ns() - self.origin
            self.ready_checks += 1
            self.ready_gap = max(self.ready_gap, now - self.last_ready)
            self.last_ready = now
        now = time.monotonic_ns() - self.origin
        self.sample_gap = max(self.sample_gap, now - self.last_sample)
        self.last_sample = now
        check(self.sample_gap <= MAX_SAMPLE_GAP and self.ready_gap <= MAX_READY_GAP, "monitor interrupted")

    def mark(self):
        pg = self.db.query("""
            SELECT json_build_object('system', system_identifier::text,
                'start', pg_postmaster_start_time(), 'observer', pg_backend_pid(),
                'database_bytes', pg_database_size(current_database()),
                'pg_us', (extract(epoch FROM clock_timestamp())*1000000)::bigint)
            FROM pg_control_system()""")
        cache = self.db.valkey()
        identity = (Path("/proc/sys/kernel/random/boot_id").read_text(), self.births(),
                    pg["system"], pg["start"], pg["observer"], cache["generation_sha256"])
        generation = hashlib.sha256(encode(identity)).hexdigest()
        now = time.monotonic_ns()
        if self.origin is None:
            self.origin, self.generation = now, generation
        check(generation == self.generation, "service or storage generation changed")
        return dict(generation_sha256=generation, valkey=cache, database_bytes=pg["database_bytes"],
                    clock=dict(at_ns=now - self.origin, boot_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME),
                               wall_ns=time.time_ns(), pg_us=pg["pg_us"], ready_checks=self.ready_checks,
                               last_ready_ns=self.last_ready, sample_gap_ns=self.sample_gap, ready_gap_ns=self.ready_gap))


def until_ns(deadline):
    while (delay := deadline - time.monotonic_ns()) > 0:
        time.sleep(delay / NS)


def issue(pool, permits, api, headers, rows, origin, rate, first_slot):
    futures = []
    for i, q in enumerate(rows):
        due = origin + (first_slot + i) * NS // rate
        q.due = due / NS
        until_ns(due)
        if not permits.acquire(blocking=False):
            q.error = "client_overflow"
            continue
        future = pool.submit(submit, api, headers[q.tenant], q)
        future.add_done_callback(lambda _: permits.release())
        futures.append(future)
    until_ns(origin + (first_slot + len(rows)) * NS // rate)
    return futures


def finish_window(batch, rows, futures, record, monitor, evidence, opts, output):
    """Drain and check SQL while the next window is already admitting traffic."""
    start = (monitor.origin + (batch - 1) * opts.runs * NS // opts.rate) / NS
    end = (monitor.origin + batch * opts.runs * NS // opts.rate) / NS
    deadline = end + opts.timeout
    for future in futures:
        future.result(timeout=max(0, deadline - time.monotonic()))
    evidence.drain_batch(rows, deadline)
    # Exclude time queued behind a previous audit. A delivery after the
    # absolute deadline still counts as a failure, even if already present.
    completed = max([end] + [max(q.received, q.ack) for q in rows])
    if any(not q.error and q.ack > deadline for q in rows):
        raise TimeoutError("HTTP receipt missed the window deadline")
    counts = monitor.db.settle(rows)
    result = evidence.retire(rows, completed - start, opts.slo_ms)
    first_slot = (batch - 1) * opts.runs
    sent = [(i, round(q.sent * NS) - monitor.origin) for i, q in enumerate(rows) if q.sent]
    sends = sorted(t for _, t in sent)
    lag = max((t - (first_slot + i) * NS // opts.rate for i, t in sent), default=0)
    result.update(record, database=counts, stimulus_sha256=stimulus(rows), max_send_lag_ns=lag,
                  volume_free_bytes=monitor.volume(record["clock"]["at_ns"]),
                  max_send_gap_ns=max((b - a for a, b in zip(sends, sends[1:])), default=0),
                  first_send_ns=min(sends, default=0), last_send_ns=max(sends, default=0))
    gate(result, opts, len(evidence.nodes))
    output("window", batch=batch, trial=1, replicas=len(evidence.nodes),
           live_seconds=round(record["clock"]["at_ns"] / NS, 3), **result)
    return result["passed"]


def exercise(api, headers, evidence, observer, pg, opts, output):
    monitor = Monitor(observer)
    replicas = len(evidence.nodes)
    total = slots(opts.soak_seconds, opts.rate, opts.runs)
    permits = threading.BoundedSemaphore(opts.clients)
    pending = deque()
    evidence.begin([])
    output("stack", trial=1, replicas=replicas, postgres=pg, data_mount="volume",
           volume_free_bytes=monitor.available, cross_tenant_reads_denied=True, **monitor.mark())
    with ThreadPoolExecutor(opts.clients) as sender, ThreadPoolExecutor(1) as verifier:
        for first in range(0, total, opts.runs):
            while pending and pending[0].done():
                if not pending.popleft().result():
                    return False
            # Never turn slow verification into an unbounded in-memory queue.
            check(len(pending) < min(256, 24000 // opts.runs), "receipt verifier overloaded")
            batch = first // opts.runs + 1
            rows = list(plan(batch, opts.runs, opts.seed))
            evidence.register(rows)
            with observer.measure(monitor.sample) as samples:
                futures = issue(sender, permits, api, headers, rows, monitor.origin, opts.rate, first)
            record = monitor.mark()
            attach_samples(record, samples)
            pending.append(verifier.submit(finish_window, batch, rows, futures, record, monitor, evidence, opts, output))
        if not all(f.result() for f in pending):
            return False

    # A single full scan after the measured slots catches extra work. Allow
    # more time than a live sample for hundreds of thousands of retained rows.
    counts = observer.query("""SELECT json_build_object(
        'runs', (SELECT count(*) FROM agent_runs),
        'unfinished', (SELECT count(*) FROM agent_runs WHERE status<>'COMPLETED'),
        'outbox_rows', (SELECT count(*) FROM outbox_events),
        'undelivered', (SELECT count(*) FROM outbox_events WHERE state<>'DELIVERED'))""", timeout=180)
    monitor.check_ready()
    final = monitor.mark()
    expected = total + 5
    passed = (counts["runs"] == counts["outbox_rows"] == expected and
              counts["unfinished"] == counts["undelivered"] == 0 and not evidence.violations)
    output("audit", trial=1, replicas=replicas, expected_with_warmup=expected, passed=passed,
           volume_free_bytes=free_bytes(observer.service), protocol_errors=dict(evidence.violations), **final, **counts)
    return passed
