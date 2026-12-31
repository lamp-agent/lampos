"""In-memory protocol cases and an overlapping sender/drain regression."""

import contextlib
import hashlib
import io
import json
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

from runtime_capacity import parse
import runtime_capacity_soak as soak
from runtime_capacity_load import AGENT, TENANTS, Receipts, plan
import verify_runtime_soak as report
from verify_runtime_soak import NS, Journal, encode, stimulus, verify


def metric(n):
    p = {"p50": 1, "p95": 1, "p99": 1}
    return dict(offered=n, sent=n, accepted=n, confirmed=n, errors={}, error_fraction=0,
                within_slo_fraction=1.0, admission_ms=p, send_lag_ms=p, to_model_ms=p, end_to_end_ms=p)


def diagnostic():
    opts = parse(["--replicas", "2", "--runs", "5", "--rate", "1", "--soak-seconds", "10", "--skip-recovery"])
    binaries = {name: "1" * 64 for name in ("lamp-runtime", "lamp-gateway", "lamp-scheduler")}
    samples = dict.fromkeys(("pg_clients", "active_queries", "lock_waiters", "running", "queued", "outbox",
                             "runtime_rss_bytes", "gateway_rss_bytes", "scheduler_rss_bytes", "runner_rss_bytes"), 1)
    header = dict(trial=1, replicas=2, generation_sha256="2" * 64, database_bytes=100, volume_free_bytes=1 << 30)

    def mark(batch):
        now = 5 * batch * NS
        return dict(header, clock=dict(at_ns=now, boot_ns=now, wall_ns=now, pg_us=now // 1000,
                                       ready_checks=batch + 1, last_ready_ns=now, sample_gap_ns=NS // 4,
                                       ready_gap_ns=5 * NS),
                    valkey=dict(generation_sha256="3" * 64, maxmemory_policy="noeviction", maxmemory=20000,
                                uptime_in_seconds=now // NS, total_commands_processed=batch + 1,
                                connected_clients=1, evicted_keys=0, oom_errors=0))

    with contextlib.redirect_stdout(io.StringIO()) as stream:
        j = Journal()
        j.emit("config", **vars(opts), tenant_mix=[4, 1], model="scripted_stream", topology="single_host_loopback",
               pg_sample_period_ms=250, pg_pool_limit_per_runtime=6, session_cache_ttl_s=300, binaries_sha256=binaries)
        j.emit("stack", **mark(0), postgres=dict(version="170012"), data_mount="volume", cross_tenant_reads_denied=True)
        for b in (1, 2):
            start = (b - 1) * 5 * NS
            j.emit("window", **mark(b), **metric(5), batch=b, sample_count=20, live_seconds=5 * b,
                   first_send_ns=start + 10**6, last_send_ns=start + 4 * NS + 10**6, max_send_gap_ns=NS,
                   max_send_lag_ns=10**6, elapsed_s=5.0, confirmed_per_s=1.0, per_tenant=dict(hot=metric(4), quiet=metric(1)),
                   database=dict(runs=5, completed=5, outbox_rows=5, delivered=5), wal_bytes=1, service_cpu_s=1.0,
                   per_worker_model_calls={"runtime-0": 3, "runtime-1": 2}, serving_replicas=2,
                   sampled_peak=samples, final_sample=samples, passed=True, protocol_errors={}, failed_checks=[],
                   distinct_receipts=True, stimulus_sha256=stimulus(plan(b, 5, opts.seed)))
        j.emit("audit", **mark(3), passed=True, protocol_errors={}, expected_with_warmup=15, runs=15,
               outbox_rows=15, unfinished=0, undelivered=0)
        j.finish(True, "skipped")
        return stream.getvalue().encode()


def rechain(rows):
    """Exercise semantic checks even when a changed file has fresh checksums."""
    out = io.BytesIO()
    previous = "0" * 64
    for i, row in enumerate(rows):
        row.pop("record_sha256", None)
        row.update(record_index=i, previous_sha256=previous)
        previous = row["record_sha256"] = hashlib.sha256(encode(row)).hexdigest()
        out.write(encode(row) + b"\n")
    out.seek(0)
    return out


class SoakTest(unittest.TestCase):
    def test_status_is_a_prefix_until_the_final_record(self):
        data = diagnostic()
        rows = data.splitlines(keepends=True)
        for length, expected in enumerate(("stack", "window", "window", "audit", "summary"), 1):
            prefix = b"".join(rows[:length])
            status = verify(io.BytesIO(prefix), status=True)
            self.assertFalse(status["complete"] or status["qualified_72h"])
            self.assertEqual(status["next_record"], expected)
            self.assertEqual(status["windows"], min(2, max(0, length - 2)))
            self.assertEqual(status["prefix_sha256"], hashlib.sha256(prefix).hexdigest())
            self.assertNotIn("sha256", status)
            with self.assertRaisesRegex(ValueError, "incomplete"):
                verify(io.BytesIO(prefix), allow_short=True)
            with self.assertRaisesRegex(ValueError, "incomplete"):
                verify(io.BytesIO(prefix), status=True, expected_sha256=status["prefix_sha256"])
        with self.assertRaisesRegex(ValueError, "72 hours"):
            verify(io.BytesIO(data), status=True)
        for bad in (b"", data[:-1], b"".join(rows[:2] + rows[3:]), data.replace(b'"batch":1', b'"batch":3')):
            with self.assertRaises(ValueError):
                verify(io.BytesIO(bad), status=True)

    def test_status_aggregates_verified_windows_only(self):
        data = diagnostic()
        original = verify(io.BytesIO(data), allow_short=True)
        details = verify(io.BytesIO(data), allow_short=True, status=True, expected_sha256=original["sha256"])
        for key, value in original.items():
            self.assertEqual(details[key], value)
        self.assertTrue(details["complete"])
        self.assertFalse(details["qualified_72h"])
        self.assertEqual(details["per_worker_model_calls"], {"runtime-0": 6, "runtime-1": 4})
        self.assertEqual(details["per_tenant"]["quiet"]["confirmed"], 2)
        self.assertEqual(details["per_tenant"]["hot"]["confirmed"], 8)
        self.assertEqual(details["sampled_wal_bytes"], 2)
        self.assertEqual(details["sampled_service_cpu_s"], 2)
        rows = list(map(json.loads, data.splitlines()))
        rows[2]["per_tenant"]["quiet"]["end_to_end_ms"]["p99"] = 9
        rows[3]["per_tenant"]["quiet"]["end_to_end_ms"]["p99"] = 2
        rows[2]["sampled_peak"]["pg_clients"] = 15
        details = verify(rechain(rows), allow_short=True, status=True)
        self.assertEqual(details["per_tenant"]["quiet"]["max_window_p99_ms"], 9)
        self.assertEqual(details["sampled_peak"]["pg_clients"], 15)
        self.assertIsNone(details["resource_comparison"])

    def test_resource_comparison_uses_disjoint_blocks_after_warmup(self):
        row = json.loads(diagnostic().splitlines()[2])
        stats = report.WindowStats()
        for i in range(1, 49):
            row["batch"] = i
            row["sampled_peak"]["runtime_rss_bytes"] = 100_000
            row["final_sample"]["runtime_rss_bytes"] = 90_000 if i <= 12 or i == 19 else i * 100
            row["valkey"]["used_memory"] = 100 - i
            if i == 25:
                del row["valkey"]["used_memory"]
            stats.observe(row)
            if i < 36:
                self.assertIsNone(stats.resource_comparison())
            if i == 36:
                comparison = stats.resource_comparison()
                self.assertEqual(comparison["recent_windows"], [25, 36])
                self.assertNotIn("valkey_used_bytes", comparison["medians"])
        self.assertEqual((len(stats.early), len(stats.recent)), (12, 12))
        comparison = stats.resource_comparison()
        self.assertEqual(comparison["early_windows"], [13, 24])
        self.assertEqual(comparison["recent_windows"], [37, 48])
        self.assertEqual(comparison["medians"]["runtime_rss_bytes"],
                         dict(early=1900, recent=4250, change=2350))
        self.assertEqual(comparison["medians"]["valkey_used_bytes"]["change"], -24)

    def test_only_full_duration_qualifies(self):
        self.assertEqual(report.FULL_SECONDS, 259200)
        short = diagnostic()
        with self.assertRaisesRegex(ValueError, "72 hours"):
            verify(io.BytesIO(short))
        result = verify(io.BytesIO(short), allow_short=True, expected_sha256=hashlib.sha256(short).hexdigest())
        self.assertFalse(result["qualified_72h"])
        self.assertEqual(result["confirmed"], 10)
        with patch.object(report, "FULL_SECONDS", 10):
            self.assertTrue(verify(io.BytesIO(diagnostic()))["qualified_72h"])

    def test_missing_windows_restarts_concatenation_and_plain_edits(self):
        raw = diagnostic()
        rows = list(map(json.loads, raw.splitlines()))
        for stream in (io.BytesIO(raw + raw), io.BytesIO(raw[:-5]), io.BytesIO(raw.replace(b'"runs":5', b'"runs":6')),
                       rechain(rows[:2] + rows[3:]), rechain(rows[:-1]), rechain(rows[:3] + rows[2:])):
            with self.assertRaises(ValueError):
                verify(stream, allow_short=True)
        with self.assertRaisesRegex(ValueError, "digest"):
            verify(io.BytesIO(raw), allow_short=True, expected_sha256="f" * 64)

    def test_live_witness_rejects_accelerated_or_delayed_replay(self):
        raw = diagnostic()
        for times in ((0, NS), (0, 200 * NS)):
            with patch.object(report.time, "monotonic_ns", side_effect=times), self.assertRaisesRegex(
                    ValueError, "arrival"):
                verify(io.BytesIO(raw), allow_short=True, watch=True)
        with patch.object(report.time, "monotonic_ns", side_effect=(0, 5 * NS, 10 * NS, 11 * NS)):
            self.assertEqual(verify(io.BytesIO(raw), allow_short=True, watch=True)["watched_seconds"], 11)

    def test_recomputed_hashes_do_not_override_clock_or_delivery_checks(self):
        for index, key, bad in ((0, "soak_seconds", 259200), (2, "generation_sha256", "4" * 64),
                                (2, "clock.at_ns", 259200 * NS), (2, "live_seconds", 259200),
                                (2, "clock.boot_ns", 30 * NS), (2, "sample_count", 1),
                                (2, "clock.ready_gap_ns", 20 * NS), (2, "max_send_lag_ns", 3 * NS),
                                (2, "valkey.evicted_keys", 1), (4, "valkey.oom_errors", 1),
                                (2, "valkey.generation_sha256", "5" * 64),
                                (3, "per_tenant.quiet.confirmed", 0), (3, "database.delivered", 4),
                                (3, "exercise_id", "a" * 32), (4, "outbox_rows", 16), (5, "qualified_72h", True)):
            with self.subTest(field=key):
                rows = list(map(json.loads, diagnostic().splitlines()))
                target = rows[index]
                fields = key.split(".")
                for part in fields[:-1]:
                    target = target[part]
                target[fields[-1]] = bad
                with self.assertRaises(ValueError):
                    verify(rechain(rows), allow_short=True)

    def test_late_delivery_cannot_be_reclassified_by_a_delayed_observer(self):
        rows = list(plan(1, 5, 4))
        receiver = Receipts({}, ["runtime-0"], 0)
        receiver.begin(rows)
        for q in rows:
            q.event, q.received = {"type": "completed"}, 2
        receiver.drain_batch(rows, 1)
        self.assertEqual({q.error for q in rows}, {"no_callback"})

    def test_next_admission_does_not_wait_for_previous_receipts(self):
        opts = parse(["--replicas", "1", "--runs", "5", "--rate", "10", "--soak-seconds", "1"])
        receiver = Receipts({}, ["runtime-0"], 0)
        second = threading.Event()
        rows = []
        observer = MagicMock()
        observer.query.return_value = dict(runs=15, outbox_rows=15, unfinished=0, undelivered=0)
        observer.measure.side_effect = lambda _: contextlib.nullcontext([dict(wal=1, cpu_ticks=1)] * 2)
        observer.settle.return_value = dict(runs=5, completed=5, outbox_rows=5, delivered=5)

        def submit(_, __, q):
            q.sent = q.ack = q.model_start = time.monotonic()
            if q.ticket == "case-1-4":
                self.assertTrue(second.wait(1))
            if q.ticket == "case-2-0":
                second.set()
            with receiver.changed:
                q.worker, q.run, q.session = "runtime-0", q.ticket, q.ticket
                q.event = dict(event_id=q.ticket, app_id=q.tenant, agent_id=AGENT, external_session_key=q.ticket,
                               trigger_external_message_id=q.ticket, run_id=q.run, session_id=q.session,
                               event_type="run.completed", payload=dict(text="Completed " + q.ticket))
                q.received = time.monotonic()
                receiver.changed.notify_all()

        with patch.object(soak, "Monitor") as cls, patch.object(soak, "submit", submit), \
                patch.object(soak, "attach_samples"), patch.object(soak, "free_bytes"):
            monitor = cls.return_value
            monitor.origin, monitor.db = time.monotonic_ns(), observer
            monitor.mark.side_effect = lambda: dict(clock={"at_ns": time.monotonic_ns() - monitor.origin})
            self.assertTrue(soak.exercise("", dict.fromkeys(TENANTS), receiver, observer, {},
                                          opts, lambda kind, **kw: rows.append((kind, kw))), rows)
        self.assertEqual([kind for kind, _ in rows], ["stack", "window", "window", "audit"])
        self.assertEqual(receiver.rows, {})
        self.assertEqual(sum(row["confirmed"] for kind, row in rows if kind == "window"), 10)


if __name__ == "__main__":
    unittest.main()
