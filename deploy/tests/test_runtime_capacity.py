"""Fast protocol checks. The integration gate uses real isolated processes."""

import contextlib
import hashlib
import hmac
import io
import json
import os
import unittest
from unittest.mock import patch

from runtime_capacity import PROTOCOL, ensure_local, gate, parse, stimulus, trials
from runtime_capacity_load import AGENT, TENANTS, Receipts, metrics, percentiles, plan, summarize
from summarize_runtime_capacity import render


class CapacityTest(unittest.TestCase):
    def setUp(self):
        self.rows = list(plan(1, 5, 701))
        self.keys = {k: k + "-signer" for k in TENANTS}
        self.evidence = Receipts(self.keys, ["node-0", "node-1"], 1)
        self.evidence.begin(self.rows)
        for i, q in enumerate(self.rows):
            q.due, q.sent, q.ack = 1, 1.1, 1.15
            q.session, q.run = f"session-{i}", f"run-{i}"
            with patch("runtime_capacity_load.time.monotonic", return_value=1.2):
                self.assertEqual(self.infer(q), q.ticket)
            body = {"event_id": f"event-{i}", "app_id": q.tenant, "agent_id": AGENT,
                    "trigger_external_message_id": q.ticket, "external_session_key": q.ticket,
                    "session_id": q.session, "run_id": q.run, "event_type": "run.completed",
                    "payload": {"text": "Completed " + q.ticket}}
            with patch("runtime_capacity_load.time.monotonic", return_value=1.5):
                self.assertEqual(self.receive(q, body, self.keys[q.tenant]), 204)

    def infer(self, q):
        return self.evidence.execution({"model": "node-0", "messages": [{"role": "user", "content": q.ticket}]})

    def receive(self, q, event, key):
        raw = json.dumps(event).encode()
        headers = {"X-Lamp-Event-ID": event["event_id"],
                   "X-Lamp-Signature-256": "sha256=" + hmac.new(key.encode(), raw, hashlib.sha256).hexdigest()}
        return self.evidence.receive("/events/" + q.tenant, headers, raw)

    def summary(self):
        return summarize(self.rows, 2, 500, self.evidence)

    def report(self):
        cfg = parse(["--runs", "5", "--replicas", "1,2", "--rounds", "2", "--require-all-workers"])
        names = ("lamp-gateway", "lamp-runtime", "lamp-scheduler")
        records = [dict(kind="config", **vars(cfg), model="scripted_stream", topology="single_host_loopback",
                        tenant_mix=[4, 1], binaries_sha256=dict.fromkeys(names, "1" * 64))]
        for trial, replicas in trials(cfg):
            header = dict(trial=trial, replicas=replicas)
            cache = dict(version="8.0.0", generation_sha256="2" * 64)
            records.append(dict(header, kind="stack", cross_tenant_reads_denied=True, valkey=cache,
                                postgres=dict(version="170012", max_connections=100)))
            calls = {"runtime-0": 5} if replicas == 1 else {"runtime-0": 2, "runtime-1": 3}
            records.append(dict(self.summary(), **header, kind="window", batch=1, serving_replicas=replicas,
                                per_worker_model_calls=calls, stimulus_sha256=stimulus(self.rows), failed_checks=[],
                                database=dict(runs=5, completed=5, outbox_rows=5, delivered=5), valkey=cache,
                                sampled_peak=dict(queued=1, outbox=2, pg_clients=7, runtime_rss_bytes=100 << 20),
                                sample_count=10, service_cpu_s=trial))
            records.append(dict(header, kind="audit", runs=10, outbox_rows=10, expected_with_warmup=10, passed=True))
        records.append(dict(kind="recovery", signal="SIGKILL", trigger="TOOL_DISPATCHING",
                            review="uncertain_side_effect_recovery", epochs=[1, 2, 3], committed_effects=1,
                            to_recovery_review_ms=4012, wire_attempts=2, total_credits=7, passed=True))
        records.append(dict(kind="summary", recovery="passed", passed=True, qualified_72h=False))
        return records

    def test_capacity_report_requires_complete_matching_rounds(self):
        def output(records):
            return render(b"".join(json.dumps(dict(r, protocol=PROTOCOL)).encode() + b"\n" for r in records))

        report = output(self.report())
        self.assertIn("| 2 | 2 | 10 / 10 | 2.50 | 500.0 / 500.0 / 500.0 | 100.0% | 7 | 1 | 2 | 100.0 | 1.50 |", report)
        self.assertIn("4012.0 ms", report)
        for index, field, changed in [(0, "soak_seconds", 60), (1, "cross_tenant_reads_denied", False),
                                      (2, "stimulus_sha256", "3" * 64), (3, "runs", 5), (4, "trial", 2),
                                      (5, "serving_replicas", 1), (8, "failed_checks", ["worker_coverage"]),
                                      (11, "confirmed", 4), (-2, "committed_effects", 2), (-1, "passed", False)]:
            with self.subTest(field=field):
                records = self.report()
                records[index][field] = changed
                with self.assertRaises(ValueError):
                    output(records)
        for rows in [self.report()[:-1], self.report() * 2]:
            with self.assertRaises(ValueError):
                output(rows)

    def test_fixed_stimulus_and_alternating_order(self):
        self.assertEqual(list(plan(1, 50, 701)), list(plan(1, 50, 701)))
        self.assertEqual(sum(q.tenant == "hot" for q in plan(1, 50, 701)), 40)
        opts = parse(["--replicas", "1,2,4", "--rounds", "2"])
        self.assertEqual(list(trials(opts)), [(1, 1), (1, 2), (1, 4), (2, 4), (2, 2), (2, 1)])

    def test_limits(self):
        for args in (["--runs", "11"], ["--rate", "0"], ["--clients", "-1"], ["--replicas", "0"],
                     ["--replicas", "1,1"], ["--soak-seconds", "120"],
                     ["--replicas", "1", "--soak-seconds", "259200", "--rate", "8"],
                     ["--replicas", "2", "--rounds", "2", "--soak-seconds", "120"]):
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                parse(args)
        with patch.dict(os.environ, {"DOCKER_HOST": "tcp://docker.invalid:2376"}), \
                patch("runtime_capacity.docker", return_value="unix:///var/run/docker.sock"), \
                self.assertRaises(AssertionError):
            ensure_local()

    def test_same_delivery_counted_once(self):
        q = self.rows[0]
        self.assertEqual(self.receive(q, q.event, self.keys[q.tenant]), 204)
        r = self.summary()
        self.assertTrue(r["passed"])
        self.assertEqual(r["confirmed"], 5)
        self.assertEqual(r["confirmed_per_s"], 2.5)
        self.assertEqual(r["replayed_deliveries"], 1)
        self.assertEqual(r["per_worker_model_calls"], {"node-0": 5, "node-1": 0})

    def test_cross_tenant_or_changed_receipt_fails(self):
        q = self.rows[0]
        other = next(k for k in TENANTS if k != q.tenant)
        self.assertEqual(self.receive(q, q.event, self.keys[other]), 403)
        self.assertEqual(self.receive(q, {**q.event, "event_id": "other"}, self.keys[q.tenant]), 409)
        self.assertFalse(self.summary()["passed"])

    def test_receipt_after_drain_deadline_stays_failed(self):
        q = self.rows[0]
        event, q.event = q.event, None
        self.evidence.drain(0)
        self.assertEqual(self.receive(q, event, self.keys[q.tenant]), 204)
        r = self.summary()
        self.assertEqual(r["errors"], {"no_callback": 1})
        self.assertEqual(r["confirmed"], 4)
        self.assertFalse(r["passed"])

    def test_duplicate_inference_and_duplicate_run_are_visible(self):
        q, other = self.rows[:2]
        self.infer(q)
        self.assertEqual(self.summary()["protocol_errors"], {"repeated_inference": 1})
        q.run = q.event["run_id"] = other.run
        self.assertFalse(self.summary()["distinct_receipts"])

    def test_dropped_work_cannot_improve_slo(self):
        quiet = next(q for q in self.rows if q.tenant == "quiet")
        quiet.event = None
        quiet.ack, quiet.sent, quiet.run, quiet.session = 0, 0, "", ""
        quiet.error = "client_overflow"
        r = self.summary()
        self.assertFalse(r["passed"])
        self.assertEqual(r["error_fraction"], 0.2)
        self.assertEqual(r["within_slo_fraction"], 0.8)
        self.assertEqual(r["jain_within_slo"], 0.5)
        self.assertIsNone(r["per_tenant"]["quiet"]["end_to_end_ms"])
        self.assertIsNone(summarize(self.rows, 2, 100, self.evidence)["jain_within_slo"])
        r["database"] = {"completed": 4, "delivered": 4}
        gate(r, parse(["--runs", "5"]), 2)
        self.assertEqual(r["failed_checks"], ["receipts"])

    def test_expected_reply_must_match_business_input(self):
        q = self.rows[0]
        q.event["payload"]["text"] = "Completed a different ticket"
        self.assertEqual(q.result(), "wrong_reply")
        q.event["run_id"] = "another-run"
        self.assertEqual(q.result(), "correlation")
        q.event = None
        self.assertEqual(metrics([q], 500)["errors"], {"no_callback": 1})

    def test_per_tenant_and_worker_gates(self):
        quiet = next(q for q in self.rows if q.tenant == "quiet")
        quiet.received += 0.01
        r = self.summary()
        r["database"] = {"completed": 5, "delivered": 4}
        gate(r, parse(["--runs", "5", "--min-on-time", "50", "--require-all-workers"]), 2)
        self.assertFalse(r["passed"])
        self.assertEqual(r["failed_checks"], ["database", "tenant_slo", "worker_coverage"])

    def test_nearest_rank(self):
        self.assertEqual(percentiles(x / 1000 for x in range(1, 101)), {"p50": 50, "p95": 95, "p99": 99})
        self.assertIsNone(percentiles([]))


if __name__ == "__main__":
    unittest.main()
