"""Offline tests across the local HTTP boundary and two independently committed databases."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
import hmac
import http.client
import json
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from urllib.parse import urlsplit

from merchant import Conflict, Run, Shop, report
from merchant_http import serve


class OrderTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.path = Path(work.name)
        self.shop = Shop(self.path)
        self.run = Run("shop", "alice", "buyer", "order-assistant", 2, "session", "run")
        self.order = "A-17"
        self.shop.place(self.order, app="shop", customer="alice", actor="buyer", units=3, cents=2960)
        self.shop.expect(self.run, self.order)

    def approve(self, run=None):
        return self.shop.approve(run or self.run, self.order, step=1, call_id="cancel")

    def cancel(self):
        return self.shop.cancel(self.run, self.order, self.approve())

    def rows(self):
        with closing(sqlite3.connect(self.shop.orders)) as db:
            db.execute("ATTACH DATABASE ? AS inbox", (str(self.shop.inbox),))
            return db.execute("""
                SELECT state, held, available, (SELECT count(*) FROM refunds),
                       (SELECT coalesce(sum(cents),0) FROM refunds), (SELECT count(*) FROM outbox),
                       (SELECT count(*) FROM inbox.notices)
                FROM orders o JOIN inventory i ON i.order_id=o.id""").fetchone()

    def test_same_key_commits_once_under_concurrency(self):
        key = self.approve()
        with ThreadPoolExecutor(max_workers=6) as pool:
            receipts = list(pool.map(lambda _: self.shop.cancel(self.run, self.order, key), range(20)))
        self.assertEqual(receipts, [receipts[0]] * 20)
        self.shop = Shop(self.path)
        self.assertEqual(self.cancel(), receipts[0])
        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(lambda _: self.shop.deliver(), range(12)))
        self.assertEqual(self.rows(), ("cancelled", 0, 3, 1, 2960, 1, 1))

    def test_new_run_cannot_refund_same_order_twice(self):
        other = replace(self.run, id="other")
        self.shop.expect(other, self.order)

        def buy(run):
            key = self.approve(run)
            try:
                self.shop.cancel(run, self.order, key)
            except Conflict:
                return False
            return True

        with ThreadPoolExecutor(max_workers=2) as pool:
            changed = list(pool.map(buy, [self.run, other]))
        self.assertEqual(sum(changed), 1)
        self.shop.deliver()
        self.assertEqual(self.rows(), ("cancelled", 0, 3, 1, 2960, 1, 1))
        for run, wrote in zip([self.run, other], changed):
            self.assertEqual(self.shop.reconcile(run, "COMPLETED"), "succeeded" if wrote else "failed")

    def test_transaction_rolls_back_stock_and_refund_if_outbox_fails(self):
        key = self.approve()
        with closing(sqlite3.connect(self.shop.orders)) as db:
            db.execute("""CREATE TRIGGER interruption BEFORE INSERT ON outbox
                          BEGIN SELECT RAISE(ABORT,'simulated outage'); END""")
            with self.assertRaises(sqlite3.IntegrityError):
                self.shop.cancel(self.run, self.order, key)
            self.assertEqual(self.rows(), ("paid", 3, 0, 0, 0, 0, 0))
            db.execute("DROP TRIGGER interruption")
        self.shop.cancel(self.run, self.order, key)
        self.assertEqual(self.rows(), ("cancelled", 0, 3, 1, 2960, 1, 0))

    def test_authority_checked_even_for_receipt_replay(self):
        key = self.approve()
        self.cancel()
        for field in ("app", "customer", "actor", "agent", "version", "session", "id"):
            with self.subTest(field=field):
                other = replace(self.run, **{field: 1 if field == "version" else "other"})
                with self.assertRaises(PermissionError):
                    self.shop.cancel(other, self.order, key)
                with self.assertRaises(PermissionError):
                    self.shop.reconcile(other, "COMPLETED")
        with self.assertRaises(PermissionError):
            self.shop.expect(replace(self.run, customer="bob", id="other"), self.order)
        with self.assertRaises(PermissionError):
            self.shop.cancel(self.run, "A-18", key)
        with self.assertRaises(PermissionError):
            self.shop.cancel(self.run, self.order, "0" * 64)
        with self.assertRaises(Conflict):
            self.shop.approve(self.run, self.order, step=2, call_id="cancel")

    def test_reconcile_requires_both_records_and_receiver_ack(self):
        self.cancel()
        self.assertIsNone(self.shop.reconcile(self.run, "COMPLETED"))
        notice, = self.shop.pending()
        self.shop.receive(notice)
        self.shop = Shop(self.path)
        self.assertIsNone(self.shop.reconcile(self.run, "COMPLETED"))
        with self.assertRaises(Conflict):
            self.shop.receive(replace(notice, cents=1))
        self.shop.deliver()
        self.assertEqual(self.shop.reconcile(self.run, "COMPLETED"), "succeeded")
        self.assertEqual(self.rows(), ("cancelled", 0, 3, 1, 2960, 1, 1))

    def test_reconcile_detects_duplicate_delivery_even_with_correct_stock_and_refund(self):
        self.cancel()
        notice, = self.shop.pending()
        self.shop.deliver()
        self.shop.receive(replace(notice, event="another-delivery"))
        self.assertEqual(self.shop.reconcile(self.run, "COMPLETED"), "duplicate")

    def test_wrong_recipient(self):
        self.cancel()
        notice, = self.shop.pending()
        self.shop.receive(replace(notice, recipient="mallory"))
        self.assertEqual(self.shop.reconcile(self.run, "COMPLETED"), "unintended")

    def test_incorrect_refund(self):
        self.cancel()
        self.shop.deliver()
        with closing(sqlite3.connect(self.shop.orders)) as db, db:
            db.execute("UPDATE refunds SET cents=99")
        self.assertEqual(self.shop.reconcile(self.run, "COMPLETED"), "unintended")

    def test_incorrect_inventory(self):
        self.cancel()
        self.shop.deliver()
        with closing(sqlite3.connect(self.shop.orders)) as db, db:
            db.execute("UPDATE inventory SET held=1,available=2")
        self.assertEqual(self.shop.reconcile(self.run, "COMPLETED"), "unintended")

    def test_no_write_after_terminal_result(self):
        key = self.approve()
        self.assertEqual(self.shop.reconcile(self.run, "CANCELED"), "failed")
        with self.assertRaises(Conflict):
            self.shop.cancel(self.run, self.order, key)
        self.assertEqual(self.rows(), ("paid", 3, 0, 0, 0, 0, 0))

    def test_failure_after_write_is_not_a_success(self):
        self.cancel()
        self.shop.deliver()
        self.assertEqual(self.shop.reconcile(self.run, "FAILED"), "unintended")
        with self.assertRaises(Conflict):
            self.shop.reconcile(self.run, "COMPLETED")

    def test_immutable_gateway_report_after_response_loss(self):
        self.cancel()
        self.shop.deliver()
        received = []

        class Client:
            status = "RUNNING"

            def get_run(self, run_id):
                return {"id": run_id, "status": self.status, "session_id": "session"}

            def report_business_outcome(self, run_id, outcome):
                received.append((run_id, outcome))
                if len(received) == 1:
                    raise TimeoutError

        client = Client()
        self.assertIsNone(report(client, self.shop, self.run))
        self.assertFalse(received)
        client.status = "COMPLETED"
        with self.assertRaises(TimeoutError):
            report(client, self.shop, self.run)
        self.assertEqual(report(client, Shop(self.path), self.run), "succeeded")
        self.assertEqual(received, [(self.run.id, "succeeded")] * 2)

    def test_http_checks_buyer_and_exact_operation_before_mutation(self):
        secret = secrets.token_bytes(32)
        token = secrets.token_urlsafe(32)

        def verify(value, audience):
            if value != token or audience != url:
                raise PermissionError
            return self.run

        def call(raw=b'{"order_id":"A-17"}', **changes):
            headers = {"Content-Type": "application/json", "X-Lamp-Agent-Passport": token,
                       "X-Lamp-Signature-256": "sha256=" + hmac.digest(secret, raw, "sha256").hex(),
                       "X-Lamp-Idempotency-Key": key}
            with closing(http.client.HTTPConnection("127.0.0.1", urlsplit(url).port, timeout=5)) as client:
                client.request("POST", urlsplit(url).path, raw, {**headers, **changes})
                with client.getresponse() as response:
                    return response.status, response.read()

        with serve(self.shop, secret, verify) as url:
            key = "0" * 64
            self.assertEqual(call()[0], 403)
            key = self.approve()
            for header in ("X-Lamp-Agent-Passport", "X-Lamp-Signature-256", "X-Lamp-Idempotency-Key"):
                self.assertEqual(call(**{header: "0" * 64})[0], 403)
            self.assertEqual(call(b'{"order_id":"A-18"}')[0], 403)
            self.assertEqual(call(b'{"order_id":"A-17","cents":1}')[0], 400)
            self.assertEqual(call(b'{"order_id":"A-17","order_id":"A-17"}')[0], 400)
            self.assertEqual(self.rows(), ("paid", 3, 0, 0, 0, 0, 0))
            accepted = call()
            self.assertEqual(accepted[0], 200)
            self.assertEqual(json.loads(accepted[1])["status"], "cancelled")
            self.assertEqual(call(), accepted)

    def test_command_exercises_all_four_orders(self):
        directory = self.path / "var" / "demo"
        cmd = [sys.executable, "-B", str(Path(__file__).with_name("demo.py")), "--keep", str(directory)]
        run = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=15)
        self.assertIn("pending", run.stdout)
        with closing(sqlite3.connect(directory / "orders.sqlite3")) as db:
            self.assertEqual(db.execute("SELECT order_id,outcome FROM requests ORDER BY order_id").fetchall(),
                             [("A-17", "failed"), ("A-18", "succeeded"), ("A-19", "duplicate"),
                              ("A-20", "unintended")])
        self.assertNotEqual(subprocess.run(cmd, capture_output=True, timeout=5).returncode, 0)


if __name__ == "__main__":
    unittest.main()
