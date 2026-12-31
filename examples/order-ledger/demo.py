"""Cancel a paid order over loopback, lose two acknowledgments and check the records."""
from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import replace
import hmac
import http.client
import json
from pathlib import Path
import secrets
import sqlite3
import tempfile
from urllib.parse import urlsplit

from merchant import Run, Shop
from merchant_http import Cancellation, serve


class LostReply(Cancellation):
    def send_receipt(self, receipt):
        # The merchant committed. Close this connection before returning the result.
        self.close_connection = True


def post(url, args, key, secret, passport):
    dest = urlsplit(url)
    body = json.dumps(args).encode()
    headers = {"Content-Type": "application/json", "X-Lamp-Idempotency-Key": key,
               "X-Lamp-Signature-256": "sha256=" + hmac.digest(secret, body, "sha256").hex(),
               "X-Lamp-Agent-Passport": passport}
    with closing(http.client.HTTPConnection(dest.hostname, dest.port, timeout=5)) as conn:
        conn.request("POST", dest.path, body, headers)
        with conn.getresponse() as response:
            if response.status != 200:
                raise RuntimeError(f"Merchant declined the order (HTTP {response.status})")
            return json.load(response)


def show(shop, run, order, status):
    result = shop.reconcile(run, status) or "pending"
    with closing(sqlite3.connect(shop.orders)) as db:
        state, held, free = db.execute("""SELECT state,held,available FROM orders JOIN inventory
                                           ON id=order_id WHERE id=?""", (order,)).fetchone()
        refunds = db.execute("SELECT count(*) FROM refunds WHERE order_id=?", (order,)).fetchone()[0]
    with closing(sqlite3.connect(shop.inbox)) as db:
        notices = db.execute("SELECT count(*) FROM notices WHERE order_id=?", (order,)).fetchone()[0]
    print(f"{order:>6} {status:>10} {state:>11} {held:>5} {free:>5} {refunds:>8} {notices:>8}   {result}")


def demo(folder):
    print("LampOS | Local merchant records")
    print("Synthetic orders, real SQLite commits. No bank, email service or model is contacted.\n")
    print(" Order        Run       State  Held  Free  Refunds  Notices   Verdict")
    shop = Shop(folder)
    secret = secrets.token_bytes(32)
    for order in ("A-17", "A-18", "A-19", "A-20"):
        run = Run("store", "buyer", "buyer", "desk", 1, "room-" + order, "run-" + order)
        shop.place(order, app=run.app, customer=run.customer, actor=run.actor, units=3, cents=2960)
        shop.expect(run, order)
        if order == "A-17":
            # The agent said "Order cancelled." No tool was called.
            show(shop, run, order, "COMPLETED")
            continue

        key = shop.approve(run, order, step=1, call_id="cancel")
        ticket = secrets.token_urlsafe(32)

        def local_identity(token, _audience):
            # This single-run demo uses a random local ticket. The deployment
            # exercise verifies real Runtime passports instead.
            if not secrets.compare_digest(ticket, token):
                raise PermissionError
            return run

        args = {"order_id": order}
        if order == "A-18":
            with serve(shop, secret, local_identity, LostReply) as url:
                try:
                    post(url, args, key, secret, ticket)
                except http.client.RemoteDisconnected:
                    pass
                else:
                    raise AssertionError("Expected a lost acknowledgment")
            shop = Shop(folder)

        with serve(shop, secret, local_identity) as url:
            post(url, args, key, secret, ticket)
        notice, = shop.pending()
        if order == "A-18":
            shop.receive(notice)  # First delivery committed before its acknowledgment was lost.
            show(shop, run, order, "COMPLETED")
            shop = Shop(folder)

        shop.deliver()
        if order == "A-19":
            # A different event for the same notification reached the recipient.
            shop.receive(replace(notice, event="other-" + notice.event))
        show(shop, run, order, "CANCELED" if order == "A-20" else "COMPLETED")
    print('\nA-17 received "Order cancelled." but the order stayed paid.')
    print("A-18 lost both replies. Retrying the same cancellation and notification kept each effect to one.")
    print("A-19 delivered two different events. A-20 stopped after the write.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keep", type=Path, metavar="NEW_FOLDER", help="keep both databases for inspection")
    args = parser.parse_args()
    if args.keep:
        if args.keep.exists():
            parser.error("Choose a new folder. This demo never overwrites an existing one.")
        args.keep.mkdir(mode=0o700, parents=True)
        demo(args.keep)
    else:
        with tempfile.TemporaryDirectory(prefix="lamp-shop-") as work:
            demo(Path(work))
