"""A merchant-owned cancellation ledger and a separate notification receiver.

Amounts are integer cents. One order holds one stock allocation. Each method
opens its own connection so a restart does not recover state from a Python object.
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import astuple, dataclass
from pathlib import Path
from uuid import uuid4


class Conflict(Exception):
    """This operation conflicts with a recorded decision or business fact."""


@dataclass(frozen=True)
class Run:
    app: str
    customer: str
    actor: str
    agent: str
    version: int
    session: str
    id: str

    def __post_init__(self):
        if (type(self.version) is not int or self.version < 1
                or not all(type(s) is str and s.strip()
                           for s in (self.app, self.customer, self.actor, self.agent, self.session, self.id))):
            raise ValueError("Invalid run identity")

    def binding(self) -> str:
        return json.dumps(astuple(self), separators=(",", ":"))


@dataclass(frozen=True)
class Notice:
    event: str
    order_id: str
    run_id: str
    recipient: str
    cents: int


SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY, app TEXT NOT NULL, customer TEXT NOT NULL, actor TEXT NOT NULL,
    units INTEGER NOT NULL CHECK(units > 0), cents INTEGER NOT NULL CHECK(cents > 0),
    state TEXT NOT NULL DEFAULT 'paid' CHECK(state IN ('paid', 'cancelled'))
);
CREATE TABLE IF NOT EXISTS inventory (
    order_id TEXT PRIMARY KEY REFERENCES orders(id),
    held INTEGER NOT NULL CHECK(held >= 0), available INTEGER NOT NULL CHECK(available >= 0)
);
CREATE TABLE IF NOT EXISTS requests (
    run_id TEXT PRIMARY KEY, binding TEXT NOT NULL, order_id TEXT NOT NULL REFERENCES orders(id),
    operation TEXT UNIQUE, receipt TEXT, terminal TEXT, outcome TEXT,
    UNIQUE(order_id, run_id)
);
CREATE TABLE IF NOT EXISTS refunds (
    order_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, refund_id TEXT UNIQUE NOT NULL,
    cents INTEGER NOT NULL CHECK(cents > 0),
    FOREIGN KEY(order_id, run_id) REFERENCES requests(order_id, run_id)
);
CREATE TABLE IF NOT EXISTS outbox (
    event TEXT UNIQUE NOT NULL, order_id TEXT PRIMARY KEY, run_id TEXT NOT NULL,
    recipient TEXT NOT NULL, cents INTEGER NOT NULL, delivered INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY(order_id, run_id) REFERENCES requests(order_id, run_id)
);
"""
INBOX = """
CREATE TABLE IF NOT EXISTS notices (
    event TEXT PRIMARY KEY, order_id TEXT NOT NULL, run_id TEXT NOT NULL,
    recipient TEXT NOT NULL, cents INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS notices_by_order ON notices(order_id);
CREATE INDEX IF NOT EXISTS notices_by_run ON notices(run_id);
"""


@contextmanager
def transaction(filename: Path, *, inbox: Path | None = None):
    with closing(sqlite3.connect(filename, timeout=10)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        if inbox:
            db.execute("ATTACH DATABASE ? AS inbox", (str(inbox),))
        db.execute("BEGIN IMMEDIATE")
        yield db


def operation_id(run_id: str, step: int, call_id: str) -> str:
    """Match api.ToolIdempotencyKey for a direct tool call."""
    if type(step) is not int or step < 1 or not isinstance(call_id, str) or not call_id:
        raise ValueError("Expected a positive step and call ID")
    return hashlib.sha256(f"{run_id}:{step}:{call_id}".encode()).hexdigest()


class Shop:
    def __init__(self, directory: Path):
        self.orders = directory / "orders.sqlite3"
        self.inbox = directory / "inbox.sqlite3"
        for file, schema in ((self.orders, SCHEMA), (self.inbox, INBOX)):
            with closing(sqlite3.connect(file)) as db:
                db.executescript(schema)

    def place(self, order: str, *, app: str, customer: str, actor: str, units: int, cents: int):
        """Seed a paid order through the merchant's own authenticated backend."""
        if (type(units) is not int or type(cents) is not int or min(units, cents) < 1
                or not all((app, customer, actor)) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}", order)):
            raise ValueError("Expected an owner, an order number and positive integer quantities")
        with transaction(self.orders) as db:
            db.execute("INSERT INTO orders(id,app,customer,actor,units,cents) VALUES(?,?,?,?,?,?)",
                       (order, app, customer, actor, units, cents))
            db.execute("INSERT INTO inventory VALUES(?,?,0)", (order, units))

    def expect(self, run: Run, order: str):
        """Bind a Gateway receipt to the specific order the buyer requested."""
        with transaction(self.orders) as db:
            if not db.execute("SELECT 1 FROM orders WHERE id=? AND app=? AND customer=? AND actor=?",
                              (order, run.app, run.customer, run.actor)).fetchone():
                raise PermissionError
            db.execute("""INSERT INTO requests(run_id,binding,order_id) VALUES(?,?,?)
                          ON CONFLICT(run_id) DO NOTHING""", (run.id, run.binding(), order))
            if self._request(db, run)["order_id"] != order:
                raise Conflict

    @staticmethod
    def _request(db, run):
        request = db.execute("SELECT * FROM requests WHERE run_id=? AND binding=?",
                             (run.id, run.binding())).fetchone()
        if not request:
            raise PermissionError
        return request

    def approve(self, run: Run, order: str, *, step: int, call_id: str) -> str:
        """Only the trusted buyer-facing app can authorize a specific tool proposal."""
        key = operation_id(run.id, step, call_id)
        with transaction(self.orders) as db:
            request = self._request(db, run)
            if order != request["order_id"] or request["terminal"] or request["operation"] not in (None, key):
                raise Conflict
            db.execute("UPDATE requests SET operation=? WHERE run_id=?", (key, run.id))
        return key

    def cancel(self, run: Run, order: str, key: str) -> dict:
        """Validate authorization before serving even a previously committed receipt."""
        with transaction(self.orders) as db:
            request = self._request(db, run)
            if not key or key != request["operation"] or order != request["order_id"]:
                raise PermissionError
            if request["receipt"]:
                return json.loads(request["receipt"])
            if request["terminal"]:
                raise Conflict
            # A new run and key must not refund an already cancelled order.
            paid = db.execute("SELECT * FROM orders WHERE id=? AND state='paid'", (order,)).fetchone()
            if not paid:
                raise Conflict
            db.execute("UPDATE orders SET state='cancelled' WHERE id=?", (order,))
            if db.execute("""UPDATE inventory SET available=available+held, held=0
                             WHERE order_id=? AND held=? AND available=0""", (order, paid["units"])).rowcount != 1:
                raise Conflict
            refund = uuid4().hex
            db.execute("INSERT INTO refunds VALUES(?,?,?,?)", (order, run.id, refund, paid["cents"]))
            db.execute("INSERT INTO outbox VALUES(?,?,?,?,?,0)",
                       (uuid4().hex, order, run.id, paid["customer"], paid["cents"]))
            receipt = {"order_id": order, "status": "cancelled", "refund_id": refund}
            db.execute("UPDATE requests SET receipt=? WHERE run_id=?", (json.dumps(receipt), run.id))
            return receipt

    def pending(self) -> list[Notice]:
        with closing(sqlite3.connect(self.orders)) as db:
            rows = db.execute("SELECT event,order_id,run_id,recipient,cents FROM outbox WHERE delivered=0")
            return [Notice(*row) for row in rows]

    def receive(self, notice: Notice):
        """The recipient commits independently. A lost acknowledgment can lead to re-delivery."""
        with transaction(self.inbox) as db:
            db.execute("INSERT INTO notices VALUES(?,?,?,?,?) ON CONFLICT(event) DO NOTHING", astuple(notice))
            previous = db.execute("SELECT * FROM notices WHERE event=?", (notice.event,)).fetchone()
            if tuple(previous) != astuple(notice):
                raise Conflict

    def deliver(self):
        for notice in self.pending():
            self.receive(notice)
            with transaction(self.orders) as db:
                db.execute("UPDATE outbox SET delivered=1 WHERE event=?", (notice.event,))

    def reconcile(self, run: Run, status: str) -> str | None:
        """Freeze a final verdict from a consistent snapshot. None means keep waiting."""
        if status not in ("COMPLETED", "CANCELED", "FAILED", "QUARANTINED_POISON_PILL"):
            return None
        with transaction(self.orders, inbox=self.inbox) as db:
            request = self._request(db, run)
            if request["terminal"] not in (None, status):
                raise Conflict
            if request["outcome"]:
                return request["outcome"]
            # Close the write authorization even if an outbox retry remains.
            db.execute("UPDATE requests SET terminal=? WHERE run_id=?", (status, run.id))
            result = _verify(db, run, request, status)
            if result:
                db.execute("UPDATE requests SET outcome=? WHERE run_id=?", (result, run.id))
            return result


def _verify(db, run: Run, request, status: str) -> str | None:
    order = request["order_id"]
    sale = db.execute("SELECT * FROM orders WHERE id=?", (order,)).fetchone()
    stock = db.execute("SELECT held,available FROM inventory WHERE order_id=?", (order,)).fetchone()
    refund = db.execute("SELECT * FROM refunds WHERE order_id=?", (order,)).fetchone()
    notice = db.execute("SELECT * FROM outbox WHERE order_id=?", (order,)).fetchone()
    inbox = db.execute("""SELECT * FROM inbox.notices WHERE order_id=? OR run_id=?""",
                       (order, run.id)).fetchall()
    if not request["receipt"]:
        # No effect from this run. A prior cancellation cannot establish success.
        if not any(row and row["run_id"] == run.id for row in [refund, notice, *inbox]):
            return "failed"
        return "unintended"
    if any(row["order_id"] != order or row["run_id"] != run.id or row["recipient"] != run.customer
           or row["cents"] != sale["cents"] for row in inbox):
        return "unintended"
    if len(inbox) > 1:
        return "duplicate"
    if (status != "COMPLETED" or sale["state"] != "cancelled" or not stock
            or tuple(stock) != (0, sale["units"]) or not refund or not notice
            or refund["run_id"] != run.id or refund["cents"] != sale["cents"]
            or json.loads(request["receipt"]) != {"order_id": order, "status": "cancelled",
                                                 "refund_id": refund["refund_id"]}):
        return "unintended"
    if (notice["run_id"] != run.id or notice["recipient"] != run.customer or notice["cents"] != sale["cents"]
            or (inbox and inbox[0]["event"] != notice["event"])):
        return "unintended"
    if not notice["delivered"] or not inbox:
        return None
    return "succeeded"


def report(client, shop: Shop, run: Run) -> str | None:
    """Report eligible trial runs using a client authenticated for the initiating human."""
    current = client.get_run(run.id)
    if current["id"] != run.id or current["session_id"] != run.session:
        raise PermissionError
    if (current["status"] == "CANCELED" and current["checkpoint_step"] == 0
            and current["lease_epoch"] <= 1):
        return None  # Queue cancellation before a worker claim has no trial sample.
    outcome = shop.reconcile(run, current["status"])
    if outcome:
        # The first verdict is immutable. A transport retry resubmits it unchanged.
        client.report_business_outcome(run.id, outcome)
    return outcome
