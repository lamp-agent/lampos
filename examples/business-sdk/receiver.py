"""Local, single-process signed callback inbox. Run after installing sdk/python."""
import json
import os
import sqlite3
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from lampos_sdk import verify_business_webhook


def accept(db: sqlite3.Connection, raw: bytes, *, signature: str, event_id: str, app_id: str, secret: str) -> bool:
    event = verify_business_webhook(raw, signature=signature, event_id=event_id, app_id=app_id, secret=secret)
    # Only a committed inbox entry earns a success response. The worker consuming
    # this inbox must check delegation, room membership and routing separately.
    with db:
        db.execute("""CREATE TABLE IF NOT EXISTS inbox (
            app_id TEXT NOT NULL, event_id TEXT NOT NULL, event_type TEXT NOT NULL,
            run_id TEXT NOT NULL, event_json TEXT NOT NULL, PRIMARY KEY(app_id,event_id))""")
        stored = db.execute("""INSERT INTO inbox(app_id,event_id,event_type,run_id,event_json)
            VALUES (?,?,?,?,?) ON CONFLICT(app_id,event_id) DO NOTHING""",
                            (app_id, event_id, event["event_type"], event["run_id"], json.dumps(event)))
    return stored.rowcount == 1


def serve(filename: Path, app_id: str, secret: str, port: int = 8765):
    db = sqlite3.connect(filename)

    class Receiver(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.path != "/callbacks":
                self.send_error(404)
                return
            self.connection.settimeout(5)
            fields = ("Content-Length", "X-Lamp-Event-ID", "X-Lamp-Signature-256")
            if self.headers.get("Transfer-Encoding") or any(len(self.headers.get_all(k, [])) != 1 for k in fields):
                self.send_error(400)
                return
            try:
                size = int(self.headers["Content-Length"])
                if not 1 <= size <= 4 * 1024 * 1024:
                    self.send_error(413)
                    return
                raw = self.rfile.read(size)
                if len(raw) != size:
                    self.send_error(400)
                    return
                accept(db, raw, signature=self.headers["X-Lamp-Signature-256"], event_id=self.headers["X-Lamp-Event-ID"],
                       app_id=app_id, secret=secret)
            except ValueError:
                self.send_error(400)
                return
            except (sqlite3.Error, TimeoutError):
                self.send_error(503)
                return
            self.send_response(204)
            self.end_headers()

    try:
        with HTTPServer(("127.0.0.1", port), Receiver) as server:
            server.serve_forever()
    finally:
        db.close()


if __name__ == "__main__":
    serve(Path(os.environ["SHOP_INBOX"]), os.environ["SHOP_APP_ID"], os.environ["SHOP_WEBHOOK_SECRET"])
