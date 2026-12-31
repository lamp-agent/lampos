"""Loopback ingress for the cancellation tool. No endpoint can grant itself access."""
from __future__ import annotations

import hmac
import json
import re
import sqlite3
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable

from merchant import Conflict, Run, Shop


TOOL = "cancel_order"
ROUTE = "/orders/cancel"


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError
    return obj


class Cancellation(BaseHTTPRequestHandler):
    timeout = 5

    def log_message(self, *args):
        pass  # Keep customer identifiers and credentials out of access logs.

    def _single(self, name):
        values = self.headers.get_all(name, [])
        if len(values) != 1 or not values[0]:
            raise ValueError
        return values[0]

    def _authorize(self, raw):
        signature = "sha256=" + hmac.digest(self.server.secret, raw, "sha256").hex()
        if not hmac.compare_digest(signature.encode(), self._single("X-Lamp-Signature-256").encode()):
            raise PermissionError
        token = self._single("X-Lamp-Agent-Passport")
        if len(token) > 32768 or not token.isascii():
            raise PermissionError
        run = self.server.verify(token, self.server.endpoint)
        key = self._single("X-Lamp-Idempotency-Key")
        if not isinstance(run, Run) or not re.fullmatch(r"[a-f0-9]{64}", key):
            raise PermissionError
        return run, key

    def do_POST(self):
        if self.path != ROUTE:
            return self.send_error(404)
        try:
            length = self._single("Content-Length")
            if ("Transfer-Encoding" in self.headers or self._single("Content-Type") != "application/json"
                    or not re.fullmatch("[0-9]{1,4}", length) or not 0 < int(length) <= 4096):
                return self.send_error(400)
            raw = self.rfile.read(int(length))
            if len(raw) != int(length):
                return self.send_error(400)
            run, key = self._authorize(raw)
            body = json.loads(raw.decode(), object_pairs_hook=_unique)
            if (not isinstance(body, dict) or body.keys() != {"order_id"}
                    or not isinstance(body["order_id"], str) or not 1 <= len(body["order_id"]) <= 64):
                return self.send_error(400)
            receipt = self.server.shop.cancel(run, body["order_id"], key)
        except (ValueError, RecursionError):
            return self.send_error(400)
        except PermissionError:
            return self.send_error(403)
        except Conflict:
            return self.send_error(409)
        except sqlite3.Error:
            return self.send_error(503)
        self.send_receipt(receipt)

    def send_receipt(self, receipt):
        data = json.dumps(receipt).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@contextmanager
def serve(shop: Shop, secret: bytes, verify: Callable[[str, str], Run], handler=Cancellation):
    """verify must validate the signed passport against the exact endpoint and tool."""
    if len(secret) < 32:
        raise ValueError("A dedicated signing secret is required")
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        server.endpoint = f"http://127.0.0.1:{server.server_port}{ROUTE}"
        server.shop, server.secret, server.verify = shop, secret, verify
        thread = threading.Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            yield server.endpoint
        finally:
            server.shutdown()
            thread.join()
