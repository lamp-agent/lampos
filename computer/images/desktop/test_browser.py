"""Bounded browser bridge unit tests and an opt-in Chromium fixture."""
import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
from threading import Thread
import time
import unittest
from unittest.mock import patch
from urllib.request import urlopen

from PIL import Image
import websocket

from browser import Browser, annotate, execute


class Commands:
    def __init__(self, responses=()):
        self.sent = []
        self.responses = iter(responses)

    def send(self, command):
        self.sent.append(json.loads(command))

    def recv(self):
        response = next(self.responses, {})
        return json.dumps({"id": self.sent[-1]["id"], "result": response})


class BrowserUnitTest(unittest.TestCase):
    def test_coordinate_dispatch(self):
        connection = Commands([{"cssLayoutViewport": {"clientWidth": 300, "clientHeight": 200}}])
        browser = Browser(connection, "target")
        request = {"action": "click", "x": 12, "y": 43}
        self.assertEqual(browser.action(request, {}), {"clicked": True})
        mouse = connection.sent[1:]
        self.assertEqual([cmd["method"] for cmd in mouse], ["Input.dispatchMouseEvent"]*3)
        self.assertEqual([cmd["params"]["type"] for cmd in mouse], ["mouseMoved", "mousePressed", "mouseReleased"])
        self.assertTrue(all((cmd["params"]["x"], cmd["params"]["y"]) == (12, 43) for cmd in mouse))
        with self.assertRaisesRegex(ValueError, "outside viewport"):
            browser.action({**request, "x": 300}, {})
        with self.assertRaisesRegex(ValueError, "unique"):
            browser.action({**request, "ref": "@e1"}, {})

    def test_annotation_scales_to_pixels_and_leaves_source_untouched(self):
        output = io.BytesIO()
        Image.new("RGB", (160, 100), "white").save(output, "PNG")
        encoded = base64.b64encode(output.getvalue()).decode()
        result = annotate(encoded, {"@e12": {"x": 10, "y": 15, "width": 30, "height": 23}}, (80, 50))
        with Image.open(io.BytesIO(base64.b64decode(result))) as annotated:
            self.assertEqual(annotated.size, (160, 100))
            self.assertEqual(annotated.getpixel((80, 76)), (0, 0, 0))
            self.assertIsNotNone(annotated.getcolors(1000))
            self.assertIn((255, 229, 0), {color for _, color in annotated.getcolors(1000)})
        with Image.open(io.BytesIO(base64.b64decode(encoded))) as source:
            self.assertEqual(source.getpixel((80, 76)), (255, 255, 255))


@unittest.skipUnless(os.environ.get("LAMP_BROWSER_TEST_CHROMIUM"), "set LAMP_BROWSER_TEST_CHROMIUM")
class ChromiumTest(unittest.TestCase):
    def setUp(self):
        class Site(BaseHTTPRequestHandler):
            def do_GET(self):
                body = (main_page % self.server.server_port if self.path == "/" else frame_page).encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        main_page = """<!doctype html><style>
          #target { position:absolute; left:20px;top:20px;width:100px;height:35px }
          #same, #cross { position:absolute; top:170px; left:150px; width:260px; height:120px; }
          #cross { left:460px; }
          body { min-height: 900px; }
        </style><button id=target onclick="document.body.dataset.clicked=event.isTrusted">Target</button>
          <input aria-label="Entry" id=entry style="position:absolute;left:20px;top:75px">
          <select id=choice aria-label="Choice" style="position:absolute;left:20px;top:120px">
            <option value="one">One</option><option disabled>Disabled</option>
            <option value="two">Two</option><option value="three" selected>Three</option>
          </select>
          <div id=shadow style="position:absolute;left:20px;top:170px"></div>
          <iframe id=same src="/frame"></iframe><iframe id=cross src="http://localhost:%s/frame"></iframe>
          <button style="visibility:hidden">Invisible</button>
          <script>
            const host = document.querySelector('#shadow');
            host.attachShadow({mode:'closed'}).innerHTML = '<button id="deep">Closed shadow</button>';
            host.addEventListener('click', e => document.body.dataset.shadow = e.isTrusted);
            document.querySelector('#target').addEventListener('mouseenter', e => document.body.dataset.hover = e.isTrusted);
            document.querySelector('#entry').addEventListener('keydown', e => document.body.dataset.key = e.isTrusted+e.key);
            document.querySelector('#choice').addEventListener('change', e => {
              document.body.dataset.selected = e.isTrusted+e.target.value;
              document.body.dataset.changes = +(document.body.dataset.changes || 0)+1;
            });
            addEventListener('message', e => document.body.dataset[e.origin.includes('localhost') ? 'cross' : 'same'] = e.data);
          </script>"""
        frame_page = """<!doctype html><button onclick="parent.postMessage(event.isTrusted,'*')">Frame button</button>"""
        server = ThreadingHTTPServer(("127.0.0.1", 0), Site)
        self.addCleanup(server.server_close)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.shutdown)
        profile = self.enterContext(tempfile.TemporaryDirectory(dir=Path.cwd()))
        self.state_db = Path(profile) / "test-tabs.sqlite"
        args = [os.environ["LAMP_BROWSER_TEST_CHROMIUM"], "--headless", "--no-sandbox", "--disable-dev-shm-usage",
                "--no-first-run", "--remote-debugging-port=0", "--site-per-process",
                "--window-size=820,500", "--user-data-dir=" + profile,
                f"http://127.0.0.1:{server.server_port}/"]
        proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(self.stop_chromium, proc)
        port_file = Path(profile) / "DevToolsActivePort"
        for _ in range(100):
            if port_file.exists():
                self.port = port_file.read_text().splitlines()[0]
                break
            self.assertIsNone(proc.poll(), "Chromium exited during startup")
            time.sleep(0.05)
        else:
            self.fail("Chromium debugging port did not become available")
        for _ in range(100):
            with urlopen(f"http://127.0.0.1:{self.port}/json/list", timeout=2) as response:
                pages = json.load(response)
            page = next((page for page in pages if page["type"] == "page" and "127.0.0.1" in page["url"]), None)
            if page:
                self.page = page
                if self.evaluate("document.readyState === 'complete' && !!document.querySelector('#target')"):
                    break
            time.sleep(0.05)
        else:
            self.fail("fixture page did not load")

    @staticmethod
    def stop_chromium(proc):
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)

    def browser(self):
        conn = websocket.create_connection(self.page["webSocketDebuggerUrl"], timeout=3, suppress_origin=True)
        self.addCleanup(conn.close)
        return Browser(conn, self.page["id"])

    def evaluate(self, expression):
        return self.browser().call("Runtime.evaluate", {"expression": expression, "returnByValue": True})["result"].get("value")

    def wait_value(self, expression, expected):
        for _ in range(20):
            if self.evaluate(expression) == expected:
                return
            time.sleep(0.025)
        self.assertEqual(self.evaluate(expression), expected)

    def test_grounding_and_native_dispatch(self):
        browser = self.browser()
        with sqlite3.connect(self.state_db) as db:
            db.execute("CREATE TABLE browser_refs (target TEXT PRIMARY KEY, refs TEXT NOT NULL)")
        self.enterContext(patch("browser.STATE_DB", self.state_db))
        snapshot = execute(browser, {"action": "snapshot"})
        rows = snapshot["elements"]
        by_name = {}
        for ref, row in rows.items():
            by_name.setdefault(row["name"], []).append(ref)
        self.assertIn("Closed shadow", by_name, snapshot)
        shadow, = by_name["Closed shadow"]
        self.assertTrue(rows[shadow]["shadow_path"])
        self.assertEqual(len(by_name.get("Frame button", [])), 2, snapshot)
        frames = sorted(by_name["Frame button"], key=lambda ref: rows[ref]["bbox"]["x"])
        for ref in frames:
            self.assertTrue(rows[ref]["frame_path"])
            self.assertTrue(rows[ref]["visible"])
        target, = by_name["Target"]
        raw = execute(self.browser(), {"action": "screenshot"})["data"]
        box = rows[target]["bbox"]
        html = self.evaluate("document.documentElement.outerHTML")
        annotated = execute(self.browser(), {"action": "screenshot", "annotate_som": True})["data"]
        self.assertNotEqual(annotated, raw)
        self.assertEqual(self.evaluate("document.documentElement.outerHTML"), html)

        execute(self.browser(), {"action": "hover", "ref": target})
        self.assertEqual(self.evaluate("document.body.dataset.hover"), "true")
        execute(self.browser(), {"action": "click", "x": box["x"]+10, "y": box["y"]+10})
        self.assertEqual(self.evaluate("document.body.dataset.clicked"), "true")
        execute(self.browser(), {"action": "click", "selector": "#deep"})
        self.assertEqual(self.evaluate("document.body.dataset.shadow"), "true")
        for ref in frames:
            execute(self.browser(), {"action": "click", "ref": ref})
        self.wait_value("document.body.dataset.same", "true")
        self.wait_value("document.body.dataset.cross", "true")
        execute(self.browser(), {"action": "type", "selector": "aria=Entry", "text": "typed"})
        self.assertEqual(self.evaluate("document.querySelector('#entry').value"), "typed")
        execute(self.browser(), {"action": "press", "selector": "#entry", "text": "Enter"})
        self.assertEqual(self.evaluate("document.body.dataset.key"), "trueEnter")
        execute(self.browser(), {"action": "select", "ref": by_name["Choice"][0], "text": "two"})
        self.assertEqual(self.evaluate("document.body.dataset.selected"), "truetwo")
        self.assertEqual(self.evaluate("document.body.dataset.changes"), "1")
        execute(self.browser(), {"action": "scroll", "x": 40, "y": 240, "delta_y": 100})
        self.wait_value("scrollY > 0", True)
        self.evaluate("document.querySelector('#target').remove()")
        with self.assertRaisesRegex(ValueError, "stale"):
            execute(self.browser(), {"action": "click", "ref": target})


if __name__ == "__main__":
    unittest.main()
