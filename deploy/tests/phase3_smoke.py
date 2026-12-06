"""CI fixtures for the Linux Docker acceptance workflow. Python standard library only."""
import base64
import hashlib
import io
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HANDS = "http://127.0.0.1:18092"
EDGE = "http://127.0.0.1:18090"
BRAIN = "http://127.0.0.1:18091"
MODEL = "http://127.0.0.1:18094"
PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aX1sAAAAASUVORK5CYII=")
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
release_model = threading.Event()


def require(ok, message):
    if not ok:
        raise AssertionError(message)


def request(url, method="GET", payload=None, headers=None):
    if urllib.parse.urlsplit(url).hostname != "127.0.0.1":
        raise AssertionError("acceptance requests must remain on loopback")
    return HTTP.open(urllib.request.Request(url, data=payload, headers=headers or {}, method=method), timeout=45)


def post(url, obj, headers, expected=(200,)):
    with request(url, "POST", json.dumps(obj).encode(), {"Content-Type": "application/json", **headers}) as response:
        require(response.status in expected, f"unexpected HTTP status {response.status}")
        return json.load(response)


def pack_wheel():
    name = "lamp_ci_marker-1.0.dist-info"
    files = {
        "lamp_ci_marker.py": b'VALUE = "installed from the local wheel"\n',
        f"{name}/WHEEL": b"Wheel-Version: 1.0\nGenerator: lamp-ci\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
        f"{name}/METADATA": b"Metadata-Version: 2.1\nName: lamp-ci-marker\nVersion: 1.0\n\n",
    }
    rows = []
    for path, data in files.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip("=")
        rows.append(f"{path},sha256={digest},{len(data)}")
    rows.append(f"{name}/RECORD,,")
    files[f"{name}/RECORD"] = ("\n".join(rows) + "\n").encode()
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        for path, data in files.items():
            archive.writestr(path, data)
    return base64.b64encode(out.getvalue()).decode()


def computer():
    def ident(value):
        return base64.urlsafe_b64encode(value.encode()).decode().rstrip("=")

    session = "phase3-smoke"
    subject = {"agent_id": "dot-default", "agent_version": 1, "session_id": session}
    headers = {
        "X-Lamp-Session": ident(session),
        "Authorization": "Bearer " + os.environ["LAMP_HANDS_TOKEN"],
        "X-Lamp-Tenant": ident("smoke"), "X-Lamp-User": ident("alice"),
    }
    other = {**headers, "X-Lamp-User": ident("bob")}
    try:
        post(HANDS + "/v1/hands/desktop", {"action": "status"}, {})
    except urllib.error.HTTPError as err:
        require(err.code == 401, "private Hands endpoint must reject missing credentials")
    else:
        raise AssertionError("Hands accepted a request without service identity")

    def desktop(action, owner=headers, **fields):
        return post(HANDS + "/v1/hands/desktop", {**subject, "action": action, **fields}, owner)

    def result(reply):
        require(reply["exit_code"] == 0 and not reply["truncated"], f"container command failed: {reply['stderr'][:300]}")
        return reply["stdout"].strip()

    def run(lane, script, owner=headers):
        digest = subprocess.run([os.environ["LAMP_SMOKE_BUNDLE_PUBLISHER"]],
                                input=script, text=True, capture_output=True, check=True).stdout.strip()
        ref = {"skill_name": "smoke", "script_rel_path": "scripts/probe.py",
               "sandbox_lane": lane, "bundle_digest": digest}
        return result(post(HANDS + "/v1/hands/run", {**subject, **ref}, owner))

    worker_check = """from pathlib import Path
import os
assert os.geteuid() == 1000 and not Path('/var/run/docker.sock').exists()
assert int(next(l.split()[1] for l in Path('/proc/self/status').read_text().splitlines() if l.startswith('CapEff:')),16) == 0
Path('marker').write_text('single-use')
print('isolated')
"""
    require(run("worker", worker_check) == "isolated", "worker sandbox did not execute")
    require(run("worker", "from pathlib import Path; print(Path('marker').exists())") == "False", "worker workspace was reused")
    require(desktop("start")["state"] == "RUNNING", "personal computer did not start")

    # Stage a local wheel, configure pip offline, and serve one page on loopback
    # inside the personal computer. No package or browser data needs internet.
    setup = """import base64, pathlib, subprocess, sys
p = pathlib.Path.cwd()
(p/'wheels').mkdir()
(p/'wheels/lamp_ci_marker-1.0-py3-none-any.whl').write_bytes(base64.b64decode(sys.argv[1]))
conf = pathlib.Path.home()/'.config/pip/pip.conf'
conf.parent.mkdir(parents=True, exist_ok=True)
conf.write_text('[global]\\nno-index = true\\nfind-links = ' + str(p/'wheels') + '\\n')
site = p/'site'
site.mkdir()
(site/'index.html').write_text('<title>lamp fixture</title><h1>lamp browser smoke</h1>')
subprocess.Popen([sys.executable,'-m','http.server','19123','--bind','127.0.0.1','--directory',str(site)],
                 stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
"""
    result(desktop("exec", command="python3", args=["-c", setup, pack_wheel()])["result"])
    result(desktop("install", args=["lamp-ci-marker==1.0"])["result"])
    require(run("personal_computer", "import lamp_ci_marker; print(lamp_ci_marker.VALUE)") == "installed from the local wheel",
            "package was not installed in the owner's environment")
    # Startup of Chromium and the fixture page can overlap with the first RPC.
    end = time.monotonic() + 30
    navigated = False
    while time.monotonic() < end:
        try:
            if not navigated:
                navigation = desktop("navigate", url="http://127.0.0.1:19123/")["data"]
                navigated = "frameId" in navigation and not navigation.get("errorText")
            if navigated:
                nodes = desktop("snapshot")["data"]["nodes"]
                if any(n.get("name", {}).get("value") == "lamp browser smoke" for n in nodes):
                    break
        except urllib.error.HTTPError as err:
            if err.code != 503:
                raise
        time.sleep(0.5)
    else:
        raise AssertionError("Chromium accessibility tree never showed the fixture heading")
    require(desktop("stop")["state"] == "STOPPED", "personal computer did not stop")
    require(run("personal_computer", "import lamp_ci_marker; print(lamp_ci_marker.VALUE)") == "installed from the local wheel",
            "installed package disappeared after restarting the computer")
    require(run("personal_computer", "from pathlib import Path; print(Path('wheels').exists())", other) == "False",
            "second owner shared the first owner's workspace")
    print("Passed worker reset, owner isolation, offline installation, persistence and real Chromium inspection.")


class ModelFixture(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.send_response(200 if self.path == "/healthz" else 404)
        self.end_headers()

    def do_POST(self):
        if self.path == "/release":
            release_model.set()
            self.send_response(204)
            self.end_headers()
            return
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        parts = [part for m in data["messages"] if m["role"] == "user" and isinstance(m["content"], list)
                 for part in m["content"]]
        image = "data:image/png;base64," + base64.b64encode(PNG).decode()
        if (data.get("stream") is not True or data.get("model") != "smoke-chat" or
                not any(p.get("image_url", {}).get("url") == image for p in parts)):
            self.send_error(400, "expected the uploaded image in the model request")
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        def chunk(content, finish=None):
            frame = {"choices": [{"index": 0, "delta": {"content": content}, "finish_reason": finish}]}
            self.wfile.write(("data: " + json.dumps(frame) + "\n\n").encode())
            self.wfile.flush()

        chunk("image ")
        if not release_model.wait(15):
            return
        chunk("received", "stop")
        self.wfile.write(b'data: {"choices":[],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11}}\n\ndata: [DONE]\n\n')
        self.wfile.flush()


def config():
    # JSON is accepted by the production YAML loader. Both standalone binaries
    # consume the same file and use LAMP_LISTEN to bind distinct loopback ports.
    spec = {
        "listen": "127.0.0.1:18090", "runtime_url": BRAIN,
        "hands": {"url": HANDS},
        "storage": {"driver": "postgres", "refresh_ttl_on_hit": True},
        "object_storage": {"endpoint": "http://127.0.0.1:9000", "bucket": "lamp-ci", "region": "us-east-1",
                           "access_key_env": "LAMP_MINIO_USER", "secret_key_env": "LAMP_MINIO_PASSWORD"},
        "rate_limit": {"requests": 100, "window": "1m"},
        "passwordless_bootstrap": [{"tenant_id": "acme", "user_id": "alice", "handle": "alice",
                                    "token_env": "LAMP_SMOKE_LOGIN"}],
        "providers": {"endpoints": {
            "text": {"protocol": "openai-chat", "base_url": MODEL + "/v1", "model": "smoke-chat",
                     "timeout": "30s", "max_concurrency": 2},
            "voice": {"protocol": "loopback", "model": "fixture", "timeout": "2s", "max_concurrency": 1},
        }, "routes": {"dot.chat": ["text"], "dot.compactor": ["text"], "subagent.worker": ["text"],
                      "eval.judge": ["text"], "dot.realtime": ["voice"], "memory.embedding": ["voice"]}},
    }
    print(json.dumps(spec))


def distributed():
    login = post(EDGE + "/v1/auth/passwordless",
                 {"handle": "alice", "bootstrap_token": os.environ["LAMP_SMOKE_LOGIN"]}, {})
    rotated = post(EDGE + "/v1/auth/refresh", {"refresh_token": login["refresh_token"]}, {})
    require(rotated["refresh_token"] != login["refresh_token"], "refresh credential did not rotate")
    headers = {"Authorization": "Bearer " + rotated["access_token"]}
    # The brain's internal RPC credential is separate from the public credential.
    try:
        post(BRAIN + "/internal/lamp/runtime/v1/Bootstrap", {}, headers)
    except urllib.error.HTTPError as err:
        require(err.code == 401, "brain must reject public credentials")
    else:
        raise AssertionError("public credential accepted by the private brain")
    with request(EDGE + "/v1/me", headers=headers) as response:
        me = json.load(response)
    require(me["user"]["tenant_id"] == "acme" and me["user"]["id"] == "alice", "wrong owner scope")
    session = me["primary_session"]["id"]
    require(post(EDGE + "/v1/computer/wake", {}, headers)["state"] == "RUNNING", "signed desktop wake failed")
    with request(EDGE + "/v1/computer", headers=headers) as response:
        require(json.load(response)["state"] == "RUNNING", "signed desktop status did not match")
    digest = hashlib.sha256(PNG).hexdigest()
    upload = post(EDGE + "/v1/me/dot/images/presign", {
        "sha256": digest, "bytes": len(PNG), "media_type": "image/png",
    }, headers, expected=(201,))
    require(upload["method"] == "PUT" and upload["attachment_id"] == digest, "invalid presign contract")
    require(urllib.parse.urlsplit(upload["url"]).netloc == "127.0.0.1:9000", "unexpected object endpoint")
    with request(upload["url"], "PUT", PNG, upload["headers"]) as written:
        require(written.status == 200, "signed MinIO upload failed")

    body = json.dumps({"text": "Describe the uploaded fixture.", "attachment_ids": [digest]}).encode()
    seen, fragments = [], []
    with request(EDGE + "/v1/me/dot/messages", "POST", body, {
        **headers, "Content-Type": "application/json", "Accept": "text/event-stream",
    }) as stream:
        require(stream.headers.get_content_type() == "text/event-stream", "edge did not serve SSE")
        for line in stream:
            if not line.startswith(b"data:"):
                continue
            event = json.loads(line[5:])
            seen.append(event["type"])
            if event["type"] == "text.delta":
                fragments.append(event["text"])
                if len(fragments) == 1:
                    require(fragments[0] == "image ", "unexpected first delta")
                    # The model cannot finish until this delta crossed both processes.
                    with request(MODEL + "/release", "POST", b"") as released:
                        require(released.status == 204, "fixture release failed")
    require(seen and seen[0] == "turn.started" and seen[-1] == "turn.completed", "incomplete turn event stream")
    require("".join(fragments) == "image received", "incremental text changed across the gateway")
    with request(EDGE + "/v1/sessions/" + session + "/history", headers=headers) as response:
        events = json.load(response)
    user = next(event for event in events if event["role"].lower() == "user")
    assistant = next(event for event in events if event["role"].lower() == "assistant")
    require(user["media"][0]["uri"].endswith("/" + digest), "missing object reference in committed history")
    require(assistant["text"] == "image received" and assistant["input_tokens"] == 9 and assistant["output_tokens"] == 2,
            "committed assistant message or token counts differ from the model")
    submitted = post(EDGE + "/v1/dot/messages", {"text": "Check the fixture again.", "attachment_ids": [digest]},
                     {**headers, "Idempotency-Key": "smoke-image-turn"}, expected=(202,))
    status_url = EDGE + "/v1/runs/" + submitted["run_id"]
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        with request(status_url, headers=headers) as response:
            run = json.load(response)
        if run["status"] in {"COMPLETED", "FAILED", "CANCELED"}:
            break
        time.sleep(.15)
    require(run["status"] == "COMPLETED" and run["checkpoint_step"] > 0, "durable turn did not complete")
    with request(EDGE + "/v1/sessions/" + session + "/events", headers=headers) as response:
        require(int(response.headers["X-Stream-Cursor"]) > 0, "missing durable stream cursor")
        require(len(json.load(response)) >= 4, "durable messages missing from canonical history")
    print("Passed passwordless refresh, signed Runtime and Hands RPC, MinIO image upload, SSE and durable multimodal history.")


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "fixture":
        ThreadingHTTPServer(("127.0.0.1", 18094), ModelFixture).serve_forever()
    else:
        {"computer": computer, "config": config, "distributed": distributed}[action]()
