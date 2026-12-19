"""Self-contained offline verification for the Creative Studio reference app."""
from __future__ import annotations

import argparse
import http.server
import importlib.util
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _load_app_module() -> Any:
    path = Path(__file__).resolve().parent / "app.py"
    spec = importlib.util.spec_from_file_location("creative_studio_app", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _write_sse_reply(handler: http.server.BaseHTTPRequestHandler, delta: dict[str, Any], finish: str) -> None:
    payload = (
        f'data: {json.dumps({"model": "mock-studio", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})}\n\n'
        'data: {"choices":[],"usage":{"prompt_tokens":24,"completion_tokens":12,"total_tokens":36}}\n\n'
        "data: [DONE]\n\n"
    ).encode("utf-8")
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Content-Length", str(len(payload)))
    handler.end_headers()
    handler.wfile.write(payload)


def _start_mock_openai() -> tuple[http.server.ThreadingHTTPServer, str, threading.Thread]:
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_POST(self) -> None:  # noqa: N802
            if not self.path.startswith("/v1/chat/completions"):
                self.send_error(404)
                return
            length = int(self.headers.get("Content-Length", "0"))
            req = json.loads(self.rfile.read(length).decode("utf-8"))
            messages = req.get("messages", [])
            last = messages[-1] if messages else {}
            role = last.get("role")
            call_id = last.get("tool_call_id")

            if role == "tool" and call_id == "call-media-1":
                delta = {
                    "tool_calls": [
                        {
                            "index": 0,
                            "id": "call-canvas-1",
                            "type": "function",
                            "function": {
                                "name": "canvas_create",
                                "arguments": json.dumps(
                                    {
                                        "title": "Campaign Brief",
                                        "kind": "markdown",
                                        "content": "# Campaign Brief\n\nPrimary concept image prepared for creative review.",
                                    }
                                ),
                            },
                        }
                    ]
                }
                _write_sse_reply(self, delta, "tool_calls")
                return

            if role == "tool" and call_id == "call-canvas-1":
                artifact_id = ""
                canvas_id = ""
                for msg in messages:
                    if msg.get("role") == "tool" and msg.get("tool_call_id") == "call-media-1":
                        try:
                            artifact_id = json.loads(msg.get("content", "{}")).get("artifact_id", "")
                        except json.JSONDecodeError:
                            pass
                    if msg.get("role") == "tool" and msg.get("tool_call_id") == "call-canvas-1":
                        try:
                            body = json.loads(msg.get("content", "{}"))
                            canvas_id = body.get("canvas_id") or (body.get("document") or {}).get("id", "")
                        except json.JSONDecodeError:
                            pass
                text = (
                    f"Generated studio visual "
                    f'<lamp-media id="{artifact_id}" kind="image" /> '
                    f'and created canvas <lamp-canvas id="{canvas_id}" />.'
                )
                _write_sse_reply(self, {"content": text}, "stop")
                return

            delta = {
                "tool_calls": [
                    {
                        "index": 0,
                        "id": "call-media-1",
                        "type": "function",
                        "function": {
                            "name": "generate_media",
                            "arguments": json.dumps(
                                {
                                    "modality": "image",
                                    "prompt": "Minimalist studio photograph of a ceramic desk lamp on warm stone.",
                                }
                            ),
                        },
                    }
                ]
            }
            _write_sse_reply(self, delta, "tool_calls")

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{port}/v1", thread


def _wait_ready(base_url: str, proc: subprocess.Popen[bytes], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"lampd exited prematurely with code {proc.returncode}")
        try:
            with urllib.request.urlopen(f"{base_url}/readyz", timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except (urllib.error.URLError, TimeoutError, OSError):
            pass
        time.sleep(0.15)
    raise TimeoutError(f"lampd did not become ready at {base_url} within {timeout}s")


def _resolve_lampd(cli_arg: str | None) -> str:
    candidate = cli_arg or os.environ.get("LAMP_TEST_LAMPD_BIN") or "/tmp/lampd"
    if not os.path.isfile(candidate) or not os.access(candidate, os.X_OK):
        raise FileNotFoundError(
            f"lampd binary not found or not executable: {candidate}. Pass --lampd or set LAMP_TEST_LAMPD_BIN."
        )
    return candidate


def _write_config(path: Path, port: int, media_dir: Path, mock_url: str) -> None:
    config = f"""listen: "127.0.0.1:{port}"
interop_public_origin: "http://127.0.0.1:{port}"
passwordless_local_fixture: true
edge: {{enabled: false}}
dev_mock_hands: true
sync_call_context: true
storage: {{driver: memory}}
media_dir: "{media_dir.as_posix()}"
tenant_apps:
  - id: "creative-studio-demo"
    name: "Creative Studio Demo"
    api_key_env: "LAMP_DEMO_APP_KEY"
    allowed_agent_ids: ["dot-default"]
    daily_token_quota: 0
    status: "ACTIVE"
profiles:
  primary:
    tool_names: [current_time, search_tools, search_memory, get_task_status, canvas_create, canvas_patch, canvas_read, generate_media, plan_write, plan_update]
  worker:
    tool_names: [current_time, search_tools, canvas_create, canvas_patch, canvas_read, generate_media, plan_write, plan_update]
providers:
  degraded_model_role: dot.economy
  endpoints:
    mock-chat:
      protocol: openai-chat
      base_url: "{mock_url}"
      api_key_env: ""
      model: mock-studio
      timeout: 15s
      max_concurrency: 4
    fixture: {{protocol: loopback, model: fixture, timeout: 15s, max_concurrency: 4}}
    simulated-call: {{protocol: scripted-loopback, model: scripted, timeout: 30m, max_concurrency: 4}}
    media-fixture: {{protocol: media-mock, model: fixture-assets, timeout: 5s, max_concurrency: 4}}
  routes:
    dot.economy: [fixture]
    dot.chat: [mock-chat]
    dot.compactor: [fixture]
    dot.realtime: [simulated-call]
    subagent.worker: [mock-chat]
    eval.judge: [fixture]
    evolution.architect: [fixture]
    security.verifier: [fixture]
    memory.embedding: [fixture]
    media.image: [media-fixture]
    media.audio: [media-fixture]
    media.video: [media-fixture]
"""
    path.write_text(config, encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Creative Studio end-to-end against a disposable lampd.")
    parser.add_argument("--lampd", help="Path to lampd binary (defaults to LAMP_TEST_LAMPD_BIN or /tmp/lampd).")
    args = parser.parse_args()

    lampd_bin = _resolve_lampd(args.lampd)
    app = _load_app_module()
    tmpdir = Path(tempfile.mkdtemp(prefix="lamp-creative-studio-"))
    server = None
    proc: subprocess.Popen[bytes] | None = None
    stderr_log = tmpdir / "lampd.log"
    try:
        server, mock_url, _ = _start_mock_openai()
        port = _free_port()
        base_url = f"http://127.0.0.1:{port}"
        cfg_path = tmpdir / "lamp.yaml"
        _write_config(cfg_path, port, tmpdir / "media", mock_url)

        app_key = "demo-creative-" + secrets.token_hex(24)
        env = os.environ.copy()
        env["LAMP_DEMO_APP_KEY"] = app_key
        env["LAMP_CALL_SIGNING_KEY"] = secrets.token_hex(32)

        with stderr_log.open("wb") as log_file:
            proc = subprocess.Popen(
                [lampd_bin, "-roles", "all", "-config", str(cfg_path)],
                env=env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )
            _wait_ready(base_url, proc)
            result = app.run_creative_studio_flow(
                base_url,
                app_key=app_key,
                agent_id="dot-default",
                user_id="designer-1",
            )
            print("PASS Creative Studio verification:")
            print(json.dumps(result, indent=2))
            return 0
    except Exception:
        if stderr_log.exists():
            print("--- lampd.log ---", file=sys.stderr)
            print(stderr_log.read_text(encoding="utf-8", errors="replace")[-4000:], file=sys.stderr)
        raise
    finally:
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        if server is not None:
            server.shutdown()
            server.server_close()
        shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
