"""Self-contained offline verification for the Ambient Companion reference app."""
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
    spec = importlib.util.spec_from_file_location("ambient_companion_app", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _start_mock_openai() -> tuple[http.server.ThreadingHTTPServer, str, threading.Thread]:
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_POST(self) -> None:  # noqa: N802
            if not self.path.startswith("/v1/chat/completions"):
                self.send_error(404)
                return
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            reply = "Good morning. Focus on your morning design review and keep evening quiet hours clear."
            payload = (
                f'data: {json.dumps({"model": "mock-companion", "choices": [{"index": 0, "delta": {"content": reply}, "finish_reason": "stop"}]})}\n\n'
                'data: {"choices":[],"usage":{"prompt_tokens":18,"completion_tokens":14,"total_tokens":32}}\n\n'
                "data: [DONE]\n\n"
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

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
dev_mock_hands: false
sync_call_context: true
storage: {{driver: memory}}
media_dir: "{media_dir.as_posix()}"
tenant_apps:
  - id: "ambient-companion-demo"
    name: "Ambient Companion Demo"
    api_key_env: "LAMP_DEMO_APP_KEY"
    allowed_agent_ids: ["dot-default"]
    daily_token_quota: 500000
    status: "ACTIVE"
profiles:
  primary:
    tool_names: [current_time, search_tools, search_memory, get_task_status, schedule_wakeup, list_wakeups, cancel_wakeup]
  worker:
    tool_names: [current_time, search_tools, search_memory]
providers:
  degraded_model_role: dot.economy
  endpoints:
    mock-chat:
      protocol: openai-chat
      base_url: "{mock_url}"
      api_key_env: ""
      model: mock-companion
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
    parser = argparse.ArgumentParser(description="Verify Ambient Companion end-to-end against a disposable lampd.")
    parser.add_argument("--lampd", help="Path to lampd binary (defaults to LAMP_TEST_LAMPD_BIN or /tmp/lampd).")
    args = parser.parse_args()

    lampd_bin = _resolve_lampd(args.lampd)
    app = _load_app_module()
    tmpdir = Path(tempfile.mkdtemp(prefix="lamp-ambient-companion-"))
    server = None
    proc: subprocess.Popen[bytes] | None = None
    stderr_log = tmpdir / "lampd.log"
    try:
        server, mock_url, _ = _start_mock_openai()
        port = _free_port()
        base_url = f"http://127.0.0.1:{port}"
        cfg_path = tmpdir / "lamp.yaml"
        _write_config(cfg_path, port, tmpdir / "media", mock_url)

        app_key = "demo-companion-" + secrets.token_hex(24)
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
            result = app.run_ambient_companion_flow(
                base_url,
                app_key=app_key,
                agent_id="dot-default",
                user_id="member-1",
            )
            print("PASS Ambient Companion verification:")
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
