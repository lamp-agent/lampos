"""Autonomous Workspace reference application using only public LampOS Agent API routes."""
from __future__ import annotations

import hashlib
import io
import ipaddress
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile
from collections.abc import Callable
from typing import Any

API_PREFIX = "/v1/agent-api"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


class WorkspaceAPIError(RuntimeError):
    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"HTTP {status}: {body}")
        self.status = status
        self.body = body


def _validate_origin(origin: str) -> str:
    parsed = urllib.parse.urlsplit(origin)
    host = parsed.hostname or ""
    try:
        is_loopback = host == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        is_loopback = False
    if (
        not host
        or parsed.username is not None
        or parsed.query
        or parsed.fragment
        or parsed.path not in ("", "/")
        or (parsed.scheme != "https" and not (parsed.scheme == "http" and is_loopback))
    ):
        raise ValueError("LAMP_BASE_URL must be an HTTPS origin or loopback HTTP origin")
    return origin.rstrip("/")


def build_deliverable_zip(session_id: str, goal: str) -> bytes:
    """Create a deterministic ZIP deliverable containing Markdown and JSON summaries."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        report = (
            f"# Deliverable Report\n\n"
            f"- Session: `{session_id}`\n"
            f"- Goal: {goal}\n"
            f"- Status: Verified end-to-end\n"
        )
        zf.writestr("report.md", report.encode("utf-8"))
        zf.writestr(
            "summary.json",
            json.dumps({"session_id": session_id, "goal": goal, "status": "complete"}, indent=2).encode("utf-8"),
        )
    return buf.getvalue()


class AgentAPIClient:
    """Thin stdlib client bound to one tenant app key and acting user."""

    def __init__(
        self,
        base_url: str,
        *,
        app_key: str,
        user_id: str,
        actor_id: str | None = None,
        actor_type: str = "HUMAN",
        timeout: float = 30.0,
    ) -> None:
        if len(app_key) < 32:
            raise ValueError("app_key must be at least 32 characters")
        self.base_url = _validate_origin(base_url)
        self.timeout = timeout
        self.headers = {
            "X-Lamp-App-Key": app_key,
            "X-Lamp-User-ID": user_id,
            "X-Lamp-Actor-ID": actor_id or user_id,
            "X-Lamp-Actor-Type": actor_type,
        }
        self._opener = urllib.request.build_opener(_NoRedirect())

    def request_raw(
        self,
        method: str,
        path: str,
        *,
        body: bytes | None = None,
        content_type: str | None = None,
        headers: dict[str, str] | None = None,
        authenticated: bool = True,
    ) -> tuple[int, dict[str, str], bytes]:
        req_headers = dict(headers or {})
        if authenticated:
            req_headers.update(self.headers)
        if content_type:
            req_headers["Content-Type"] = content_type
        req = urllib.request.Request(
            self.base_url + path, data=body, method=method, headers=req_headers
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                return resp.status, resp_headers, resp.read()
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            raise WorkspaceAPIError(exc.code, err_body) from None

    def request_json(
        self,
        method: str,
        path: str,
        *,
        payload: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, dict[str, str], Any]:
        body = None
        content_type = None
        if payload is not None:
            body = json.dumps(payload, allow_nan=False).encode("utf-8")
            content_type = "application/json"
        status, resp_headers, raw = self.request_raw(
            method, path, body=body, content_type=content_type, headers=headers
        )
        data = json.loads(raw.decode("utf-8")) if raw else None
        return status, resp_headers, data

    def send_agent_message(
        self,
        agent_id: str,
        *,
        text: str,
        external_session_key: str,
        external_message_id: str,
    ) -> dict[str, Any]:
        payload = {
            "external_session_key": external_session_key,
            "external_message_id": external_message_id,
            "upsert_session": True,
            "topology": "DIRECT",
            "delivery_mode": "TRIGGER_RUN",
            "text": text,
        }
        _, _, data = self.request_json(
            "POST",
            f"{API_PREFIX}/agents/{urllib.parse.quote(agent_id, safe='')}/messages",
            payload=payload,
        )
        return data

    def get_plan(self, session_id: str, *, run_id: str | None = None) -> dict[str, Any]:
        sid = urllib.parse.quote(session_id, safe="")
        query = f"?{urllib.parse.urlencode({'run_id': run_id})}" if run_id else ""
        _, _, data = self.request_json("GET", f"{API_PREFIX}/sessions/{sid}/plan{query}")
        return data

    def steer_session(self, session_id: str, text: str, *, idempotency_key: str) -> tuple[int, Any]:
        sid = urllib.parse.quote(session_id, safe="")
        status, _, data = self.request_json(
            "POST",
            f"{API_PREFIX}/sessions/{sid}/steer",
            payload={"text": text},
            headers={"Idempotency-Key": idempotency_key},
        )
        return status, data

    def list_queue(self, session_id: str) -> list[dict[str, Any]]:
        sid = urllib.parse.quote(session_id, safe="")
        _, _, data = self.request_json("GET", f"{API_PREFIX}/sessions/{sid}/queue")
        return data if isinstance(data, list) else data.get("items", [])

    def wait_for_run(self, run_id: str, *, timeout: float = 30.0, poll_interval: float = 0.15) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        terminal = {"COMPLETED", "COMPLETED_SUPPRESSED", "FAILED", "CANCELLED"}
        last: dict[str, Any] = {}
        while time.monotonic() < deadline:
            _, _, data = self.request_json("GET", f"{API_PREFIX}/runs/{urllib.parse.quote(run_id, safe='')}")
            last = data
            if data.get("status") in terminal:
                return data
            time.sleep(poll_interval)
        raise TimeoutError(f"Run {run_id} did not finish within {timeout}s (last={last})")

    def upload_artifact(self, session_id: str, content: bytes, content_type: str = "application/zip") -> dict[str, Any]:
        sid = urllib.parse.quote(session_id, safe="")
        status, _, raw = self.request_raw(
            "POST", f"{API_PREFIX}/sessions/{sid}/artifacts", body=content, content_type=content_type
        )
        if status != 201:
            raise WorkspaceAPIError(status, raw.decode("utf-8", errors="replace"))
        return json.loads(raw.decode("utf-8"))

    def get_artifact_metadata(self, session_id: str, artifact_id: str) -> dict[str, Any]:
        sid = urllib.parse.quote(session_id, safe="")
        aid = urllib.parse.quote(artifact_id, safe="")
        _, _, data = self.request_json("GET", f"{API_PREFIX}/sessions/{sid}/artifacts/{aid}")
        return data

    def download_artifact(self, session_id: str, artifact_id: str) -> bytes:
        sid = urllib.parse.quote(session_id, safe="")
        aid = urllib.parse.quote(artifact_id, safe="")
        _, _, access = self.request_json("GET", f"{API_PREFIX}/sessions/{sid}/artifacts/{aid}/access")
        signed_url = access["url"]
        if signed_url.startswith("/"):
            path = signed_url
        else:
            parsed = urllib.parse.urlsplit(signed_url)
            path = parsed.path + (f"?{parsed.query}" if parsed.query else "")
        status, _, content = self.request_raw("GET", path, authenticated=False)
        if status != 200:
            raise WorkspaceAPIError(status, f"artifact download failed for {artifact_id}")
        return content

    def probe_computer(self, session_id: str) -> tuple[int, str]:
        sid = urllib.parse.quote(session_id, safe="")
        try:
            status, _, raw = self.request_raw("GET", f"{API_PREFIX}/sessions/{sid}/computer")
            return status, raw.decode("utf-8", errors="replace")
        except WorkspaceAPIError as exc:
            return exc.status, exc.body


def run_autonomous_workspace_flow(
    base_url: str,
    *,
    app_key: str,
    agent_id: str,
    user_id: str,
    session_key: str | None = None,
    on_steered: Callable[[], None] | None = None,
) -> dict[str, Any]:
    client = AgentAPIClient(base_url, app_key=app_key, user_id=user_id)
    room_key = session_key or f"autonomous-workspace-{uuid.uuid4().hex[:12]}"

    # 1. Start a multi-step specialist run.
    receipt = client.send_agent_message(
        agent_id,
        text="Prepare a quarterly operations brief with a structured execution plan.",
        external_session_key=room_key,
        external_message_id=f"task-{uuid.uuid4().hex[:12]}",
    )
    session_id = receipt["session_id"]
    run_id = receipt["run_id"]

    # 2. Poll until the structured plan ledger is visible via /plan.
    plan_payload: dict[str, Any] | None = None
    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        snapshot = client.get_plan(session_id)
        if snapshot.get("plan"):
            plan_payload = snapshot
            break
        time.sleep(0.1)
    if not plan_payload or not plan_payload.get("plan"):
        raise AssertionError(f"Expected structured plan on session {session_id}, got none")

    plan = plan_payload["plan"]
    goal = plan.get("goal", "")
    items = plan.get("items", [])
    if not goal or not items:
        raise AssertionError(f"Plan missing goal or items: {plan}")

    # 3. Send mid-run /steer course correction (with Idempotency-Key).
    steer_key = f"steer-{uuid.uuid4().hex[:12]}"
    steer_status, steer_receipt = client.steer_session(
        session_id,
        "Prioritize the cost breakdown section before the milestone timeline.",
        idempotency_key=steer_key,
    )
    if steer_status != 202:
        raise AssertionError(f"Expected HTTP 202 from /steer, got {steer_status}: {steer_receipt}")
    if on_steered is not None:
        on_steered()

    # 4. Inspect queue endpoint.
    queue_items = client.list_queue(session_id)

    # 5. Wait for run completion.
    run = client.wait_for_run(run_id)
    if run.get("status") != "COMPLETED":
        raise AssertionError(f"Expected COMPLETED run, got {run}")

    # 6. Upload final deliverable ZIP artifact, inspect metadata, download & verify SHA-256.
    deliverable_bytes = build_deliverable_zip(session_id, goal)
    expected_sha256 = hashlib.sha256(deliverable_bytes).hexdigest()

    uploaded = client.upload_artifact(session_id, deliverable_bytes, "application/zip")
    artifact_id = uploaded["id"] if "id" in uploaded else uploaded["artifact_id"]
    meta = client.get_artifact_metadata(session_id, artifact_id)
    downloaded = client.download_artifact(session_id, artifact_id)
    actual_sha256 = hashlib.sha256(downloaded).hexdigest()
    if actual_sha256 != expected_sha256:
        raise AssertionError(
            f"SHA-256 mismatch for artifact {artifact_id}: expected {expected_sha256}, got {actual_sha256}"
        )

    # 7. Probe computer/preview contract: 200 when sandbox enabled, 503/404 when disabled; never 403.
    computer_status, computer_body = client.probe_computer(session_id)
    if computer_status == 403:
        raise AssertionError(f"Computer endpoint unexpectedly auth-blocked (403): {computer_body}")
    if computer_status not in (200, 404, 503):
        raise AssertionError(f"Unexpected computer endpoint status {computer_status}: {computer_body}")

    return {
        "session_id": session_id,
        "run_id": run_id,
        "plan_goal": goal,
        "plan_items": len(items),
        "steer_status": steer_status,
        "queue_depth": len(queue_items),
        "artifact_id": artifact_id,
        "artifact_mime": meta.get("mime_type") or meta.get("MIME"),
        "artifact_sha256": actual_sha256,
        "computer_status": computer_status,
    }


def main() -> int:
    base_url = os.environ.get("LAMP_BASE_URL", "http://127.0.0.1:8080")
    app_key = os.environ.get("LAMP_APP_KEY", "")
    agent_id = os.environ.get("LAMP_AGENT_ID", "dot-default")
    user_id = os.environ.get("LAMP_USER_ID", "operator-1")
    if not app_key:
        print("Set LAMP_APP_KEY (and optionally LAMP_BASE_URL, LAMP_AGENT_ID, LAMP_USER_ID).", file=sys.stderr)
        return 2
    summary = run_autonomous_workspace_flow(base_url, app_key=app_key, agent_id=agent_id, user_id=user_id)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
