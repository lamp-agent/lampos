"""Creative Studio reference application using only public LampOS Agent API routes."""
from __future__ import annotations

import base64
import ipaddress
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any

API_PREFIX = "/v1/agent-api"
PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
# Minimal valid 1x1 PNG (RGBA) used as a multimodal reference image in demos.
DEMO_REFERENCE_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


class StudioAPIError(RuntimeError):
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
        if not path.startswith("/"):
            raise ValueError(f"Expected absolute path, got {path!r}")
        req_headers = dict(headers or {})
        if authenticated:
            req_headers.update(self.headers)
        if content_type:
            req_headers["Content-Type"] = content_type
        req = urllib.request.Request(
            self.base_url + path,
            data=body,
            method=method,
            headers=req_headers,
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                return resp.status, resp_headers, resp.read()
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            raise StudioAPIError(exc.code, err_body) from None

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

    def upload_attachment(self, image_bytes: bytes, content_type: str = "image/png") -> dict[str, str]:
        status, _, raw = self.request_raw(
            "POST", f"{API_PREFIX}/attachments", body=image_bytes, content_type=content_type
        )
        if status != 201:
            raise StudioAPIError(status, raw.decode("utf-8", errors="replace"))
        return json.loads(raw.decode("utf-8"))

    def send_agent_message(
        self,
        agent_id: str,
        *,
        text: str,
        external_session_key: str,
        external_message_id: str,
        attachment_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "external_session_key": external_session_key,
            "external_message_id": external_message_id,
            "upsert_session": True,
            "topology": "DIRECT",
            "delivery_mode": "TRIGGER_RUN",
            "text": text,
        }
        if attachment_ids:
            payload["attachment_ids"] = attachment_ids
        _, _, data = self.request_json(
            "POST", f"{API_PREFIX}/agents/{urllib.parse.quote(agent_id, safe='')}/messages", payload=payload
        )
        return data

    def wait_for_run(self, run_id: str, *, timeout: float = 30.0, poll_interval: float = 0.2) -> dict[str, Any]:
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

    def list_events(self, session_id: str, *, after_seq: int = 0, limit: int = 100) -> list[dict[str, Any]]:
        query = urllib.parse.urlencode({"after_seq": after_seq, "limit": limit})
        _, _, data = self.request_json(
            "GET", f"{API_PREFIX}/sessions/{urllib.parse.quote(session_id, safe='')}/events?{query}"
        )
        return data if isinstance(data, list) else data.get("events", data.get("items", []))

    def get_canvas(self, canvas_id: str, session_id: str) -> tuple[dict[str, Any], str]:
        query = urllib.parse.urlencode({"session_id": session_id})
        _, headers, data = self.request_json(
            "GET", f"{API_PREFIX}/canvases/{urllib.parse.quote(canvas_id, safe='')}?{query}"
        )
        return data, headers.get("etag", "")

    def update_canvas(
        self,
        canvas_id: str,
        session_id: str,
        *,
        expected_revision: int,
        content: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        query = urllib.parse.urlencode({"session_id": session_id})
        _, _, data = self.request_json(
            "PUT",
            f"{API_PREFIX}/canvases/{urllib.parse.quote(canvas_id, safe='')}?{query}",
            payload={"expected_revision": expected_revision, "content": content},
            headers={
                "If-Match": f'"{expected_revision}"',
                "Idempotency-Key": idempotency_key,
            },
        )
        return data

    def list_canvas_revisions(self, canvas_id: str, session_id: str) -> list[dict[str, Any]]:
        query = urllib.parse.urlencode({"session_id": session_id})
        _, _, data = self.request_json(
            "GET", f"{API_PREFIX}/canvases/{urllib.parse.quote(canvas_id, safe='')}/revisions?{query}"
        )
        return data.get("revisions", [])

    def download_artifact(self, session_id: str, artifact_id: str) -> tuple[dict[str, Any], bytes]:
        sid = urllib.parse.quote(session_id, safe="")
        aid = urllib.parse.quote(artifact_id, safe="")
        _, _, access = self.request_json("GET", f"{API_PREFIX}/sessions/{sid}/artifacts/{aid}/access")
        signed_url = access["url"]
        if signed_url.startswith("/"):
            path = signed_url
        else:
            parsed = urllib.parse.urlsplit(signed_url)
            path = parsed.path + (f"?{parsed.query}" if parsed.query else "")
        # Download with the short-lived ticket directly (no extra headers required).
        status, _, content = self.request_raw("GET", path, authenticated=False)
        if status != 200:
            raise StudioAPIError(status, f"artifact download failed for {artifact_id}")
        return access, content


def _extract_tool_json(event: dict[str, Any]) -> dict[str, Any] | None:
    for candidate in (event.get("text"), event.get("content")):
        if isinstance(candidate, str) and candidate.strip().startswith("{"):
            try:
                parsed = json.loads(candidate)
                if isinstance(parsed, dict):
                    return parsed
            except json.JSONDecodeError:
                pass
    return None


def _discover_ids(events: list[dict[str, Any]]) -> tuple[str | None, str | None]:
    artifact_id: str | None = None
    canvas_id: str | None = None
    for ev in events:
        obj = _extract_tool_json(ev)
        if obj:
            if not artifact_id and isinstance(obj.get("artifact_id"), str) and obj.get("mime_type", "").startswith("image/"):
                artifact_id = obj["artifact_id"]
            if not canvas_id and isinstance(obj.get("canvas_id"), str):
                canvas_id = obj["canvas_id"]
            if not canvas_id and isinstance(obj.get("document"), dict) and isinstance(obj["document"].get("id"), str):
                canvas_id = obj["document"]["id"]
        text = ev.get("text") or ""
        if isinstance(text, str):
            if not artifact_id:
                m = re.search(r'<lamp-media\s+id="([^"]+)"', text)
                if m:
                    artifact_id = m.group(1)
            if not canvas_id:
                m = re.search(r'<lamp-canvas\s+id="([^"]+)"', text)
                if m:
                    canvas_id = m.group(1)
    return artifact_id, canvas_id


def run_creative_studio_flow(
    base_url: str,
    *,
    app_key: str,
    agent_id: str,
    user_id: str,
    reference_png: bytes = DEMO_REFERENCE_PNG,
    session_key: str | None = None,
) -> dict[str, Any]:
    client = AgentAPIClient(base_url, app_key=app_key, user_id=user_id)
    room_key = session_key or f"creative-studio-{uuid.uuid4().hex[:12]}"

    # 1. Upload multimodal reference image.
    uploaded = client.upload_attachment(reference_png, "image/png")
    attachment_id = uploaded["attachment_id"]
    if uploaded.get("media_type") != "image/png":
        raise AssertionError(f"Expected image/png attachment, got {uploaded}")

    # 2. Send multimodal turn referencing the uploaded asset.
    receipt = client.send_agent_message(
        agent_id,
        text="Create a studio product visual inspired by this reference and draft a campaign brief canvas.",
        external_session_key=room_key,
        external_message_id=f"brief-{uuid.uuid4().hex[:12]}",
        attachment_ids=[attachment_id],
    )
    session_id = receipt["session_id"]
    run_id = receipt["run_id"]

    # 3. Wait for run completion and inspect session events.
    run = client.wait_for_run(run_id)
    if run.get("status") != "COMPLETED":
        raise AssertionError(f"Expected COMPLETED run, got {run}")

    events = client.list_events(session_id)
    artifact_id, canvas_id = _discover_ids(events)
    if not artifact_id:
        raise AssertionError(f"No generated image artifact_id found in session events: {events}")
    if not canvas_id:
        raise AssertionError(f"No canvas_id found in session events: {events}")

    # 4. Read collaborative canvas and verify optimistic concurrency via If-Match.
    canvas_doc, etag = client.get_canvas(canvas_id, session_id)
    rev = int(canvas_doc["current_revision"])
    updated_content = (
        f"{canvas_doc['content'].rstrip()}\n\n"
        f"## Review Notes\n\n"
        f"- Reference attachment: `{attachment_id}`\n"
        f"- Approved visual artifact: `{artifact_id}`\n"
    )
    updated_doc = client.update_canvas(
        canvas_id,
        session_id,
        expected_revision=rev,
        content=updated_content,
        idempotency_key=f"review-{uuid.uuid4().hex[:12]}",
    )
    if int(updated_doc["current_revision"]) != rev + 1:
        raise AssertionError(f"Expected revision {rev + 1}, got {updated_doc}")

    # 5. Check canvas revision history.
    revisions = client.list_canvas_revisions(canvas_id, session_id)
    if len(revisions) < 2:
        raise AssertionError(f"Expected at least 2 canvas revisions, got {revisions}")

    # 6. Download generated artifact via signed access link and verify PNG magic bytes.
    access, png_bytes = client.download_artifact(session_id, artifact_id)
    if not png_bytes.startswith(PNG_MAGIC):
        raise AssertionError(f"Downloaded artifact {artifact_id} is not a valid PNG ({len(png_bytes)} bytes)")

    return {
        "session_id": session_id,
        "run_id": run_id,
        "attachment_id": attachment_id,
        "artifact_id": artifact_id,
        "artifact_bytes": len(png_bytes),
        "canvas_id": canvas_id,
        "initial_etag": etag,
        "canvas_revision": updated_doc["current_revision"],
        "revision_count": len(revisions),
        "access_expires_at": access.get("expires_at"),
    }


def main() -> int:
    base_url = os.environ.get("LAMP_BASE_URL", "http://127.0.0.1:8080")
    app_key = os.environ.get("LAMP_APP_KEY", "")
    agent_id = os.environ.get("LAMP_AGENT_ID", "dot-default")
    user_id = os.environ.get("LAMP_USER_ID", "designer-1")
    if not app_key:
        print("Set LAMP_APP_KEY (and optionally LAMP_BASE_URL, LAMP_AGENT_ID, LAMP_USER_ID).", file=sys.stderr)
        return 2
    summary = run_creative_studio_flow(base_url, app_key=app_key, agent_id=agent_id, user_id=user_id)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
