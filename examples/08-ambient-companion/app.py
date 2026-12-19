"""Ambient Companion reference application using only public LampOS Agent API routes."""
from __future__ import annotations

import ipaddress
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any

API_PREFIX = "/v1/agent-api"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


class CompanionAPIError(RuntimeError):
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
    """Thin stdlib client bound to one tenant app key and acting human user."""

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

    def request_json(
        self,
        method: str,
        path: str,
        *,
        payload: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        authenticated: bool = True,
    ) -> tuple[int, dict[str, str], Any]:
        req_headers = dict(headers or {})
        if authenticated:
            req_headers.update(self.headers)
        body = None
        if payload is not None:
            body = json.dumps(payload, allow_nan=False).encode("utf-8")
            req_headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base_url + path, data=body, method=method, headers=req_headers
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                raw = resp.read()
                data = json.loads(raw.decode("utf-8")) if raw else None
                return resp.status, resp_headers, data
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            raise CompanionAPIError(exc.code, err_body) from None

    def get_capabilities(self) -> list[str]:
        _, _, data = self.request_json("GET", "/v1/system/Capabilities", authenticated=False)
        caps = data.get("capabilities") or data.get("available") or []
        return list(caps)

    def put_core_memory(self, agent_id: str, content: str) -> dict[str, Any]:
        status, _, data = self.request_json(
            "PUT",
            f"{API_PREFIX}/memory/core",
            payload={"agent_id": agent_id, "content": content},
        )
        if status != 200:
            raise CompanionAPIError(status, json.dumps(data))
        return data

    def get_core_memory(self, agent_id: str) -> dict[str, Any]:
        query = urllib.parse.urlencode({"agent_id": agent_id})
        _, _, data = self.request_json("GET", f"{API_PREFIX}/memory/core?{query}")
        return data

    def create_fact_memory(
        self, agent_id: str, fact: str, *, salience: int = 7, kind: str = "SEMANTIC"
    ) -> dict[str, Any]:
        status, _, data = self.request_json(
            "POST",
            f"{API_PREFIX}/memory/items",
            payload={
                "agent_id": agent_id,
                "fact": fact,
                "kind": kind,
                "salience": salience,
            },
        )
        if status != 201:
            raise CompanionAPIError(status, json.dumps(data))
        return data

    def list_fact_memories(self, agent_id: str) -> list[dict[str, Any]]:
        query = urllib.parse.urlencode({"agent_id": agent_id})
        _, _, data = self.request_json("GET", f"{API_PREFIX}/memory/items?{query}")
        return data.get("items", [])

    def get_memory_evidence(self, memory_id: str) -> dict[str, Any]:
        _, _, data = self.request_json(
            "GET", f"{API_PREFIX}/memory/{urllib.parse.quote(memory_id, safe='')}/evidence"
        )
        return data

    def delete_fact_memory(self, memory_id: str) -> int:
        status, _, _ = self.request_json(
            "DELETE", f"{API_PREFIX}/memory/items/{urllib.parse.quote(memory_id, safe='')}"
        )
        return status

    def send_agent_message(
        self,
        agent_id: str,
        *,
        text: str,
        external_session_key: str,
        external_message_id: str,
        delivery_mode: str = "TRIGGER_RUN",
    ) -> dict[str, Any]:
        payload = {
            "external_session_key": external_session_key,
            "external_message_id": external_message_id,
            "upsert_session": True,
            "topology": "DIRECT",
            "delivery_mode": delivery_mode,
            "text": text,
        }
        _, _, data = self.request_json(
            "POST",
            f"{API_PREFIX}/agents/{urllib.parse.quote(agent_id, safe='')}/messages",
            payload=payload,
        )
        return data

    def wait_for_run(self, run_id: str, *, timeout: float = 20.0, poll_interval: float = 0.2) -> dict[str, Any]:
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

    def create_event_trigger(
        self,
        *,
        agent_id: str,
        session_id: str,
        instruction: str,
        operation_id: str,
        context_mode: str = "SESSION_MEMORY",
    ) -> dict[str, Any]:
        status, _, data = self.request_json(
            "POST",
            f"{API_PREFIX}/triggers",
            payload={
                "agent_id": agent_id,
                "session_id": session_id,
                "kind": "EVENT_STREAM",
                "instruction": instruction,
                "operation_id": operation_id,
                "context_mode": context_mode,
            },
        )
        if status != 201:
            raise CompanionAPIError(status, json.dumps(data))
        return data

    def list_event_triggers(self, *, agent_id: str, session_id: str) -> list[dict[str, Any]]:
        query = urllib.parse.urlencode(
            {"agent_id": agent_id, "session_id": session_id, "kind": "EVENT_STREAM"}
        )
        _, _, data = self.request_json("GET", f"{API_PREFIX}/triggers?{query}")
        return data if isinstance(data, list) else data.get("items", [])

    def delete_event_trigger(self, trigger_id: str, revision: int) -> int:
        status, _, _ = self.request_json(
            "DELETE",
            f"{API_PREFIX}/triggers/{urllib.parse.quote(trigger_id, safe='')}",
            headers={"If-Match": f'"{revision}"'},
        )
        return status

    def create_voice_call(self, session_id: str, *, transport: str = "websocket") -> dict[str, Any]:
        status, _, data = self.request_json(
            "POST",
            f"{API_PREFIX}/sessions/{urllib.parse.quote(session_id, safe='')}/calls",
            payload={"mode": "VOICE_ONLY", "transport": transport},
        )
        if status != 201:
            raise CompanionAPIError(status, json.dumps(data))
        return data

    def end_voice_call(self, session_id: str, call_id: str) -> int:
        status, _, _ = self.request_json(
            "DELETE",
            f"{API_PREFIX}/sessions/{urllib.parse.quote(session_id, safe='')}/calls/{urllib.parse.quote(call_id, safe='')}",
        )
        return status


def run_ambient_companion_flow(
    base_url: str,
    *,
    app_key: str,
    agent_id: str,
    user_id: str,
    session_key: str | None = None,
) -> dict[str, Any]:
    client = AgentAPIClient(base_url, app_key=app_key, user_id=user_id)
    room_key = session_key or f"ambient-companion-{uuid.uuid4().hex[:12]}"
    caps = client.get_capabilities()

    # 1. Core & fact memory management.
    core_text = "# Companion Profile\n- Keep morning check-ins under three sentences.\n- Highlight calendar conflicts first."
    core_written = client.put_core_memory(agent_id, core_text)
    core_read = client.get_core_memory(agent_id)
    if core_read.get("agent_id") != agent_id or "morning check-ins" not in core_read.get("content", ""):
        raise AssertionError(f"Core memory mismatch: {core_read}")

    fact_text = "Prefers quiet hours between 22:00 and 07:00 local time."
    created_fact = client.create_fact_memory(agent_id, fact_text, salience=8)
    memory_id = created_fact["id"]
    items = client.list_fact_memories(agent_id)
    if not any(item.get("id") == memory_id for item in items):
        raise AssertionError(f"Created fact {memory_id} missing from list: {items}")
    client.get_memory_evidence(memory_id)

    # 2. Open companion session with an initial greeting turn.
    receipt = client.send_agent_message(
        agent_id,
        text="Good morning! Summarize my focus priorities for today.",
        external_session_key=room_key,
        external_message_id=f"greet-{uuid.uuid4().hex[:12]}",
    )
    session_id = receipt["session_id"]
    run_id = receipt["run_id"]
    run = client.wait_for_run(run_id)
    if run.get("status") != "COMPLETED":
        raise AssertionError(f"Expected COMPLETED greeting run, got {run}")

    # 3. Context-aware EVENT_STREAM trigger with SESSION_MEMORY context mode.
    pulse_mode = "full" if "pulse_triggers" in caps else ("config_only" if "pulse_config_only" in caps else "unavailable")
    trigger = client.create_event_trigger(
        agent_id=agent_id,
        session_id=session_id,
        instruction="Alert the user gently when an urgent schedule conflict arrives, honoring quiet hours.",
        operation_id=f"trigger-{uuid.uuid4().hex[:12]}",
        context_mode="SESSION_MEMORY",
    )
    if trigger.get("context_mode") != "SESSION_MEMORY":
        raise AssertionError(f"Expected context_mode=SESSION_MEMORY, got {trigger}")

    listed_triggers = client.list_event_triggers(agent_id=agent_id, session_id=session_id)
    if not any(row.get("id") == trigger["id"] for row in listed_triggers):
        raise AssertionError(f"Created trigger {trigger['id']} missing from list: {listed_triggers}")

    # 4. Full-duplex session-bound voice call ticket handshake and teardown.
    grant = client.create_voice_call(session_id, transport="websocket")
    for field in ("call_id", "token", "signaling_url"):
        if not grant.get(field):
            raise AssertionError(f"Voice call grant missing {field!r}: {grant}")
    end_status = client.end_voice_call(session_id, grant["call_id"])
    if end_status != 204:
        raise AssertionError(f"Expected HTTP 204 ending voice call, got {end_status}")

    # 5. Clean up demo trigger and fact memory.
    del_trigger_status = client.delete_event_trigger(trigger["id"], int(trigger["revision"]))
    if del_trigger_status != 204:
        raise AssertionError(f"Expected HTTP 204 deleting trigger, got {del_trigger_status}")
    del_fact_status = client.delete_fact_memory(memory_id)
    if del_fact_status != 204:
        raise AssertionError(f"Expected HTTP 204 deleting memory item, got {del_fact_status}")

    return {
        "session_id": session_id,
        "run_id": run_id,
        "core_version": core_written.get("version"),
        "memory_id": memory_id,
        "pulse_mode": pulse_mode,
        "trigger_id": trigger["id"],
        "trigger_context_mode": trigger["context_mode"],
        "call_id": grant["call_id"],
        "signaling_url": grant["signaling_url"],
        "call_end_status": end_status,
        "background_event_dispatch": "enabled" if pulse_mode == "full" else "requires_postgres_scheduler",
    }


def main() -> int:
    base_url = os.environ.get("LAMP_BASE_URL", "http://127.0.0.1:8080")
    app_key = os.environ.get("LAMP_APP_KEY", "")
    agent_id = os.environ.get("LAMP_AGENT_ID", "dot-default")
    user_id = os.environ.get("LAMP_USER_ID", "member-1")
    if not app_key:
        print("Set LAMP_APP_KEY (and optionally LAMP_BASE_URL, LAMP_AGENT_ID, LAMP_USER_ID).", file=sys.stderr)
        return 2
    summary = run_ambient_companion_flow(base_url, app_key=app_key, agent_id=agent_id, user_id=user_id)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
