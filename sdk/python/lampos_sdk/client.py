from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Iterator
import urllib.error
import urllib.parse
import urllib.request


class LamposError(RuntimeError):
    """HTTP or protocol error returned by a LampOS Gateway."""

    def __init__(self, status: int, message: str, code: str | None = None, details: Any = None) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.details = details


@dataclass(frozen=True)
class StreamEvent:
    event: str
    data: dict[str, Any]
    id: str | None = None
    seq_no: int | None = None
    session_id: str | None = None
    run_id: str | None = None


class LamposClient:
    """Official zero-dependency Python client for the LampOS Gateway API."""

    def __init__(
        self,
        base_url: str,
        *,
        access_token: str | None = None,
        refresh_token: str | None = None,
        api_prefix: str = "/v1/agent-api",
        timeout: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_prefix = api_prefix.rstrip("/")
        self.access_token = access_token
        self.refresh_token = refresh_token
        self.timeout = timeout

    def login_passwordless(
        self,
        *,
        handle: str | None = None,
        device_fingerprint: str | None = None,
        bootstrap_token: str | None = None,
    ) -> dict[str, str]:
        payload: dict[str, str] = {}
        if handle:
            payload["handle"] = handle
        if device_fingerprint:
            payload["device_fingerprint"] = device_fingerprint
        if bootstrap_token:
            payload["bootstrap_token"] = bootstrap_token
        tokens = self._request_json("POST", "/v1/auth/passwordless", payload, auth=False)
        self.access_token = tokens["access_token"]
        self.refresh_token = tokens["refresh_token"]
        return tokens

    def refresh_session(self) -> dict[str, str]:
        if not self.refresh_token:
            raise LamposError(401, "No refresh token available")
        tokens = self._request_json(
            "POST",
            "/v1/auth/refresh",
            {"refresh_token": self.refresh_token},
            auth=False,
        )
        self.access_token = tokens["access_token"]
        self.refresh_token = tokens["refresh_token"]
        return tokens

    def me(self) -> dict[str, Any]:
        return self._request_json("GET", "/v1/me")

    def send_message(
        self,
        session_id: str,
        text: str,
        *,
        idempotency_key: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        headers: dict[str, str] = {}
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        body: dict[str, Any] = {"text": text}
        if metadata is not None:
            body["metadata"] = metadata
        path = f"{self.api_prefix}/sessions/{urllib.parse.quote(session_id, safe='')}/messages"
        return self._request_json("POST", path, body, headers=headers)

    def send_agent_message(
        self,
        agent_id: str,
        text: str,
        *,
        session_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        headers: dict[str, str] = {}
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        body: dict[str, Any] = {"text": text}
        if session_id:
            body["session_id"] = session_id
        path = f"{self.api_prefix}/agents/{urllib.parse.quote(agent_id, safe='')}/messages"
        return self._request_json("POST", path, body, headers=headers)

    def get_run(self, run_id: str) -> dict[str, Any]:
        return self._request_json("GET", f"{self.api_prefix}/runs/{urllib.parse.quote(run_id, safe='')}")

    def cancel_run(self, run_id: str) -> None:
        self._request_json("POST", f"{self.api_prefix}/runs/{urllib.parse.quote(run_id, safe='')}/cancel")

    def approve_hitl(
        self,
        run_id: str,
        interaction_id: str,
        decision: str,
        *,
        modified_args: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"interaction_id": interaction_id, "decision": decision}
        if modified_args is not None:
            body["modified_args"] = modified_args
        return self._request_json(
            "POST",
            f"{self.api_prefix}/runs/{urllib.parse.quote(run_id, safe='')}/hitl",
            body,
        )

    def respond_to_question(
        self,
        run_id: str,
        interaction_id: str,
        *,
        selected_option_ids: list[str] | None = None,
        freeform_text: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"interaction_id": interaction_id}
        if selected_option_ids is not None:
            body["selected_option_ids"] = selected_option_ids
        if freeform_text is not None:
            body["freeform_text"] = freeform_text
        return self._request_json(
            "POST",
            f"{self.api_prefix}/runs/{urllib.parse.quote(run_id, safe='')}/respond",
            body,
        )

    def steer_session(self, session_id: str, text: str) -> dict[str, Any]:
        return self._request_json(
            "POST",
            f"{self.api_prefix}/sessions/{urllib.parse.quote(session_id, safe='')}/steer",
            {"text": text},
        )

    def fork_session(
        self,
        session_id: str,
        *,
        operation_id: str,
        seq_no: int,
        checkpoint_id: str | None = None,
        fork_workspace: bool | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"operation_id": operation_id, "seq_no": seq_no}
        if checkpoint_id:
            body["checkpoint_id"] = checkpoint_id
        if fork_workspace is not None:
            body["fork_workspace"] = fork_workspace
        return self._request_json(
            "POST",
            f"{self.api_prefix}/sessions/{urllib.parse.quote(session_id, safe='')}/fork",
            body,
        )

    def rewind_session(
        self,
        session_id: str,
        *,
        operation_id: str,
        mode: str,
        target_seq_no: int,
        checkpoint_id: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "operation_id": operation_id,
            "mode": mode,
            "target_seq_no": target_seq_no,
        }
        if checkpoint_id:
            body["checkpoint_id"] = checkpoint_id
        return self._request_json(
            "POST",
            f"{self.api_prefix}/sessions/{urllib.parse.quote(session_id, safe='')}/rewind",
            body,
        )

    def start_call(
        self,
        *,
        session_id: str | None = None,
        mode: str = "audio",
        transport: str = "livekit",
        sync_call_context: bool = True,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "mode": mode,
            "transport": transport,
            "sync_call_context": sync_call_context,
        }
        if session_id:
            body["session_id"] = session_id
        return self._request_json("POST", "/v1/realtime/calls", body)

    def list_connectors(self) -> list[dict[str, Any]]:
        res = self._request_json("GET", "/v1/connectors")
        return list(res.get("connections", []))

    def trigger_evolution(self, agent_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        path = f"{self.api_prefix}/agents/{urllib.parse.quote(agent_id, safe='')}/evolution/trigger"
        return self._request_json("POST", path, payload or {})

    def list_evolution_campaigns(self, agent_id: str) -> list[dict[str, Any]]:
        path = f"{self.api_prefix}/agents/{urllib.parse.quote(agent_id, safe='')}/evolution/campaigns"
        res = self._request_json("GET", path)
        return res if isinstance(res, list) else list(res.get("campaigns", []))

    def stream_session(
        self,
        session_id: str,
        *,
        after_seq: int | None = None,
        last_event_id: str | None = None,
    ) -> Iterator[StreamEvent]:
        query = f"?after_seq={after_seq}" if after_seq is not None else ""
        path = f"{self.api_prefix}/sessions/{urllib.parse.quote(session_id, safe='')}/stream{query}"
        headers = {"Accept": "text/event-stream"}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id

        with self._open("GET", path, None, headers=headers, auth=True) as resp:
            event_name = "message"
            event_id: str | None = None
            data_lines: list[str] = []

            def flush() -> StreamEvent | None:
                nonlocal event_name, event_id, data_lines
                if not data_lines:
                    event_name = "message"
                    event_id = None
                    return None
                raw = "\n".join(data_lines)
                data_lines = []
                try:
                    parsed = json.loads(raw)
                    if not isinstance(parsed, dict):
                        parsed = {"value": parsed}
                except json.JSONDecodeError:
                    parsed = {"text": raw}
                inner = parsed["data"] if isinstance(parsed.get("data"), dict) else parsed
                ev = StreamEvent(
                    event=parsed.get("type") if isinstance(parsed.get("type"), str) else event_name,
                    id=event_id,
                    seq_no=parsed.get("seq_no") if isinstance(parsed.get("seq_no"), int) else None,
                    session_id=parsed.get("session_id") if isinstance(parsed.get("session_id"), str) else None,
                    run_id=parsed.get("run_id") if isinstance(parsed.get("run_id"), str) else None,
                    data=inner,
                )
                event_name = "message"
                event_id = None
                return ev

            for raw_line in resp:
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                if line == "":
                    item = flush()
                    if item is not None:
                        yield item
                    continue
                if line.startswith(":"):
                    continue
                if ":" in line:
                    field, value = line.split(":", 1)
                    value = value[1:] if value.startswith(" ") else value
                else:
                    field, value = line, ""
                if field == "event":
                    event_name = value
                elif field == "id":
                    event_id = value
                elif field == "data":
                    data_lines.append(value)
            trailing = flush()
            if trailing is not None:
                yield trailing

    def _request_json(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        headers: dict[str, str] | None = None,
        auth: bool = True,
    ) -> Any:
        with self._open(method, path, body, headers=headers, auth=auth) as resp:
            if resp.status == 204:
                return None
            raw = resp.read()
            if not raw:
                return None
            return json.loads(raw.decode("utf-8"))

    def _open(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None,
        *,
        headers: dict[str, str] | None = None,
        auth: bool = True,
    ) -> Any:
        def build_req() -> urllib.request.Request:
            req_headers = dict(headers or {})
            data: bytes | None = None
            if body is not None:
                data = json.dumps(body).encode("utf-8")
                req_headers.setdefault("Content-Type", "application/json")
            if auth and self.access_token:
                req_headers["Authorization"] = f"Bearer {self.access_token}"
            return urllib.request.Request(
                f"{self.base_url}{path}",
                data=data,
                headers=req_headers,
                method=method,
            )

        try:
            return urllib.request.urlopen(build_req(), timeout=self.timeout)
        except urllib.error.HTTPError as exc:
            if auth and exc.code == 401 and self.refresh_token:
                exc.read()
                exc.close()
                self.refresh_session()
                try:
                    return urllib.request.urlopen(build_req(), timeout=self.timeout)
                except urllib.error.HTTPError as retry_exc:
                    raise self._to_error(retry_exc) from None
            raise self._to_error(exc) from None

    @staticmethod
    def _to_error(exc: urllib.error.HTTPError) -> LamposError:
        raw = exc.read().decode("utf-8", errors="replace")
        details: Any = None
        code: str | None = None
        msg = f"LampOS request failed ({exc.code})"
        try:
            details = json.loads(raw)
            if isinstance(details, dict):
                code = details.get("code") if isinstance(details.get("code"), str) else None
                msg = str(details.get("error") or details.get("message") or code or msg)
        except json.JSONDecodeError:
            if raw.strip():
                msg = raw.strip()
        return LamposError(exc.code, msg, code=code, details=details)
