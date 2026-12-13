"""Server-side application credentials, external room ingress and signed deliveries."""
from __future__ import annotations

import hmac
import ipaddress
import json
import re
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Generator
from typing import Any, Literal, TypedDict, cast

from . import _events
from ._events import BusinessEventReceipt, BusinessEventStatus, BusinessEventTrigger
from .client import _NO_REASON, LamposClient, LamposError, StreamEvent, _body
from .creator import EvalEventDecision
from .types import (
    FeedbackReason,
    HitlDecision,
    RunReceipt,
    RunRecord,
    SessionEvent,
    SessionSummary,
)

ActorType = Literal["HUMAN", "AGENT", "SYSTEM"]
DeliveryMode = Literal["TRIGGER_RUN", "INGEST_ONLY"]
BriefingContentVerdict = Literal["correct", "incorrect"]
_NO_VERDICT = cast(BriefingContentVerdict, object())


class AppToken(TypedDict):
    access_token: str
    token_type: Literal["Bearer"]
    expires_in: int


class _MaybeTriggered(TypedDict, total=False):
    run_id: str


class ExternalReceipt(_MaybeTriggered):
    session_id: str
    event_id: str
    seq_no: int
    delivery_mode: DeliveryMode
    duplicate: bool
    stream_url: str


class _Room(TypedDict, total=False):
    external_session_key: str
    topology: Literal["DIRECT", "GROUP"]


class BusinessSession(SessionSummary, _Room):
    app_id: str
    viewer: dict[str, str]


class BusinessWebhook(TypedDict):
    event_id: str
    app_id: str
    agent_id: str
    session_id: str
    external_session_key: str
    trigger_external_message_id: str
    run_id: str
    event_type: str
    payload: dict[str, Any]
    created_at: str


def verify_business_webhook(
    body: bytes, *, signature: str, event_id: str, app_id: str, secret: str,
) -> BusinessWebhook:
    """Verify the untouched POST bytes before decoding. Deduplicate by (app_id, event_id) in durable storage."""
    key = secret.encode()
    if not 32 <= len(key) <= 1024 or not isinstance(body, bytes) or not app_id or not event_id:
        raise ValueError("Missing webhook credentials or raw bytes")
    expected = "sha256=" + hmac.digest(key, body, "sha256").hex()
    if not signature or not signature.isascii() or not hmac.compare_digest(signature, expected):
        raise ValueError("Invalid webhook signature")
    try:
        event = json.loads(body.decode("utf-8"))
    except ValueError:
        raise ValueError("Invalid webhook JSON") from None
    if (not isinstance(event, dict) or event.get("app_id") != app_id or event.get("event_id") != event_id
            or any(not isinstance(event.get(k), str) for k in BusinessWebhook.__required_keys__ - {"payload"})
            or not isinstance(event.get("payload"), dict) or not isinstance(event["payload"].get("status"), str)):
        raise ValueError("Unexpected webhook envelope")
    return cast(BusinessWebhook, event)


def _external(value: str) -> str:
    if (not isinstance(value, str) or not value or value.strip() != value or len(value.encode()) > 256
            or any(unicodedata.category(c) in ("Cc", "Cf") for c in value)):
        raise ValueError("Invalid external identifier")
    return value


def _segment(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value):
        raise ValueError("Invalid Agent API identifier")
    return value


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


class _AppTransport(LamposClient):
    """Reuse the Agent API codecs without personal login or refresh semantics."""
    def __init__(self, origin: str, headers: dict[str, str], timeout: float):
        url = urllib.parse.urlsplit(origin)
        host = url.hostname
        try:
            loopback = host == "localhost" or ipaddress.ip_address(host or "").is_loopback
        except ValueError:
            loopback = False
        if (not host or url.username is not None or url.query or url.fragment or url.path not in ("", "/")
                or url.scheme != "https" and not (url.scheme == "http" and loopback)):
            raise ValueError("Expected an HTTPS Gateway origin or loopback HTTP")
        if any(not value or not value.isascii() or not value.isprintable() or value.strip() != value
               for value in headers.values()):
            raise ValueError("Invalid application header")
        super().__init__(origin, timeout=timeout)
        self._headers = headers
        self._opener = urllib.request.build_opener(_NoRedirect())

    def _open(self, method: str, path: str, body: dict[str, Any] | bytes | None, *,
              headers: dict[str, str] | None = None, auth: bool = True) -> Any:
        if not auth or not path.startswith(self.api_prefix + "/"):
            raise ValueError("Application credentials require the Agent API")
        request_headers = {**(headers or {}), **self._headers}
        data = None
        if body is not None:
            request_headers["Content-Type"] = "application/json"
            data = body if isinstance(body, bytes) else json.dumps(body, allow_nan=False).encode()
        request = urllib.request.Request(self.base_url + path, data=data, method=method, headers=request_headers)
        try:
            return self._opener.open(request, timeout=self.timeout)
        except urllib.error.HTTPError as exc:
            raise self._to_error(exc) from None

    def event_request(self, method: str, suffix: str, status: int, body: dict[str, Any] | None = None,
                      *, headers: dict[str, str] | None = None) -> Any:
        raw = _events.encode(body) if body is not None else None
        with self._open(method, self.api_prefix + "/triggers" + suffix, raw, headers=headers) as response:
            if response.status != status:
                raise LamposError(502, "Unexpected trigger response status", "invalid_response")
            if status == 204:
                return None
            try:
                return json.load(response)
            except (ValueError, RecursionError):
                raise LamposError(502, "Invalid trigger response", "invalid_response") from None


class LamposBusinessClient:
    """One immutable acting identity. Construct another client to switch users or participants."""

    def __init__(
        self, base_url: str, *, app_key: str | None = None, user_id: str | None = None,
        actor_id: str | None = None, actor_type: ActorType = "HUMAN", display_name: str | None = None,
        access_token: str | None = None, timeout: float = 30.0,
    ):
        if (app_key is None) == (access_token is None) or actor_type not in ("HUMAN", "AGENT", "SYSTEM"):
            raise ValueError("Choose one application credential and a valid actor type")
        if app_key is not None:
            if not 32 <= len(app_key) <= 1024 or not user_id or len(user_id.encode()) > 255:
                raise ValueError("An app key requires a valid user_id")
            actor_id = user_id if actor_id is None else actor_id
            headers = {"X-Lamp-App-Key": app_key, "X-Lamp-User-ID": _external(user_id),
                       "X-Lamp-Actor-ID": _external(actor_id), "X-Lamp-Actor-Type": actor_type}
        else:
            if not access_token or user_id is not None:
                raise ValueError("A service bearer carries its own user identity")
            headers = {"Authorization": "Bearer " + access_token}
        if actor_id is None and (display_name is not None or actor_type != "HUMAN"):
            raise ValueError("An explicit participant requires actor_id")
        self._speaker = None if actor_id is None else {
            "actor_id": _external(actor_id), "actor_type": actor_type,
            "display_name": _external(actor_id if display_name is None else display_name),
        }
        self._uses_key = app_key is not None
        self._http = _AppTransport(base_url, headers, timeout)

    def exchange_token(self) -> AppToken:
        if not self._uses_key:
            raise ValueError("Token exchange requires an application key")
        return self._http._request_json(AppToken, "POST", self._http.api_prefix + "/auth/token")

    def get_session(self, session_id: str) -> BusinessSession:
        return self._http._request_json(BusinessSession, "GET", f"{self._http.api_prefix}/sessions/{_segment(session_id)}")

    def create_event_trigger(
        self, agent_id: str, *, session_id: str, instruction: str, operation_id: str,
        coalesce_window_ms: int | None = None, max_batch_size: int | None = None,
    ) -> BusinessEventTrigger:
        """Bind an unsigned EVENT_STREAM to an existing application session."""
        binding = {"agent_id": _events.agent(agent_id), "session_id": _events.uuid(session_id),
                   "operation_id": _external(operation_id)}
        body = _body(**binding, kind="EVENT_STREAM", instruction=_events.instruction(instruction))
        if coalesce_window_ms is not None:
            body["coalesce_window_ms"] = _events.positive(coalesce_window_ms, 86400000)
        if max_batch_size is not None:
            body["max_batch_size"] = _events.positive(max_batch_size, 32)
        return _events.trigger(self._http.event_request("POST", "", 201, body), **binding)

    def get_event_trigger(self, trigger_id: str) -> BusinessEventTrigger:
        key = _events.uuid(trigger_id)
        return _events.trigger(self._http.event_request("GET", "/" + key, 200), id=key)

    def list_event_triggers(
        self, agent_id: str, *, session_id: str, after: str | None = None, limit: int = 50,
    ) -> list[BusinessEventTrigger]:
        binding = {"agent_id": _events.agent(agent_id), "session_id": _events.uuid(session_id)}
        query = urllib.parse.urlencode(_body(**binding, kind="EVENT_STREAM", limit=_events.positive(limit, 200),
                                            after=_events.uuid(after) if after is not None else None))
        rows = self._http.event_request("GET", "?" + query, 200)
        if not isinstance(rows, list) or len(rows) > limit:
            raise LamposError(502, "Invalid event trigger list", "invalid_response")
        return [_events.trigger(row, **binding) for row in rows]

    def cancel_event_trigger(self, trigger_id: str, *, revision: int) -> None:
        """Cancel only an unsigned stream. Preserve the caller's revision across retries."""
        match = f'"{_events.positive(revision)}"'
        row = self.get_event_trigger(trigger_id)
        self._http.event_request("DELETE", "/" + row["id"], 204, headers={"If-Match": match})

    def push_event(self, trigger_id: str, payload: dict[str, Any], *, external_event_id: str,
                   trigger_revision: int) -> BusinessEventReceipt:
        """Queue an ordinary JSON event with a stable external ID and pinned trigger revision."""
        body = {"external_event_id": _external(external_event_id),
                "trigger_revision": _events.positive(trigger_revision), "payload": payload}
        row = self._http.event_request("POST", "/" + _events.uuid(trigger_id) + "/events", 202, body)
        if (not isinstance(row, dict) or row.get("external_event_id") != external_event_id
                or type(row.get("duplicate")) is not bool):
            raise LamposError(502, "Invalid trigger event receipt", "invalid_response")
        return cast(BusinessEventReceipt, row)

    def _require_business_human(self) -> None:
        if not self._uses_key or not self._speaker or self._speaker["actor_type"] != "HUMAN":
            raise ValueError("Expected the application key and original human participant")

    def get_event_status(self, trigger_id: str, *, external_event_id: str,
                         include_review: bool = False) -> BusinessEventStatus:
        """Resolve a receipt and optionally check review eligibility for a completed batch."""
        self._require_business_human()
        if type(include_review) is not bool:
            raise ValueError("include_review must be a boolean")
        path = "/" + _events.uuid(trigger_id) + "/event-status"
        body: dict[str, Any] = {"external_event_id": _external(external_event_id)}
        if include_review:
            body["include_review"] = True
        return _events.batch_status(self._http.event_request("POST", path, 200, body), include_review=include_review)

    def send_agent_message(
        self, agent_id: str, text: str, *, external_session_key: str, external_message_id: str,
        topology: Literal["DIRECT", "GROUP"] = "DIRECT", delivery_mode: DeliveryMode = "TRIGGER_RUN",
        reply_to_external_message_id: str | None = None, bot_hop_count: int | None = None,
    ) -> ExternalReceipt:
        """Open or reuse an app + Agent + external room binding and append one message."""
        if topology not in ("DIRECT", "GROUP"):
            raise ValueError("Invalid room topology")
        return self._submit(f"agents/{_segment(agent_id)}", text, external_message_id, delivery_mode,
                            reply_to_external_message_id, bot_hop_count, external_session_key=_external(external_session_key),
                            topology=topology, upsert_session=True)

    def send_message(
        self, session_id: str, text: str, *, external_message_id: str, delivery_mode: DeliveryMode = "TRIGGER_RUN",
        reply_to_external_message_id: str | None = None, bot_hop_count: int | None = None,
    ) -> ExternalReceipt:
        return self._submit(f"sessions/{_segment(session_id)}", text, external_message_id, delivery_mode,
                            reply_to_external_message_id, bot_hop_count)

    def _submit(self, target: str, text: str, message_id: str, mode: DeliveryMode,
                reply_to: str | None, hops: int | None, **room: Any) -> ExternalReceipt:
        if (_external(message_id).startswith("lamp:event:") or mode not in ("TRIGGER_RUN", "INGEST_ONLY")
                or hops is not None and (type(hops) is not int or not 0 <= hops <= 65535)):
            raise ValueError("Invalid external message")
        participant = self._speaker
        if reply_to is not None:
            if participant is None:
                raise ValueError("A reply needs an explicit participant")
            participant = {**participant, "reply_to_external_message_id": _external(reply_to)}
        body = _body(**room, text=text, external_message_id=message_id, delivery_mode=mode,
                     participant=participant, bot_hop_count=hops)
        receipt = self._http._request_json(ExternalReceipt, "POST", f"{self._http.api_prefix}/{target}/messages", body)
        if (receipt["delivery_mode"] not in ("TRIGGER_RUN", "INGEST_ONLY")
                or (receipt["delivery_mode"] == "TRIGGER_RUN") != ("run_id" in receipt)
                or "run_id" in receipt and not receipt["run_id"]):
            raise LamposError(502, "Invalid external receipt", "invalid_response")
        return receipt

    def get_run(self, run_id: str) -> RunRecord:
        return self._http.get_run(_segment(run_id))

    def get_session_events(self, session_id: str, *, after_seq: int = 0, limit: int = 50) -> list[SessionEvent]:
        return self._http.get_session_events(_segment(session_id), after_seq=after_seq, limit=limit)

    def list_session_runs(
        self, session_id: str, *, limit: int = 50,
        status: Literal["WAITING_USER_INPUT", "WAITING_APPROVAL"] | None = None,
    ) -> list[RunRecord]:
        """List recent authorized runs, newest first. An omitted status includes suppressed runs."""
        key = _events.uuid(session_id)
        if status not in (None, "WAITING_USER_INPUT", "WAITING_APPROVAL"):
            raise ValueError("Invalid run status filter")
        query = urllib.parse.urlencode(_body(limit=_events.positive(limit, 200), status=status))
        path = self._http.api_prefix + "/sessions/" + key + "/runs?" + query
        rows = self._http._request_json(list[RunRecord], "GET", path)
        if len(rows) > limit or any(r["session_id"] != key or (status and r["status"] != status) for r in rows):
            raise LamposError(502, "Invalid session runs", "invalid_response")
        return rows

    def negative_feedback(self, run_id: str, reason: FeedbackReason = _NO_REASON) -> None:
        self._http.negative_feedback(_segment(run_id), reason)

    def review_briefing(self, run_id: str, *, expected_decision: EvalEventDecision,
                        content_verdict: BriefingContentVerdict = _NO_VERDICT) -> None:
        """Record a decision and optionally assess an expected, published brief."""
        self._require_business_human()
        if type(expected_decision) is not str or expected_decision not in ("publish", "suppress"):
            raise ValueError("Expected publish or suppress")
        body: dict[str, Any] = {"expected_decision": expected_decision}
        if content_verdict is not _NO_VERDICT:
            if (expected_decision != "publish" or type(content_verdict) is not str
                    or content_verdict not in ("correct", "incorrect")):
                raise ValueError("Only an expected publication accepts a correct or incorrect content verdict")
            body["content_verdict"] = content_verdict
        path = self._http.api_prefix + "/runs/" + _segment(run_id) + "/briefing-review"
        with self._http._open("POST", path, body) as response:
            if response.status != 204:
                raise LamposError(502, "Expected a briefing review receipt", "invalid_response")

    def cancel_run(self, run_id: str) -> RunRecord:
        return self._http.cancel_run(_segment(run_id))

    def approve_hitl(self, run_id: str, interaction_id: str, decision: HitlDecision, *, call_id: str,
                     modified_args: dict[str, Any] | None = None, feedback: str | None = None) -> RunRecord:
        return self._http.approve_hitl(_segment(run_id), interaction_id, decision, call_id=call_id,
                                       modified_args=modified_args, feedback=feedback)

    def respond_to_question(self, run_id: str, interaction_id: str, *, call_id: str,
                            selected_option_ids: list[str] | None = None, freeform_text: str | None = None) -> RunRecord:
        return self._http.respond_to_question(_segment(run_id), interaction_id, call_id=call_id,
                                              selected_option_ids=selected_option_ids, freeform_text=freeform_text)

    def stream_run(self, receipt: ExternalReceipt, *, after_seq: int | None = None,
                   last_event_id: str | None = None) -> Generator[StreamEvent, None, None]:
        if receipt["delivery_mode"] != "TRIGGER_RUN" or not receipt.get("run_id"):
            raise ValueError("No run was scheduled for this message")
        _segment(receipt["session_id"])
        return self._http.stream_run(cast(RunReceipt, receipt), after_seq=after_seq, last_event_id=last_event_id)
