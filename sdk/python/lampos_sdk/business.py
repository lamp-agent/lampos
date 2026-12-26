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
import uuid
from collections.abc import Generator
from typing import Any, Literal, TypedDict, cast

from . import _events
from ._events import BusinessEventReceipt, BusinessEventStatus, BusinessEventTrigger
from .client import _NO_REASON, LamposClient, LamposError, StreamEvent, _body, _key
from .creator import EvalEventDecision
from .types import (
    BUSINESS_OUTCOMES,
    BusinessOutcome,
    CallAccess,
    FeedbackReason,
    HitlDecision,
    MemoryEvidencePage,
    MemoryItem,
    MemoryPage,
    RunReceipt,
    RunRecord,
    SessionEvent,
    SessionSummary,
    SteerItem,
)

ActorType = Literal["HUMAN", "AGENT", "SYSTEM"]
DeliveryMode = Literal["TRIGGER_RUN", "INGEST_ONLY"]
BriefingContentVerdict = Literal["correct", "incorrect"]
EventContextMode = Literal["ISOLATED", "SESSION_MEMORY"]
MemoryScope = Literal["USER_GLOBAL", "AGENT_SCOPED"]
MemoryInputKind = Literal["FACT", "SEMANTIC", "PROCEDURAL"]
CallModeInput = Literal["VOICE_ONLY", "VIDEO_CALL", "voice", "audio", "video"]
CallTransport = Literal["websocket", "livekit", "auto"]
_NO_VERDICT = cast(BriefingContentVerdict, object())


class CanvasSelection(TypedDict):
    canvas_id: str
    base_revision: int
    start_line: int
    end_line: int
    selected_text: str


class UploadedAttachment(TypedDict):
    attachment_id: str
    media_type: str


class ArtifactReference(TypedDict):
    artifact_id: str
    artifact_uri: str
    mime_type: str
    size_bytes: int
    line_count: int
    sha256: str


class ArtifactAccess(TypedDict):
    url: str
    expires_at: str


class CanvasDocument(TypedDict):
    canvas_id: str
    session_id: str
    agent_id: str
    title: str
    kind: str
    language: str
    content: str
    current_revision: int
    updated_by: str
    created_at: str
    updated_at: str


class CanvasRevision(TypedDict):
    revision: int
    author_type: str
    author_id: str
    patch_summary: str
    hunks: list[dict[str, Any]]
    created_at: str


class _CanvasRevisionNext(TypedDict, total=False):
    next_before: int


class CanvasRevisionPage(_CanvasRevisionNext):
    revisions: list[CanvasRevision]


class CoreMemorySlots(TypedDict):
    identity: str
    preferences: str
    active_projects: str
    communication_style: str
    constraints: str


class CoreMemory(TypedDict):
    scope: str
    agent_id: str
    content: str
    version: int
    token_count: int
    max_tokens: int
    core_slots: CoreMemorySlots


class SessionPlan(TypedDict):
    session_id: str
    run_id: str
    plan: dict[str, Any] | None


class QueueItem(TypedDict):
    id: str
    session_id: str
    position: int
    text: str
    status: str
    attachment_count: int


class PreviewAccess(TypedDict):
    url: str
    expires_at: str


class ComputerState(TypedDict):
    id: str
    state: str


class ComputerStatus(ComputerState):
    active_lease_count: int


class ComputerLeaseAccess(TypedDict):
    url: str
    lease_id: str
    expires_at: str
    ticket_expires_at: str
    ticket: str
    subprotocols: list[str]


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


def _resource_segment(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,254}", value):
        raise ValueError("Invalid Agent API resource identifier")
    return value


def _content_type(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or not value.isascii() or "\r" in value or "\n" in value:
        raise ValueError("Invalid content type")
    return value.strip()


def _origin_key(url: urllib.parse.SplitResult) -> tuple[str, str, int]:
    port = url.port if url.port is not None else (443 if url.scheme == "https" else 80)
    return (url.scheme.lower(), (url.hostname or "").lower(), port)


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
        self._base_origin = _origin_key(url)
        self._opener = urllib.request.build_opener(_NoRedirect())

    def _open(self, method: str, path: str, body: dict[str, Any] | bytes | None, *,
              headers: dict[str, str] | None = None, auth: bool = True) -> Any:
        if not auth or not path.startswith(self.api_prefix + "/"):
            raise ValueError("Application credentials require the Agent API")
        request_headers = {**(headers or {}), **self._headers}
        data = None
        if body is not None:
            if not any(k.lower() == "content-type" for k in request_headers):
                request_headers["Content-Type"] = "application/json"
            data = body if isinstance(body, bytes) else json.dumps(body, allow_nan=False).encode()
        request = urllib.request.Request(self.base_url + path, data=data, method=method, headers=request_headers)
        try:
            return self._opener.open(request, timeout=self.timeout)
        except urllib.error.HTTPError as exc:
            raise self._to_error(exc) from None

    def _resolve_artifact_path(self, raw_url: str) -> str:
        if not isinstance(raw_url, str) or not raw_url.strip():
            raise LamposError(502, "Invalid artifact download URL", "invalid_response")
        if raw_url.startswith("/"):
            if raw_url.startswith("//") or "\\" in raw_url:
                raise LamposError(502, "Unsafe artifact download URL", "invalid_response")
            candidate = self.base_url + raw_url
        else:
            candidate = raw_url
        parsed = urllib.parse.urlsplit(candidate)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname
                or _origin_key(parsed) != self._base_origin
                or parsed.username is not None or parsed.password is not None or parsed.fragment
                or not parsed.path.startswith(self.api_prefix + "/")):
            raise LamposError(502, "Artifact download URL must match the Gateway origin", "invalid_response")
        decoded_path = urllib.parse.unquote(parsed.path)
        if "\\" in decoded_path or any(seg == ".." for seg in decoded_path.split("/")):
            raise LamposError(502, "Unsafe artifact download URL", "invalid_response")
        return parsed.path + (f"?{parsed.query}" if parsed.query else "")

    def download_bytes(self, raw_url: str) -> bytes:
        path = self._resolve_artifact_path(raw_url)
        with self._open("GET", path, None) as response:
            return cast(bytes, response.read())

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
        context_mode: EventContextMode | None = None,
    ) -> BusinessEventTrigger:
        """Bind an unsigned EVENT_STREAM to an existing application session."""
        if context_mode is not None and context_mode not in ("ISOLATED", "SESSION_MEMORY"):
            raise ValueError("Invalid event trigger context_mode")
        binding = {"agent_id": _events.agent(agent_id), "session_id": _events.uuid(session_id),
                   "operation_id": _external(operation_id)}
        body = _body(**binding, kind="EVENT_STREAM", instruction=_events.instruction(instruction))
        if coalesce_window_ms is not None:
            body["coalesce_window_ms"] = _events.positive(coalesce_window_ms, 86400000)
        if max_batch_size is not None:
            body["max_batch_size"] = _events.positive(max_batch_size, 32)
        if context_mode is not None:
            body["context_mode"] = context_mode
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
        attachment_ids: list[str] | None = None, canvas_selection: CanvasSelection | None = None,
    ) -> ExternalReceipt:
        """Open or reuse an app + Agent + external room binding and append one message."""
        if topology not in ("DIRECT", "GROUP"):
            raise ValueError("Invalid room topology")
        return self._submit(f"agents/{_segment(agent_id)}", text, external_message_id, delivery_mode,
                            reply_to_external_message_id, bot_hop_count,
                            attachment_ids=attachment_ids, canvas_selection=canvas_selection,
                            external_session_key=_external(external_session_key),
                            topology=topology, upsert_session=True)

    def send_message(
        self, session_id: str, text: str, *, external_message_id: str, delivery_mode: DeliveryMode = "TRIGGER_RUN",
        reply_to_external_message_id: str | None = None, bot_hop_count: int | None = None,
        attachment_ids: list[str] | None = None, canvas_selection: CanvasSelection | None = None,
    ) -> ExternalReceipt:
        return self._submit(f"sessions/{_segment(session_id)}", text, external_message_id, delivery_mode,
                            reply_to_external_message_id, bot_hop_count,
                            attachment_ids=attachment_ids, canvas_selection=canvas_selection)

    def _submit(self, target: str, text: str, message_id: str, mode: DeliveryMode,
                reply_to: str | None, hops: int | None,
                attachment_ids: list[str] | None = None, canvas_selection: CanvasSelection | None = None,
                **room: Any) -> ExternalReceipt:
        if (_external(message_id).startswith("lamp:event:") or mode not in ("TRIGGER_RUN", "INGEST_ONLY")
                or hops is not None and (type(hops) is not int or not 0 <= hops <= 65535)):
            raise ValueError("Invalid external message")
        participant = self._speaker
        if reply_to is not None:
            if participant is None:
                raise ValueError("A reply needs an explicit participant")
            participant = {**participant, "reply_to_external_message_id": _external(reply_to)}
        body = _body(**room, text=text, external_message_id=message_id, delivery_mode=mode,
                     participant=participant, bot_hop_count=hops,
                     attachment_ids=attachment_ids, canvas_selection=canvas_selection)
        receipt = self._http._request_json(ExternalReceipt, "POST", f"{self._http.api_prefix}/{target}/messages", body)
        if (receipt["delivery_mode"] not in ("TRIGGER_RUN", "INGEST_ONLY")
                or (receipt["delivery_mode"] == "TRIGGER_RUN") != ("run_id" in receipt)
                or "run_id" in receipt and not receipt["run_id"]):
            raise LamposError(502, "Invalid external receipt", "invalid_response")
        return receipt

    # Multimodal & Artifacts

    def upload_attachment(self, data: bytes, content_type: str) -> UploadedAttachment:
        """Upload raw image bytes as an attachment scoped to the caller."""
        if not isinstance(data, (bytes, bytearray)) or len(data) == 0:
            raise ValueError("Attachment data must be non-empty bytes")
        raw = bytes(data)
        ctype = _content_type(content_type)
        with self._http._open("POST", f"{self._http.api_prefix}/attachments", raw,
                              headers={"Content-Type": ctype}) as response:
            try:
                payload = json.load(response)
            except (ValueError, UnicodeError):
                raise LamposError(502, "Invalid attachment response", "invalid_response") from None
        if (not isinstance(payload, dict)
                or not UploadedAttachment.__required_keys__.issubset(payload)
                or not all(isinstance(payload[k], str) and payload[k] for k in ("attachment_id", "media_type"))):
            raise LamposError(502, "Expected UploadedAttachment response", "invalid_response")
        return cast(UploadedAttachment, payload)

    def upload_artifact(self, session_id: str, data: bytes, content_type: str) -> ArtifactReference:
        """Publish raw artifact bytes into a session."""
        if not isinstance(data, (bytes, bytearray)) or len(data) == 0:
            raise ValueError("Artifact data must be non-empty bytes")
        raw = bytes(data)
        ctype = _content_type(content_type)
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/artifacts"
        with self._http._open("POST", path, raw, headers={"Content-Type": ctype}) as response:
            try:
                payload = json.load(response)
            except (ValueError, UnicodeError):
                raise LamposError(502, "Invalid artifact response", "invalid_response") from None
        if not isinstance(payload, dict) or not ArtifactReference.__required_keys__.issubset(payload):
            raise LamposError(502, "Expected ArtifactReference response", "invalid_response")
        return cast(ArtifactReference, payload)

    def get_artifact(self, session_id: str, ref: str) -> ArtifactReference:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/artifacts/{_resource_segment(ref)}"
        return self._http._request_json(ArtifactReference, "GET", path)

    def get_artifact_access(self, session_id: str, ref: str) -> ArtifactAccess:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/artifacts/{_resource_segment(ref)}/access"
        return self._http._request_json(ArtifactAccess, "GET", path)

    def download_artifact(self, session_id: str, ref: str) -> bytes:
        """Request a signed ticket and fetch artifact bytes from the same Gateway origin."""
        access = self.get_artifact_access(session_id, ref)
        return self._http.download_bytes(access["url"])

    # Collaborative Canvas

    def get_canvas(self, canvas_id: str, session_id: str, revision: int | None = None) -> CanvasDocument:
        params: dict[str, Any] = {"session_id": _segment(session_id)}
        if revision is not None:
            params["revision"] = _events.positive(revision)
        query = urllib.parse.urlencode(params)
        path = f"{self._http.api_prefix}/canvases/{_segment(canvas_id)}?{query}"
        return self._http._request_json(CanvasDocument, "GET", path)

    def update_canvas(
        self, canvas_id: str, session_id: str, content: str, expected_revision: int,
        idempotency_key: str | None = None,
    ) -> CanvasDocument:
        if not isinstance(content, str):
            raise ValueError("Canvas content must be a string")
        rev = _events.positive(expected_revision)
        headers = {"If-Match": f'"{rev}"', **_key(idempotency_key)}
        query = urllib.parse.urlencode({"session_id": _segment(session_id)})
        path = f"{self._http.api_prefix}/canvases/{_segment(canvas_id)}?{query}"
        body = {"content": content, "expected_revision": rev}
        return self._http._request_json(CanvasDocument, "PUT", path, body, headers=headers)

    def list_canvas_revisions(
        self, canvas_id: str, session_id: str, before: int | None = None, limit: int | None = None,
    ) -> CanvasRevisionPage:
        params: dict[str, Any] = {"session_id": _segment(session_id)}
        if before is not None:
            params["before"] = _events.positive(before)
        if limit is not None:
            params["limit"] = _events.positive(limit, 200)
        query = urllib.parse.urlencode(params)
        path = f"{self._http.api_prefix}/canvases/{_segment(canvas_id)}/revisions?{query}"
        return self._http._request_json(CanvasRevisionPage, "GET", path)

    # Scoped User Memory

    def get_core_memory(self, agent_id: str | None = None) -> CoreMemory:
        suffix = ""
        if agent_id is not None:
            suffix = "?" + urllib.parse.urlencode({"agent_id": _events.agent(agent_id)})
        return self._http._request_json(CoreMemory, "GET", f"{self._http.api_prefix}/memory/core{suffix}")

    def update_core_memory(
        self, content: str = "", core_slots: dict[str, str] | None = None,
        agent_id: str | None = None, expected_version: int | None = None,
    ) -> CoreMemory:
        if expected_version is not None and (type(expected_version) is not int or expected_version < 0):
            raise ValueError("expected_version must be a non-negative integer")
        if not content and core_slots is None:
            raise ValueError("Supply content or core_slots")
        body = _body(
            content=content if (content or core_slots is None) else None,
            core_slots=core_slots,
            agent_id=_events.agent(agent_id) if agent_id is not None else None,
            expected_version=expected_version,
        )
        return self._http._request_json(CoreMemory, "PUT", f"{self._http.api_prefix}/memory/core", body)

    def list_memories(
        self, q: str | None = None, kind: str | None = None, limit: int | None = None,
        history: bool | None = None, agent_id: str | None = None,
    ) -> MemoryPage:
        if kind is not None and kind not in ("ALL", "FACT", "SEMANTIC", "PROCEDURAL"):
            raise ValueError("Invalid memory kind")
        if history is not None and type(history) is not bool:
            raise ValueError("history must be a boolean")
        params = _body(
            q=q,
            kind=kind,
            limit=_events.positive(limit, 100) if limit is not None else None,
            history=("true" if history else "false") if history is not None else None,
            agent_id=_events.agent(agent_id) if agent_id is not None else None,
        )
        suffix = "?" + urllib.parse.urlencode(params) if params else ""
        return self._http._request_json(MemoryPage, "GET", f"{self._http.api_prefix}/memory/items{suffix}")

    def create_memory(
        self, fact: str, kind: MemoryInputKind = "FACT", scope: MemoryScope | None = None,
        agent_id: str | None = None, salience: int = 3,
    ) -> MemoryItem:
        if not isinstance(fact, str) or not fact.strip() or len(fact.encode("utf-8")) > 2048:
            raise ValueError("Memory fact must be 1..2048 UTF-8 bytes")
        if kind not in ("FACT", "SEMANTIC", "PROCEDURAL"):
            raise ValueError("Invalid memory kind")
        if type(salience) is not int or not 1 <= salience <= 10:
            raise ValueError("Memory salience must be an integer between 1 and 10")
        checked_agent = _events.agent(agent_id) if agent_id is not None else None
        expected_scope: MemoryScope = "AGENT_SCOPED" if checked_agent else "USER_GLOBAL"
        resolved_scope: MemoryScope = expected_scope if scope is None else scope
        if resolved_scope not in ("USER_GLOBAL", "AGENT_SCOPED"):
            raise ValueError("Memory scope must be USER_GLOBAL or AGENT_SCOPED")
        if resolved_scope != expected_scope:
            raise ValueError(f"Memory scope must be {expected_scope} for the given agent_id")
        body = _body(fact=fact, kind=kind, scope=resolved_scope, agent_id=checked_agent, salience=salience)
        return self._http._request_json(MemoryItem, "POST", f"{self._http.api_prefix}/memory/items", body)

    def delete_memory(self, memory_id: str) -> None:
        path = f"{self._http.api_prefix}/memory/items/{_segment(memory_id)}"
        with self._http._open("DELETE", path, None) as response:
            if response.status != 204:
                raise LamposError(502, "Expected a memory deletion receipt", "invalid_response")

    def list_memory_evidence(self, memory_id: str) -> MemoryEvidencePage:
        key = _segment(memory_id)
        path = f"{self._http.api_prefix}/memory/{key}/evidence"
        page = self._http._request_json(MemoryEvidencePage, "GET", path)
        if not isinstance(page["items"], list):
            raise LamposError(502, "Invalid evidence list", "invalid_response")
        return page

    # Session-Bound Realtime Calls

    def start_call(
        self, session_id: str, mode: CallModeInput = "voice", transport: CallTransport = "websocket",
        sync_call_context: bool | None = None, binary_audio: bool = False,
    ) -> CallAccess:
        mode_map = {
            "voice": "VOICE_ONLY",
            "audio": "VOICE_ONLY",
            "VOICE_ONLY": "VOICE_ONLY",
            "video": "VIDEO_CALL",
            "VIDEO_CALL": "VIDEO_CALL",
        }
        wire_mode = mode_map.get(mode)
        if wire_mode is None:
            raise ValueError("Invalid call mode")
        if transport not in ("websocket", "livekit", "auto"):
            raise ValueError("Invalid call transport")
        if sync_call_context is not None and type(sync_call_context) is not bool:
            raise ValueError("sync_call_context must be a boolean")
        if type(binary_audio) is not bool:
            raise ValueError("binary_audio must be a boolean")
        body = _body(
            mode=wire_mode,
            transport=transport,
            sync_call_context=sync_call_context,
            binary_audio=binary_audio,
        )
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/calls"
        return self._http._request_json(CallAccess, "POST", path, body)

    def end_call(self, session_id: str, call_id: str) -> None:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/calls/{_segment(call_id)}"
        with self._http._open("DELETE", path, None) as response:
            if response.status != 204:
                raise LamposError(502, "Expected a call termination receipt", "invalid_response")

    # Autonomous Plan, Steer, Queue, HITL & Sandbox

    def get_session_plan(self, session_id: str, run_id: str | None = None) -> SessionPlan:
        suffix = ""
        if run_id is not None:
            suffix = "?" + urllib.parse.urlencode({"run_id": _segment(run_id)})
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/plan{suffix}"
        return self._http._request_json(SessionPlan, "GET", path)

    def steer_session(self, session_id: str, text: str, idempotency_key: str | None = None) -> SteerItem:
        key = str(uuid.uuid4()) if idempotency_key is None else idempotency_key
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/steer"
        return self._http._request_json(SteerItem, "POST", path, {"text": text}, headers=_key(key))

    def list_queue(self, session_id: str) -> list[QueueItem]:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/queue"
        return self._http._request_json(list[QueueItem], "GET", path)

    def decide_hitl(
        self, run_id: str, decision: HitlDecision, *, interaction_id: str, call_id: str,
        modified_args: dict[str, Any] | None = None, feedback: str | None = None,
        option_ids: list[str] | None = None, freeform: str | None = None,
    ) -> RunRecord:
        if decision not in ("APPROVE", "MODIFY_AND_APPROVE", "REJECT"):
            raise ValueError("Invalid HITL decision")
        if not interaction_id or not call_id:
            raise ValueError("interaction_id and call_id are required for a HITL decision")
        if feedback and decision != "REJECT":
            raise ValueError("Feedback requires REJECT")
        if (decision == "MODIFY_AND_APPROVE") != (modified_args is not None):
            raise ValueError("Supply modified_args only for MODIFY_AND_APPROVE")
        body = _body(
            interaction_id=interaction_id,
            call_id=call_id,
            decision=decision,
            modified_args=modified_args,
            feedback=feedback,
            option_ids=option_ids,
            freeform=freeform,
        )
        path = f"{self._http.api_prefix}/runs/{_segment(run_id)}/hitl"
        return self._http._request_json(RunRecord, "POST", path, body)

    def open_preview(self, session_id: str, run_id: str, preview_id: str | int) -> PreviewAccess:
        ref = str(preview_id)
        if not re.fullmatch(r"[1-9][0-9]*", ref):
            raise ValueError("preview_id must be a positive integer sequence")
        path = (
            f"{self._http.api_prefix}/sessions/{_segment(session_id)}"
            f"/runs/{_segment(run_id)}/previews/{ref}/open"
        )
        return self._http._request_json(PreviewAccess, "POST", path)

    def computer_status(self, session_id: str) -> ComputerStatus:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/computer"
        return self._http._request_json(ComputerStatus, "GET", path)

    def start_computer(self, session_id: str) -> ComputerState:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/computer/start"
        return self._http._request_json(ComputerState, "POST", path)

    def stop_computer(self, session_id: str) -> ComputerState:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/computer/stop"
        return self._http._request_json(ComputerState, "POST", path)

    def pause_computer(self, session_id: str) -> ComputerState:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/computer/pause"
        return self._http._request_json(ComputerState, "POST", path)

    def view_computer(self, session_id: str) -> ComputerLeaseAccess:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/computer/view"
        return self._http._request_json(ComputerLeaseAccess, "POST", path)

    def takeover_computer(self, session_id: str) -> ComputerLeaseAccess:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/computer/takeover"
        return self._http._request_json(ComputerLeaseAccess, "POST", path)

    def release_computer_lease(self, session_id: str, lease_id: str) -> None:
        path = f"{self._http.api_prefix}/sessions/{_segment(session_id)}/computer/leases/{_segment(lease_id)}"
        with self._http._open("DELETE", path, None) as response:
            if response.status != 204:
                raise LamposError(502, "Expected a computer lease release receipt", "invalid_response")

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

    def report_business_outcome(self, run_id: str, outcome: BusinessOutcome) -> None:
        """Record the backend's final verdict for an eligible terminal run.

        Only COMPLETED runs accept succeeded. Check for side effects after
        cancellation, failure or quarantine. Retry with the same run and outcome.
        """
        self._require_business_human()
        if type(outcome) is not str or outcome not in BUSINESS_OUTCOMES:
            raise ValueError("Expected a final business outcome")
        path = self._http.api_prefix + "/runs/" + _segment(run_id) + "/business-outcome"
        with self._http._open("POST", path, {"outcome": outcome}) as response:
            if response.status != 204:
                raise LamposError(502, "Expected a business outcome receipt", "invalid_response")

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
