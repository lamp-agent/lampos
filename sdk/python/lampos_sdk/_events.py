"""Wire values for actor-bound, unsigned business event streams."""
from __future__ import annotations

import json
import re
from typing import Any, Literal, TypedDict, cast, get_args

from .client import LamposError


class _TriggerOptions(TypedDict, total=False):
    operation_id: str
    coalesce_window_ms: int
    max_batch_size: int
    next_fire_at: str


class BusinessEventTrigger(_TriggerOptions):
    id: str
    session_id: str
    agent_id: str
    instruction: str
    kind: Literal["EVENT_STREAM"]
    signed_events: Literal[False]
    revision: int
    status: Literal["ACTIVE", "CANCELED", "COMPLETED"]
    created_at: str
    updated_at: str


class BusinessEventReceipt(TypedDict):
    external_event_id: str
    duplicate: bool


_EventRunStatus = Literal[
    "QUEUED", "RUNNING", "WAITING_REMOTE_JOB", "WAITING_TIMER", "WAITING_SUBAGENTS",
    "WAITING_USER_INPUT", "WAITING_APPROVAL", "COMPLETED", "COMPLETED_SUPPRESSED",
    "FAILED", "CANCELED", "QUARANTINED_POISON_PILL",
]
BusinessEventReviewState = Literal["OPEN", "REVIEWED", "CLOSED", "INELIGIBLE"]


class _BatchRun(TypedDict, total=False):
    run_id: str
    batch_size: int
    review_state: BusinessEventReviewState


class BusinessEventStatus(_BatchRun):
    """BUFFERED or canceled before dispatch has no run. Dispatched events share a run per batch."""

    status: Literal["BUFFERED"] | _EventRunStatus


def batch_status(row: Any, *, include_review: bool) -> BusinessEventStatus:
    try:
        if not isinstance(row, dict) or not isinstance(row.get("status"), str):
            raise ValueError
        if "run_id" in row:
            fields = {"status", "run_id", "batch_size"}
            if include_review and row["status"] in ("COMPLETED", "COMPLETED_SUPPRESSED"):
                fields.add("review_state")
                if row.get("review_state") not in get_args(BusinessEventReviewState):
                    raise ValueError
            if row["status"] not in get_args(_EventRunStatus) or set(row) != fields:
                raise ValueError
            uuid(row["run_id"])
            positive(row["batch_size"], 32)
        elif set(row) != {"status"} or row["status"] not in ("BUFFERED", "CANCELED"):
            raise ValueError
    except ValueError:
        raise LamposError(502, "Invalid event batch status", "invalid_response") from None
    return cast(BusinessEventStatus, row)


def uuid(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", value):
        raise ValueError("Expected a trigger or session UUID")
    return value.lower()


def agent(value: str) -> str:
    if (not isinstance(value, str) or len(value) > 64
            or not re.fullmatch(r"(?:sys\.)?[a-z][a-z0-9]*(?:-[a-z0-9]+)*", value)
            or re.fullmatch(r"aux|con|nul|prn|(?:com|lpt)[0-9]", value.removeprefix("sys."))):
        raise ValueError("Invalid Agent ID")
    return value


def positive(value: int, maximum: int = 2**63 - 1) -> int:
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError("Invalid trigger revision, limit or batch setting")
    return value


def instruction(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\0" in value or len(value.encode()) > 8192:
        raise ValueError("Expected a nonblank instruction of at most 8192 UTF-8 bytes")
    return value


def _json_value(value: object) -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            if not isinstance(key, str) or "\0" in key:
                raise ValueError("Event object keys must be strings without NUL")
            _json_value(child)
    elif isinstance(value, list):
        for child in value:
            _json_value(child)
    elif isinstance(value, str):
        if "\0" in value:
            raise ValueError("Event strings cannot contain NUL")
    elif value is not None and type(value) not in (int, float, bool):
        raise ValueError("Expected a JSON value")


def encode(body: dict[str, Any]) -> bytes:
    # The receipt binds the original payload bytes. Stabilize object order on retries.
    try:
        if "payload" in body:
            if not isinstance(body["payload"], dict):
                raise ValueError("Event payload must be a JSON object")
            _json_value(body["payload"])
        raw = json.dumps(body, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
    except (RecursionError, ValueError, TypeError, OverflowError):
        raise ValueError("Expected a plain JSON event object") from None
    if len(raw) > 65536:
        raise ValueError("Event request exceeds 64 KiB")
    return raw


def trigger(value: Any, **binding: str) -> BusinessEventTrigger:
    try:
        if (not isinstance(value, dict) or not BusinessEventTrigger.__required_keys__.issubset(value)
                or value["kind"] != "EVENT_STREAM" or value["signed_events"] is not False
                or value["status"] not in ("ACTIVE", "CANCELED", "COMPLETED")
                or any(key in value for key in ("hmac_secret_ref", "snapshot", "adapter"))
                or any(value.get(k) != v for k, v in binding.items())
                or not all(isinstance(value[k], str) and value[k] for k in ("created_at", "updated_at"))):
            raise ValueError
        uuid(value["id"])
        uuid(value["session_id"])
        agent(value["agent_id"])
        instruction(value["instruction"])
        positive(value["revision"])
        positive(value.get("coalesce_window_ms", 1), 86400000)
        positive(value.get("max_batch_size", 1), 32)
    except ValueError:
        raise LamposError(502, "Expected an unsigned event trigger for this binding", "invalid_response") from None
    return cast(BusinessEventTrigger, value)
