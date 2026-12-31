"""Shared trigger fields and owner-only calendar preparation receipts."""
from __future__ import annotations

import re
import unicodedata
from datetime import datetime
from typing import Any, get_args

from .types import CalendarPrepStatus, InboxMetrics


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


def calendar_spec(spec: dict[str, Any]) -> dict[str, Any]:
    """A personal CRON check cannot supply a write payload or endpoint."""
    fields = {"session_id", "agent_id", "kind", "instruction", "cron", "timezone", "operation_id",
              "snapshot", "misfire_policy", "max_catchup_seconds"}
    if not isinstance(spec, dict) or set(spec) - fields or spec.get("kind") != "CRON":
        raise ValueError("Expected a personal calendar preparation schedule")
    snap = spec.get("snapshot")
    if (not isinstance(snap, dict) or set(snap) != {"kind", "connection_id", "prep_connection_id"}
            or snap["kind"] != "google_calendar_prep"):
        raise ValueError("Expected a calendar preparation snapshot")
    read, write = uuid(snap["connection_id"]), uuid(snap["prep_connection_id"])
    if read == write:
        raise ValueError("Choose separate read and approval connections")
    cron, zone = spec.get("cron"), spec.get("timezone", "UTC")
    if (not isinstance(cron, str) or cron not in ("@daily", "@hourly") and
            (len(cron.split()) != 5 or "=" in cron or cron.startswith("@"))
            or not isinstance(zone, str) or not zone.strip() or zone == "Local"
            or spec.get("misfire_policy", "FIRE_ONCE_NOW") not in ("FIRE_ONCE_NOW", "SKIP_MISSED")):
        raise ValueError("Invalid calendar schedule")
    positive(spec.get("max_catchup_seconds", 3600), 2678400)
    if "operation_id" in spec:
        op = spec["operation_id"]
        if (not isinstance(op, str) or not op or op.strip() != op or len(op.encode()) > 256
                or any(unicodedata.category(c) in ("Cc", "Cf") for c in op)):
            raise ValueError("Invalid calendar operation ID")
    return {**spec, "session_id": uuid(spec.get("session_id")), "agent_id": agent(spec.get("agent_id")),
            "instruction": instruction(spec.get("instruction")),
            "snapshot": {**snap, "connection_id": read, "prep_connection_id": write}}


def valid_trigger(row: dict[str, Any], trigger_id: str, spec: dict[str, Any] | None, revision: int | None) -> bool:
    meta = {"id", "status", "revision", "signed_events", "created_at", "updated_at", "next_fire_at", "pause_reason"}
    try:
        actual = calendar_spec({k: v for k, v in row.items() if k not in meta})
        current_id, current_revision = uuid(row["id"]), positive(row["revision"])
        if ("pause_reason" in row and (row["pause_reason"] != "CONNECTION_UNAVAILABLE"
                                      or row["status"] != "ACTIVE" or "next_fire_at" in row)):
            return False
        if ((trigger_id and current_id != trigger_id) or row["signed_events"] is not False
                or row["status"] not in ("ACTIVE", "CANCELED", "COMPLETED")
                or (revision is not None and current_revision != revision + 1)
                or any(not isinstance(row[k], str) or not row[k] for k in ("created_at", "updated_at"))):
            return False
        return spec is None or all(actual.get(key) == spec[key]
                                   for key in ("agent_id", "session_id", "snapshot", "operation_id") if key in spec)
    except (KeyError, ValueError):
        return False


def _utc_ns(value: str) -> int:
    # Keep the fractional part intact across a read / approve round trip.
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?Z", value):
        raise ValueError("Expected a UTC timestamp")
    stamp = datetime.fromisoformat(value[:19]) - datetime(1970, 1, 1)
    return (stamp.days * 86400 + stamp.seconds) * 10**9 + int(value[20:-1].ljust(9, "0"))


def valid_metrics(row: InboxMetrics) -> bool:
    """Keep absent observations distinct from a measured zero."""
    if row.keys() != InboxMetrics.__required_keys__:
        return False
    try:
        if _utc_ns(row["as_of"]) - _utc_ns(row["window_start"]) != 720 * 3600 * 10**9:
            return False
    except ValueError:
        return False
    for key, count in row.items():
        if key in ("window_start", "as_of", "adoption_rate", "verified_rate"):
            continue
        if type(count) is not int or not 0 <= count < 2**63:
            return False

    def rate(value: float | None, numerator: int, denominator: int) -> bool:
        if denominator == 0:
            return value is None
        return type(value) in (float, int) and value == float(numerator) / float(denominator)

    decided = row["approved"] + row["dismissed"]
    finished = row["verified"] + row["stale"] + row["uncertain"] + row["failed"]
    return (row["proposed"] == row["pending"] + decided + row["expired"]
            and row["calendar_approved"] == row["queued"] + finished
            and row["calendar_approved"] <= row["approved"] and row["conflicts"] <= row["stale"]
            and rate(row["adoption_rate"], row["approved"], decided)
            and rate(row["verified_rate"], row["verified"], finished))


def valid_item(item: dict[str, Any]) -> bool:
    item_id = item.get("item_id")
    if not isinstance(item_id, str) or not item_id:
        return False
    if item.get("action_kind") != "calendar_prep":
        return "execution_status" not in item and not re.fullmatch("prep-[a-f0-9]{64}", item_id)
    draft = item.get("draft_payload")
    status = item.get("status")
    if (not re.fullmatch("prep-[a-f0-9]{64}", item_id) or item.get("target_connector") != "gcal"
            or not isinstance(item.get("target_account_label", ""), str)
            or not isinstance(item.get("action_hash"), str) or not re.fullmatch("[a-f0-9]{64}", item["action_hash"])
            or not isinstance(draft, dict) or set(draft) != {"previous_start", "start", "prep_start", "prep_end", "shift_minutes"}):
        return False
    try:
        uuid(item.get("session_id"))
        uuid(item.get("source_run_id"))
        agent(item.get("agent_id"))
        positive(item.get("agent_version"))
        if status == "APPROVED":
            uuid(item.get("approval_run_id"))
            if item.get("execution_status") not in get_args(CalendarPrepStatus):
                return False
        elif (status not in ("PENDING_APPROVAL", "DISMISSED", "EXPIRED")
              or "execution_status" in item or "approval_run_id" in item):
            return False
        minute = 60 * 10**9
        start = _utc_ns(draft["start"])
        delta = start - _utc_ns(draft["previous_start"])
        minutes = draft["shift_minutes"]
        return (type(minutes) is int and abs(minutes) >= 15 and minutes == (1 if delta > 0 else -1) * (abs(delta) // minute)
                and _utc_ns(draft["prep_end"]) == start and _utc_ns(draft["prep_start"]) == start - 15 * minute)
    except ValueError:
        return False
