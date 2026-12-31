"""Data an owner can review before a call becomes a separate task."""
import re
from datetime import datetime
from typing import Any, Literal, TypedDict, cast

from ._pulse import uuid


class CallRead(TypedDict):
    device_id: str
    mount_id: str
    path: str


class _OptionalRead(TypedDict, total=False):
    edge_read: CallRead


class CallTaskPreview(_OptionalRead):
    source_session_id: str
    source_event_id: str
    source_seq_no: int
    session_id: str
    text: str


class CallTaskReview(CallTaskPreview):
    source_agent_id: str
    source_lineage_revision: int
    source_transcript: str
    call_id: str
    turn_id: str
    modality: Literal["AUDIO_CALL", "VIDEO_CALL"]
    agent_id: str
    agent_version: int
    lineage_revision: int
    action_hash: str


class _ResultLocator(TypedDict, total=False):
    result_event_id: str
    result_seq_no: int


class CallTaskReceipt(CallTaskReview, _ResultLocator):
    run_id: str
    confirmed_at: str
    status: str


def identifier(value: str) -> str:
    if uuid(value) != value:
        raise ValueError("Expected a lowercase UUID")
    return value


def sequence(value: int, minimum: int = 1) -> int:
    if type(value) is not int or not minimum <= value < 2**64:
        raise ValueError("Invalid sequence or revision")
    return value


def digest(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch("[a-f0-9]{64}", value):
        raise ValueError("Expected a lowercase SHA-256 digest")
    return value


def _read(value: CallRead) -> CallRead:
    if (not isinstance(value, dict) or value.keys() != CallRead.__required_keys__
            or not all(isinstance(v, str) for v in value.values())
            or not all(re.fullmatch("[A-Za-z0-9][A-Za-z0-9_-]{0,127}", v)
                        for v in (value["device_id"], value["mount_id"]))):
        raise ValueError("Invalid device read")
    # Match api/edge.ValidPath without normalizing the approved file name.
    path = value["path"]
    parts = path.split("/")
    if len(path.encode()) > 1024 or len(parts) > 32 or re.search(r'[\\:"*?<>|\x00-\x1f\x7f-\x9f]', path):
        raise ValueError("Invalid relative file path")
    for part in parts:
        base = part.partition(".")[0].rstrip(" ").upper()
        if (not part or len(part.encode()) > 255 or part.endswith((".", " "))
                or re.fullmatch(r"CON|PRN|AUX|NUL|CONIN\$|CONOUT\$|CLOCK\$|(?:COM|LPT)[0-9¹²³]", base)):
            raise ValueError("Invalid file name")
    return value.copy()


def _shape(row: Any, shape: Any) -> None:
    if (not isinstance(row, dict) or not shape.__required_keys__.issubset(row)
            or row.keys() - shape.__annotations__.keys()):
        raise ValueError("Unexpected call handoff fields")


def preview(row: CallTaskPreview) -> CallTaskPreview:
    _shape(row, CallTaskPreview)
    text = row["text"]
    if not isinstance(text, str) or not text.strip() or "\0" in text or len(text.encode()) > 8192:
        raise ValueError("Expected a nonblank task of at most 8192 UTF-8 bytes")
    spec: CallTaskPreview = {
        "source_session_id": identifier(row["source_session_id"]),
        "source_event_id": identifier(row["source_event_id"]),
        "source_seq_no": sequence(row["source_seq_no"]),
        "session_id": identifier(row["session_id"]),
        "text": text,
    }
    if "edge_read" in row:
        spec["edge_read"] = _read(row["edge_read"])
    return spec


def review(row: CallTaskReview, expected: CallTaskPreview | None = None) -> CallTaskReview:
    _shape(row, CallTaskReview)
    spec = preview(cast(CallTaskPreview, {k: row[k] for k in CallTaskPreview.__annotations__ if k in row}))
    if expected is not None and spec != expected:
        raise ValueError("Call handoff differs from the preview request")
    sequence(row["source_lineage_revision"], 0)
    sequence(row["lineage_revision"], 0)
    sequence(row["agent_version"])
    digest(row["action_hash"])
    if (row["modality"] not in ("AUDIO_CALL", "VIDEO_CALL") or
            not all(isinstance(s, str) and s.strip() for s in (row["call_id"], row["turn_id"], row["source_agent_id"],
                                                                row["agent_id"], row["source_transcript"]))):
        raise ValueError("Missing call evidence")
    return cast(CallTaskReview, {**row, **spec})


def confirmation(row: CallTaskReview, action_hash: str) -> dict[str, Any]:
    if digest(action_hash) != row["action_hash"]:
        raise ValueError("Confirm only the reviewed action hash")
    return {**{k: row[k] for k in CallTaskPreview.__annotations__ if k in row}, "expected_action_hash": action_hash}


def receipt(row: CallTaskReceipt, *, reviewed: CallTaskReview | None = None,
            run_id: str | None = None, expected_hash: str | None = None) -> CallTaskReceipt:
    _shape(row, CallTaskReceipt)
    actual = review(cast(CallTaskReview, {k: row[k] for k in CallTaskReview.__annotations__ if k in row}))
    if ((reviewed is not None and actual != reviewed) or (run_id is not None and row["run_id"] != run_id)
            or (expected_hash is not None and row["action_hash"] != expected_hash)):
        raise ValueError("Unrelated call handoff")
    identifier(row["run_id"])
    stamp = row["confirmed_at"]
    if not isinstance(stamp, str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(?:Z|[+-]\d\d:\d\d)", stamp):
        raise ValueError("Invalid confirmation time")
    datetime.fromisoformat(re.sub(r"\.\d+", "", stamp).replace("Z", "+00:00"))
    if not isinstance(row["status"], str) or not row["status"].strip():
        raise ValueError("Missing run status")
    if row["status"] == "COMPLETED":
        identifier(row["result_event_id"])
        sequence(row["result_seq_no"])
    elif "result_event_id" in row or "result_seq_no" in row:
        raise ValueError("Only a completed task can report a result event")
    return row
