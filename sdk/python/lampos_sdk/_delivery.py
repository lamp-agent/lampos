"""Owner-only, bounded downloads. Return bytes only after verification."""
import hashlib
import http.client
import io
import re
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any

from ._handoff import digest, identifier, sequence
from .types import SessionEvent

MAX_FILE = 128 << 20
MAX_CALL = 6 << 20
PART = 256 << 10
_EXT = {
    "application/pdf": "pdf", "text/csv": "csv", "application/zip": "zip",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "xlsx",
    "image/png": "png", "image/jpeg": "jpg", "image/webp": "webp", "image/gif": "gif", "image/avif": "avif",
    "audio/mpeg": "mp3", "audio/mp4": "m4a", "audio/wav": "wav", "audio/x-wav": "wav",
    "audio/webm": "webm", "audio/ogg": "ogg", "audio/flac": "flac", "audio/aac": "aac",
    "video/mp4": "mp4", "video/webm": "webm", "video/ogg": "ogv", "video/quicktime": "mov",
}


@dataclass(frozen=True)
class DownloadedFile:
    filename: str
    content_type: str
    sha256: str
    data: bytes = field(repr=False)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


def owner_open(base_url: str, request: urllib.request.Request, *, timeout: float) -> Any:
    base, target = (urllib.parse.urlsplit(u) for u in (base_url, request.full_url))
    if (base.scheme not in ("http", "https") or not base.hostname or base.username is not None
            or base.query or base.fragment or "\\" in base_url or target.fragment
            or (target.scheme, target.netloc) != (base.scheme, base.netloc)):
        raise ValueError("Expected a request to the configured Gateway origin")
    return urllib.request.build_opener(NoRedirect()).open(request, timeout=timeout)


def artifact(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{8}-[a-f0-9]{4}-8[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}", value):
        raise ValueError("Invalid artifact ID")
    return value


def call_media(event: SessionEvent, uri: str) -> tuple[str, str, str]:
    call = event.get("call") if isinstance(event, dict) else None
    if (not isinstance(call, dict) or event.get("role") not in ("user", "assistant")
            or event.get("modality") not in ("AUDIO_CALL", "VIDEO_CALL") or not isinstance(event.get("media"), list)
            or not isinstance(uri, str) or not uri.startswith("artifact://")):
        raise ValueError("Select a saved call attachment")
    item_id = artifact(uri.removeprefix("artifact://"))
    types = [m.get("mime") for m in event["media"] if isinstance(m, dict) and m.get("uri") == uri]
    turn = call.get("turn_id")
    if (len(types) != 1 or types[0] not in ("audio/wav", "image/jpeg") or not isinstance(turn, str)
            or not turn.strip() or "\0" in turn or len(turn.encode()) > 255):
        raise ValueError("Attachment does not match this call turn")
    query = urllib.parse.urlencode({"session_id": identifier(event.get("session_id")), "turn_id": turn,
                                    "role": event["role"], "uri": uri, "event_seq": sequence(event.get("seq_no"))})
    return f"/v1/realtime/calls/{identifier(call.get('call_id'))}/media?{query}", item_id, types[0]


def read(response: Any, item_id: str, maximum: int, expected_digest: str | None, expected_size: int | None,
         expected_type: str | None, deadline: float) -> DownloadedFile:
    def single(header: str) -> str:
        values = response.headers.get_all(header, [])
        if len(values) != 1:
            raise ValueError("Missing or ambiguous download header")
        return values[0]

    if response.status != 200 or "Content-Range" in response.headers or "Transfer-Encoding" in response.headers:
        raise ValueError("Expected a full file")
    if "Content-Encoding" in response.headers and single("Content-Encoding").lower() != "identity":
        raise ValueError("Encoded downloads are not supported")
    mime = single("Content-Type")
    if mime not in _EXT or (expected_type is not None and mime != expected_type):
        raise ValueError("Unexpected file type")
    name = f"LampOS-{item_id}.{_EXT[mime]}"
    if single("Content-Disposition") != "attachment; filename=" + name:
        raise ValueError("Unexpected file name")
    size = single("Content-Length")
    if not re.fullmatch("[1-9][0-9]{0,8}", size) or int(size) > maximum:
        raise ValueError("Invalid file size")
    total = int(size)
    claimed = digest(single("X-Lamp-Artifact-SHA256"))
    if ((expected_digest is not None and expected_digest != claimed)
            or (expected_size is not None and expected_size != total)):
        raise ValueError("File metadata changed")

    sha = hashlib.sha256()
    with io.BytesIO() as data:
        while True:
            if time.monotonic() >= deadline:
                raise TimeoutError("Download timed out")
            try:
                chunk = response.read1(min(PART, total - data.tell() + 1))
            except http.client.IncompleteRead:
                raise ValueError("Incomplete file") from None
            if not chunk:
                break
            if data.tell() + len(chunk) > total:
                raise ValueError("Unexpected file length")
            sha.update(chunk)
            data.write(chunk)
        if time.monotonic() >= deadline:
            raise TimeoutError("Download timed out")
        if data.tell() != total or sha.hexdigest() != claimed:
            raise ValueError("Incomplete or inconsistent file")
        return DownloadedFile(name, mime, claimed, data.getvalue())
