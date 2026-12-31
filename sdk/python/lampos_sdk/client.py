from __future__ import annotations

import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Generator
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from threading import BoundedSemaphore, RLock
from typing import Any, Literal, TypeVar, cast, get_args, get_origin

from . import _delivery, _handoff
from . import _pulse
from .creator import CreatorAPI, EvalJob, EvalSuiteRef, _JobPage, suite_reference
from .metrics import _metrics
from .types import (
    BUSINESS_FEEDBACK_REASONS,
    FEEDBACK_REASONS,
    AccessTokens,
    CalendarPrepSpec,
    CalendarPrepTrigger,
    CallAccess,
    ConnectorCatalog,
    ConnectorMetadata,
    CreateMemoryEvidenceRequest,
    EvidenceAnchor,
    EvolutionAction,
    EvolutionCampaign,
    FeedbackReason,
    HitlDecision,
    InboxActionResponse,
    InboxMetrics,
    InboxPage,
    InboxStatus,
    MemoryEvidencePage,
    MemoryItem,
    MemoryPage,
    MemoryUses,
    MemoryRange,
    MeResponse,
    RewindMode,
    RunReceipt,
    RunRecord,
    SessionEvent,
    SteerItem,
    TimelineOperation,
    TimelinePreview,
    TrialBriefingCounts,
    TrialFeedback,
    TrialFeedbackCounts,
    TrialOutcomeCounts,
    TrialOutcomes,
)

_TERMINAL = {"COMPLETED", "COMPLETED_SUPPRESSED", "FAILED", "CANCELED", "QUARANTINED_POISON_PILL"}
_Response = TypeVar("_Response")
# Omission is valid. An explicit None must never silently create a rating.
_NO_REASON = cast(FeedbackReason, object())


def _body(**values: Any) -> dict[str, Any]:
    return {name: value for name, value in values.items() if value is not None}


def _key(value: str | None) -> dict[str, str]:
    if value is None:
        return {}
    if not value.strip() or len(value.encode()) > 200:
        raise ValueError("Invalid idempotency key")
    return {"Idempotency-Key": value}


_MEMORY_ID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_MEMORY_REVISION = re.compile(r"[0-9a-f]{64}")


def _id(value: str) -> str:
    return urllib.parse.quote(value, safe="")


class LamposError(RuntimeError):
    """HTTP or protocol error returned by a LampOS Gateway."""

    def __init__(self, status: int, message: str, code: str | None = None, details: Any = None) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.details = details


def _valid_turns(value: object) -> bool:
    if not isinstance(value, list) or not 1 <= len(value) <= 3:
        return False
    previous = 0
    for turn in value:
        if type(turn) is not int or not previous < turn <= 3:
            return False
        previous = turn
    return True


def _valid_tool_evidence(row: dict[str, Any]) -> bool:
    mode = row.get("continuation_mode")
    if "continuation_mode" in row and (mode not in ("disabled", "checkpoint") or "event_decision" in row):
        return False
    if "replayed_batches" in row:
        batches = row["replayed_batches"]
        if type(batches) is not int or batches < 0 or mode is None or (mode == "disabled" and batches != 0):
            return False
    mismatch = row.get("error_code") in ("tool_calls_mismatch", "tool_and_answer_mismatch")
    state_error = row.get("error_code") == "business_outcome_mismatch"
    if "state_matched" in row or "effects_matched" in row or state_error:
        state, effects = row.get("state_matched"), row.get("effects_matched")
        if (type(state) is not bool or type(effects) is not bool or "tool_calls_premature" not in row
                or state_error != (not mismatch and not (state and effects))):
            return False
    if "tool_calls_expected" not in row:
        return (not mismatch and (mode is None or row["status"] == "ERROR")
                and not {"tool_calls_observed", "tool_calls_matched", "tool_calls_premature"}.intersection(row))
    expected = row["tool_calls_expected"]
    observed, matched = row.get("tool_calls_observed", 0), row.get("tool_calls_matched", 0)
    if ("event_decision" in row or any(type(n) is not int or n < 0 for n in (expected, observed, matched))
            or expected > 8 or matched > min(observed, expected)):
        return False
    if "tool_calls_premature" in row:
        early = row["tool_calls_premature"]
        if expected == 0 or row["status"] == "ERROR" or type(early) is not int or not 0 <= early <= observed - matched:
            return False
    if row["status"] == "ERROR":
        # Older servers could publish positive fixture counts on interrupted trials.
        return expected > 0 and not mismatch
    return mismatch == (observed != expected or matched != expected)


def _valid_case_verdict(row: object) -> bool:
    if not isinstance(row, dict) or row.get("status") not in ("PASSED", "FAILED", "ERROR"):
        return False
    status, code = row["status"], row.get("error_code", "")
    if not isinstance(code, str) or (status == "PASSED" and code) or not _valid_tool_evidence(row):
        return False
    if "checked_turns" in row:
        if status == "ERROR" or "event_decision" in row or not _valid_turns(row["checked_turns"]):
            return False
    if "failed_turns" in row:
        failed = row["failed_turns"]
        if status != "FAILED" or not _valid_turns(failed) or not set(failed).issubset(row.get("checked_turns", [])):
            return False
    matched = row.get("json_schema_matched")
    if "json_schema_matched" in row:
        if type(matched) is not bool or status == "ERROR" or (status == "PASSED" and not matched):
            return False
    # A tool or step failure can take precedence over an intermediate failure.
    # Only compare diagnoses that say something about the final answer.
    if code == "turn_checks_mismatch":
        return "failed_turns" in row and matched is not False
    if code == "json_schema_mismatch":
        return matched is False
    if code in ("invalid_json_output", "tool_and_answer_mismatch", "answer_and_step_limit", "event_decision_mismatch"):
        return matched is not True
    if code in ("tool_calls_mismatch", "step_limit_exceeded"):
        return matched is not False
    if code in ("answer_mismatch", "required_text_missing"):
        return matched is None
    return True


def _valid_trial_feedback_arm(counts: object, runs: object) -> bool:
    return (type(runs) is int and isinstance(counts, dict)
            and counts.keys() == TrialFeedbackCounts.__required_keys__
            and all(type(n) is int and n >= 0 for n in counts.values())
            and sum(counts.values()) <= runs)


def _trial_timestamp(value: object) -> bool:
    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}:[0-5][0-9])", value
    ):
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def _check_feedback_counts(campaign: EvolutionCampaign) -> None:
    total = campaign["business_feedback_count"]
    reasons = campaign.get("business_feedback_reasons", {})
    if (type(total) is not int or not 0 <= total <= 64 or not isinstance(reasons, dict)
            or any(k not in BUSINESS_FEEDBACK_REASONS or type(n) is not int or n < 1 for k, n in reasons.items())
            or sum(reasons.values()) > total):
        raise LamposError(502, "Invalid campaign feedback counts", "invalid_response")
    trial = campaign.get("trial")
    if isinstance(trial, dict) and "enrollment_closed_at" in trial:
        if ("outcomes" not in trial or not _trial_timestamp(trial["enrollment_closed_at"])
                or not _trial_timestamp(trial.get("deadline"))):
            raise LamposError(502, "Invalid trial enrollment cutoff", "invalid_response")
    if isinstance(trial, dict) and "outcomes" in trial:
        outcomes = trial["outcomes"]
        if (campaign["rollout_status"] != "CANARY_ACTIVE" or trial.get("business_traffic") is not True
                or not isinstance(outcomes, dict) or outcomes.keys() != TrialOutcomes.__required_keys__):
            raise LamposError(502, "Invalid business trial outcomes", "invalid_response")
        # Pending runs and final receipts can arrive ahead of the trial's run counters.
        for counts in outcomes.values():
            if (not isinstance(counts, dict) or counts.keys() != TrialOutcomeCounts.__required_keys__
                    or any(type(n) is not int or n < 0 for n in counts.values())):
                raise LamposError(502, "Invalid trial outcome counts", "invalid_response")
    if isinstance(trial, dict) and "feedback" in trial:
        feedback = trial["feedback"]
        if (campaign["rollout_status"] != "CANARY_ACTIVE" or trial.get("business_traffic") is not True
                or not isinstance(feedback, dict) or feedback.keys() != TrialFeedback.__required_keys__):
            raise LamposError(502, "Invalid business trial feedback", "invalid_response")
        if (not _valid_trial_feedback_arm(feedback["baseline"], trial.get("baseline_runs"))
                or not _valid_trial_feedback_arm(feedback["candidate"], trial.get("candidate_runs"))):
            raise LamposError(502, "Invalid trial feedback counts", "invalid_response")
    if isinstance(trial, dict) and "briefings" in trial:
        details = trial["briefings"]
        if (not isinstance(details, dict) or type(details.get("requires_publish")) is not bool
                or type(details.get("requires_suppress")) is not bool
                or not (details["requires_publish"] or details["requires_suppress"])):
            raise LamposError(502, "Invalid briefing requirements", "invalid_response")
        for side in ("baseline", "candidate"):
            counts = details.get(side)
            if not isinstance(counts, dict) or any(
                type(counts.get(k)) is not int or counts[k] < 0 for k in TrialBriefingCounts.__required_keys__
            ):
                raise LamposError(502, "Invalid briefing counts", "invalid_response")
            correct = counts.get("content_correct", 0)
            incorrect = counts.get("content_incorrect", 0)
            if (type(correct) is not int or type(incorrect) is not int or correct < 0 or incorrect < 0
                    or correct + incorrect > counts["true_positives"]):
                raise LamposError(502, "Invalid briefing content counts", "invalid_response")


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
        self._rotation = RLock()
        self._downloads = BoundedSemaphore(2)
        self._account_revision = 0

    @property
    def creator(self) -> CreatorAPI:
        return CreatorAPI(self)

    def login_passwordless(
        self,
        *,
        handle: str | None = None,
        device_fingerprint: str | None = None,
        bootstrap_token: str | None = None,
    ) -> AccessTokens:
        if bool((handle or "").strip()) == bool((device_fingerprint or "").strip()):
            raise ValueError("Supply exactly one handle or device_fingerprint")
        payload: dict[str, str] = {}
        if handle:
            payload["handle"] = handle
        if device_fingerprint:
            payload["device_fingerprint"] = device_fingerprint
        if bootstrap_token:
            payload["bootstrap_token"] = bootstrap_token
        tokens = self._request_json(AccessTokens, "POST", "/v1/auth/passwordless", payload, auth=False)
        with self._rotation:
            self._account_revision += 1
            self.access_token = tokens["access_token"]
            self.refresh_token = tokens["refresh_token"]
        return tokens

    def refresh_session(self) -> AccessTokens:
        return self._refresh_session(owner_only=False)

    def _refresh_session(self, *, owner_only: bool) -> AccessTokens:
        with self._rotation:
            if not self.refresh_token:
                raise LamposError(401, "No refresh token available")
            tokens = self._request_json(
                AccessTokens,
                "POST",
                "/v1/auth/refresh",
                {"refresh_token": self.refresh_token},
                auth=False,
                owner_only=owner_only,
            )
            self.access_token = tokens["access_token"]
            self.refresh_token = tokens["refresh_token"]
            return tokens

    def me(self) -> MeResponse:
        return self._request_json(MeResponse, "GET", "/v1/me")

    def send_message(
        self,
        session_id: str,
        text: str,
        *,
        idempotency_key: str | None = None,
        attachment_ids: list[str] | None = None,
        mode: Literal["auto", "queue"] | None = None,
        response_directives: str | None = None,
        overrides: dict[str, Any] | None = None,
        canvas_selection: dict[str, Any] | None = None,
    ) -> RunReceipt:
        path = f"{self.api_prefix}/sessions/{_id(session_id)}/messages"
        return self._request_json(
            RunReceipt,
            "POST", path, _body(text=text, attachment_ids=attachment_ids, mode=mode,
                               response_directives=response_directives, overrides=overrides,
                               canvas_selection=canvas_selection),
            headers=_key(idempotency_key),
        )

    def send_agent_message(
        self,
        agent_id: str,
        text: str,
        *,
        session_id: str | None = None,
        idempotency_key: str | None = None,
        attachment_ids: list[str] | None = None,
        mode: Literal["auto", "queue"] | None = None,
        response_directives: str | None = None,
        overrides: dict[str, Any] | None = None,
        canvas_selection: dict[str, Any] | None = None,
    ) -> RunReceipt:
        path = f"{self.api_prefix}/agents/{_id(agent_id)}/messages"
        return self._request_json(
            RunReceipt,
            "POST", path, _body(session_id=session_id, text=text, attachment_ids=attachment_ids, mode=mode,
                               response_directives=response_directives, overrides=overrides,
                               canvas_selection=canvas_selection),
            headers=_key(idempotency_key),
        )

    def get_run(self, run_id: str) -> RunRecord:
        return self._request_json(RunRecord, "GET", f"{self.api_prefix}/runs/{_id(run_id)}")

    def get_session_events(self, session_id: str, *, after_seq: int = 0, limit: int = 50) -> list[SessionEvent]:
        """Read a canonical history page. Its sequence is independent of stream cursors."""
        if type(after_seq) is not int or not 0 <= after_seq < 2**63 or type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("Invalid history cursor or limit")
        path = f"{self.api_prefix}/sessions/{_id(session_id)}/events?after_seq={after_seq}&limit={limit}"
        return self._request_json(list[SessionEvent], "GET", path)

    def negative_feedback(self, run_id: str, reason: FeedbackReason = _NO_REASON) -> None:
        """Record one user rating. Retries may repeat or omit its original reason."""
        payload = {"rating": "negative"}
        if reason is not _NO_REASON:
            if type(reason) is not str or reason not in FEEDBACK_REASONS:
                raise ValueError("Expected a supported negative feedback reason")
            payload["reason"] = reason
        with self._open("POST", f"{self.api_prefix}/runs/{_id(run_id)}/feedback", payload) as response:
            if response.status != 204:
                raise LamposError(502, "Expected a feedback receipt", "invalid_response")

    def cancel_run(self, run_id: str, *, clear_queue: bool = False) -> RunRecord:
        query = "?clear_queue=true" if clear_queue else ""
        return self._request_json(RunRecord, "POST", f"{self.api_prefix}/runs/{_id(run_id)}/cancel{query}")

    def approve_hitl(
        self,
        run_id: str,
        interaction_id: str,
        decision: HitlDecision,
        *,
        call_id: str,
        modified_args: dict[str, Any] | None = None,
        feedback: str | None = None,
    ) -> RunRecord:
        if not call_id:
            raise ValueError("call_id is required for a tool decision")
        if feedback and decision != "REJECT":
            raise ValueError("Feedback requires REJECT")
        if (decision == "MODIFY_AND_APPROVE") != (modified_args is not None):
            raise ValueError("Supply modified_args only for MODIFY_AND_APPROVE")
        body = _body(interaction_id=interaction_id, call_id=call_id, decision=decision,
                     modified_args=modified_args, feedback=feedback)
        return self._request_json(RunRecord, "POST", f"{self.api_prefix}/runs/{_id(run_id)}/hitl", body)

    def respond_to_question(
        self,
        run_id: str,
        interaction_id: str,
        *,
        call_id: str,
        selected_option_ids: list[str] | None = None,
        freeform_text: str | None = None,
    ) -> RunRecord:
        if not call_id:
            raise ValueError("call_id is required for a question")
        body = _body(interaction_id=interaction_id, call_id=call_id, option_ids=selected_option_ids,
                     freeform=freeform_text)
        return self._request_json(RunRecord, "POST", f"{self.api_prefix}/runs/{_id(run_id)}/respond", body)

    def steer_session(
        self, session_id: str, text: str, *, idempotency_key: str | None = None,
    ) -> SteerItem:
        return self._request_json(
            SteerItem,
            "POST", f"{self.api_prefix}/sessions/{_id(session_id)}/steer", {"text": text},
            headers=_key(str(uuid.uuid4()) if idempotency_key is None else idempotency_key),
        )

    def fork_session(
        self,
        session_id: str,
        *,
        operation_id: str,
        seq_no: int,
        checkpoint_id: str | None = None,
        fork_workspace: bool | None = None,
        expected_head_seq_no: int | None = None,
        expected_revision: int | None = None,
    ) -> TimelineOperation:
        body = _body(operation_id=operation_id, seq_no=seq_no, checkpoint_id=checkpoint_id,
                     fork_workspace=fork_workspace, expected_head_seq_no=expected_head_seq_no,
                     expected_revision=expected_revision)
        return self._request_json(TimelineOperation, "POST", f"{self.api_prefix}/sessions/{_id(session_id)}/fork", body)

    def preview_rewind(
        self,
        session_id: str,
        *,
        mode: RewindMode,
        target_seq_no: int,
        checkpoint_id: str | None = None,
        expected_head_seq_no: int | None = None,
        expected_revision: int | None = None,
    ) -> TimelinePreview:
        body = _body(mode=mode, target_seq_no=target_seq_no, checkpoint_id=checkpoint_id,
                     expected_head_seq_no=expected_head_seq_no, expected_revision=expected_revision)
        return self._request_json(TimelinePreview, "POST", f"{self.api_prefix}/sessions/{_id(session_id)}/rewind/preview", body)

    def rewind_session(
        self,
        session_id: str,
        *,
        operation_id: str,
        mode: RewindMode,
        target_seq_no: int,
        checkpoint_id: str | None = None,
        expected_head_seq_no: int | None = None,
        expected_revision: int | None = None,
    ) -> TimelineOperation:
        body = _body(operation_id=operation_id, mode=mode, target_seq_no=target_seq_no, checkpoint_id=checkpoint_id,
                     expected_head_seq_no=expected_head_seq_no, expected_revision=expected_revision)
        return self._request_json(TimelineOperation, "POST", f"{self.api_prefix}/sessions/{_id(session_id)}/rewind", body)

    def get_timeline_operation(self, session_id: str, operation_id: str) -> TimelineOperation:
        path = f"{self.api_prefix}/sessions/{_id(session_id)}/timeline-operations/{_id(operation_id)}"
        return self._request_json(TimelineOperation, "GET", path)

    def preview_call_handoff(self, spec: _handoff.CallTaskPreview) -> _handoff.CallTaskReview:
        """Review one exact task. This never submits a run."""
        preview = _handoff.preview(spec)
        row = self._request_json(_handoff.CallTaskReview, "POST", self.api_prefix + "/call-handoffs/preview",
                                 dict(preview), owner_only=True, expected_status=200)
        try:
            return _handoff.review(row, preview)
        except ValueError:
            raise LamposError(502, "Invalid call handoff preview", "invalid_response") from None

    def confirm_call_handoff(self, review: _handoff.CallTaskReview, *,
                             expected_action_hash: str) -> _handoff.CallTaskReceipt:
        """Submit only after the owner approved the displayed preview."""
        snapshot = _handoff.review(review)
        body = _handoff.confirmation(snapshot, expected_action_hash)
        row = self._request_json(_handoff.CallTaskReceipt, "POST", self.api_prefix + "/call-handoffs/confirm",
                                 body, owner_only=True, expected_status=202)
        try:
            return _handoff.receipt(row, reviewed=snapshot)
        except (KeyError, ValueError):
            raise LamposError(502, "Invalid call handoff confirmation", "invalid_response") from None

    def get_call_handoff(self, run_id: str, *, expected_action_hash: str | None = None) -> _handoff.CallTaskReceipt:
        """Read the authorized handoff and, if complete, its committed result locator."""
        path = f"{self.api_prefix}/runs/{_handoff.identifier(run_id)}/call-handoff"
        if expected_action_hash is not None:
            _handoff.digest(expected_action_hash)
        row = self._request_json(_handoff.CallTaskReceipt, "GET", path, owner_only=True, expected_status=200)
        try:
            return _handoff.receipt(row, run_id=run_id, expected_hash=expected_action_hash)
        except (KeyError, ValueError):
            raise LamposError(502, "Invalid call handoff receipt", "invalid_response") from None

    def download_artifact(self, session_id: str, artifact_id: str, *, expected_sha256: str | None = None,
                          expected_size: int | None = None, max_bytes: int = _delivery.MAX_FILE) -> _delivery.DownloadedFile:
        """Download one owner-authorized artifact into memory without a preview URL."""
        path = f"{self.api_prefix}/sessions/{_handoff.identifier(session_id)}/artifacts/{_delivery.artifact(artifact_id)}/download"
        return self._download(path, artifact_id, max_bytes, expected_sha256, expected_size)

    def download_call_media(self, event: SessionEvent, uri: str, *, expected_sha256: str | None = None,
                            expected_size: int | None = None, max_bytes: int = _delivery.MAX_CALL) -> _delivery.DownloadedFile:
        """Download an attachment from its exact recorded call event."""
        path, item_id, mime = _delivery.call_media(event, uri)
        return self._download(path, item_id, max_bytes, expected_sha256, expected_size, mime)

    def _download(self, path: str, item_id: str, maximum: int, sha: str | None, size: int | None,
                  mime: str | None = None) -> _delivery.DownloadedFile:
        if _handoff.sequence(maximum) > (_delivery.MAX_CALL if mime else _delivery.MAX_FILE):
            raise ValueError("Download limit exceeds the service maximum")
        if sha is not None:
            _handoff.digest(sha)
        if size is not None and _handoff.sequence(size) > maximum:
            raise ValueError("Expected file exceeds the download limit")
        if not self._downloads.acquire(blocking=False):
            raise LamposError(429, "Two downloads are already active", "download_busy")
        try:
            deadline = time.monotonic() + 240
            revision = self._account_revision
            with self._open("GET", path, None, owner_only=True, headers={"Accept-Encoding": "identity"}) as response:
                try:
                    download = _delivery.read(response, item_id, maximum, sha, size, mime, deadline)
                except ValueError:
                    raise LamposError(502, "Invalid or incomplete download", "invalid_response") from None
            if revision != self._account_revision:
                raise LamposError(401, "Account changed during download")
            return download
        finally:
            self._downloads.release()

    def start_call(
        self,
        *,
        mode: Literal["VOICE_ONLY", "VIDEO_CALL", "audio", "video"] = "VOICE_ONLY",
        transport: Literal["websocket", "livekit", "auto"] | None = None,
        sync_call_context: bool | None = None,
        binary_audio: bool | None = None,
    ) -> CallAccess:
        wire_mode = {"audio": "VOICE_ONLY", "video": "VIDEO_CALL"}.get(mode, mode)
        body = _body(mode=wire_mode, transport=transport, sync_call_context=sync_call_context,
                     binary_audio=binary_audio)
        return self._request_json(CallAccess, "POST", "/v1/realtime/calls", body)

    def list_memories(
        self, *, query: str = "", kind: Literal["SEMANTIC", "PROCEDURAL"] | None = None,
        history: bool = False, limit: int | None = None, window: MemoryRange | None = None, source_title: str | None = None,
    ) -> MemoryPage:
        """Search the owner's Memory Bank. History never returns deleted entries.

        A window requires axis and RFC 3339 from (inclusive) and until (exclusive).
        """
        params = _body(q=query or None, source_title=source_title, kind=kind, history="true" if history else None, limit=limit)
        if window is not None:
            if not (window.get("axis") and window.get("from") and window.get("until")):
                raise ValueError("Memory window requires axis, from and until")
            params.update({"axis": window["axis"], "from": window["from"], "until": window["until"]})
        suffix = "?" + urllib.parse.urlencode(params) if params else ""
        return self._request_json(MemoryPage, "GET", f"{self.api_prefix}/memory/items{suffix}")

    def list_memory_uses(self, memory_id: str, *, history: bool = False) -> MemoryUses:
        """Find final answers whose model request included this version of the fact."""
        if not _MEMORY_ID.fullmatch(memory_id) or type(history) is not bool:
            raise ValueError("Invalid memory use lookup")
        path = f"{self.api_prefix}/memory/items/{memory_id}/uses" + ("?history=true" if history else "")
        return self._request_json(MemoryUses, "GET", path)

    def correct_memory(self, memory_id: str, expected_revision: str, fact: str) -> MemoryItem:
        """Replace the observed version. The previous sources stay with the original fact."""
        if (not _MEMORY_ID.fullmatch(memory_id) or not _MEMORY_REVISION.fullmatch(expected_revision)
                or not fact.strip() or "\0" in fact or len(fact.encode("utf-8")) > 2048):
            raise ValueError("Invalid memory correction")
        path = f"{self.api_prefix}/memory/items/{memory_id}/correct"
        item = self._request_json(MemoryItem, "POST", path, {"expected_revision": expected_revision, "fact": fact})
        if (not isinstance(item["id"], str) or not _MEMORY_ID.fullmatch(item["id"]) or item["id"] == memory_id
                or not isinstance(item.get("revision"), str) or not _MEMORY_REVISION.fullmatch(item["revision"])
                or item["fact"] != fact or item.get("superseded_at") or item.get("merged") or item.get("corrected")):
            raise LamposError(502, "Invalid memory correction receipt", "invalid_response")
        return item

    def forget_memory(self, memory_id: str, *, history: bool = False) -> None:
        """Set history only for the ID of a previous owner-corrected version."""
        if not _MEMORY_ID.fullmatch(memory_id) or type(history) is not bool:
            raise ValueError("Invalid memory deletion")
        path = f"{self.api_prefix}/memory/items/{memory_id}" + ("?history=true" if history else "")
        with self._open("DELETE", path, None) as response:
            if response.status != 204:
                raise LamposError(502, "Expected a memory deletion receipt", "invalid_response")

    def create_memory_evidence(self, request: CreateMemoryEvidenceRequest) -> EvidenceAnchor:
        anchor = self._request_json(EvidenceAnchor, "POST", f"{self.api_prefix}/memory/evidence", dict(request))
        if (not anchor["evidence_id"] or anchor["memory_id"] != request["memory_id"]
                or anchor["modality"] != request["modality"] or anchor["artifact_uri"] != request["artifact_uri"]
                or anchor["content_sha256"] != request["content_sha256"].lower()):
            raise LamposError(502, "Invalid evidence receipt", "invalid_response")
        return anchor

    def list_memory_evidence(self, memory_id: str) -> MemoryEvidencePage:
        if not memory_id.strip():
            raise ValueError("A memory ID is required")
        query = urllib.parse.urlencode({"memory_id": memory_id})
        page = self._request_json(MemoryEvidencePage, "GET", f"{self.api_prefix}/memory/evidence?{query}")
        if not isinstance(page["items"], list) or any(
            not isinstance(a, dict) or not a.get("evidence_id") or a.get("memory_id") != memory_id for a in page["items"]
        ):
            raise LamposError(502, "Invalid evidence list", "invalid_response")
        return page

    def create_calendar_prep_trigger(self, spec: CalendarPrepSpec) -> CalendarPrepTrigger:
        """Use the same operation_id when retrying a schedule creation."""
        return self._calendar_trigger("POST", spec=spec)

    def get_calendar_prep_trigger(self, trigger_id: str) -> CalendarPrepTrigger:
        return self._calendar_trigger("GET", _pulse.uuid(trigger_id))

    def replace_calendar_prep_trigger(
        self, trigger_id: str, spec: CalendarPrepSpec, *, revision: int,
    ) -> CalendarPrepTrigger:
        return self._calendar_trigger("PUT", _pulse.uuid(trigger_id), spec, _pulse.positive(revision))

    def cancel_calendar_prep_trigger(self, trigger_id: str, *, revision: int) -> None:
        path = f"{self.api_prefix}/triggers/{_pulse.uuid(trigger_id)}"
        with self._open("DELETE", path, None, headers={"If-Match": f'"{_pulse.positive(revision)}"'}) as response:
            if response.status != 204:
                raise LamposError(502, "Expected cancellation of the schedule", "invalid_response")

    def _calendar_trigger(
        self, method: str, trigger_id: str = "", spec: CalendarPrepSpec | None = None, revision: int | None = None,
    ) -> CalendarPrepTrigger:
        if spec is not None and not isinstance(spec, dict):
            raise ValueError("Expected a calendar preparation schedule")
        body = _pulse.calendar_spec(dict(spec)) if spec is not None else None
        if method != "GET" and body is None:
            raise ValueError("Missing calendar preparation schedule")
        path = f"{self.api_prefix}/triggers" + (f"/{trigger_id}" if trigger_id else "")
        row = self._request_json(CalendarPrepTrigger, method, path, body,
                                 headers={"If-Match": f'"{revision}"'} if revision is not None else None,
                                 expected_status=201 if method == "POST" else 200)
        if not _pulse.valid_trigger(dict(row), trigger_id, body, revision):
            raise LamposError(502, "Invalid calendar preparation trigger", "invalid_response")
        return row

    def get_inbox_metrics(self) -> InboxMetrics:
        """Read 30 days of personal inbox decisions across all accessible sessions."""
        row = self._request_json(InboxMetrics, "GET", f"{self.api_prefix}/inbox/metrics", expected_status=200)
        if not _pulse.valid_metrics(row):
            raise LamposError(502, "Invalid inbox metrics", "invalid_response")
        return row

    def list_inbox(self, *, status: InboxStatus | None = None, limit: int | None = None) -> InboxPage:
        if limit is not None and (type(limit) is not int or not 1 <= limit <= 200):
            raise ValueError("Invalid inbox limit")
        params = _body(status=status, limit=limit)
        suffix = "?" + urllib.parse.urlencode(params) if params else ""
        page = self._request_json(InboxPage, "GET", f"{self.api_prefix}/inbox{suffix}")
        if not isinstance(page["items"], list) or any(
            not isinstance(i, dict) or not _pulse.valid_item(i) or (status and i.get("status") != status) for i in page["items"]
        ):
            raise LamposError(502, "Invalid inbox list", "invalid_response")
        return page

    def approve_inbox_item(
        self, item_id: str, expected_action_hash: str, *, idempotency_key: str | None = None,
    ) -> InboxActionResponse:
        """Retry the reviewed item with the same hash and idempotency key."""
        if not re.fullmatch(r"[a-f0-9]{64}", expected_action_hash):
            raise ValueError("Invalid action hash")
        key = str(uuid.uuid4()) if idempotency_key is None else idempotency_key
        path = f"{self.api_prefix}/inbox/{_id(item_id)}/approve"
        result = self._request_json(InboxActionResponse, "POST", path,
                                    {"expected_action_hash": expected_action_hash}, headers=_key(key))
        item = result["item"]
        if (not isinstance(item, dict) or not _pulse.valid_item(item) or item.get("item_id") != item_id or item.get("status") != "APPROVED"
                or item.get("action_hash") != expected_action_hash or not result["session_id"]
                or item.get("session_id") != result["session_id"] or not result.get("execution_run_id")
                or item.get("approval_run_id") != result["execution_run_id"]):
            raise LamposError(502, "Invalid inbox approval receipt", "invalid_response")
        return result

    def dismiss_inbox_item(self, item_id: str) -> InboxActionResponse:
        path = f"{self.api_prefix}/inbox/{_id(item_id)}/dismiss"
        result = self._request_json(InboxActionResponse, "POST", path)
        item = result["item"]
        if (not isinstance(item, dict) or not _pulse.valid_item(item) or item.get("item_id") != item_id or item.get("status") != "DISMISSED"
                or result.get("execution_run_id") or not result["session_id"] or item.get("session_id") != result["session_id"]):
            raise LamposError(502, "Invalid inbox dismissal receipt", "invalid_response")
        return result

    listInbox = list_inbox
    getInboxMetrics = get_inbox_metrics
    approveInboxItem = approve_inbox_item
    dismissInboxItem = dismiss_inbox_item
    createMemoryEvidence = create_memory_evidence
    listMemoryEvidence = list_memory_evidence
    correctMemory = correct_memory
    listMemoryUses = list_memory_uses
    forgetMemory = forget_memory

    def connector_catalog(self) -> ConnectorCatalog:
        return self._request_json(ConnectorCatalog, "GET", "/v1/connectors")

    def list_connectors(self) -> list[ConnectorMetadata]:
        return self.connector_catalog()["connections"]

    def trigger_evolution(self, agent_id: str, *, idempotency_key: str | None = None,
                          suite: EvalSuiteRef | None = None) -> EvolutionCampaign:
        key = str(uuid.uuid4()) if idempotency_key is None else idempotency_key
        if not re.fullmatch(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", key):
            raise ValueError("An evolution idempotency_key must be a lowercase UUID")
        path = f"{self.api_prefix}/agents/{_id(agent_id)}/evolution/trigger"
        payload = {} if suite is None else suite_reference(suite)
        return self._request_json(EvolutionCampaign, "POST", path, payload, headers=_key(key))

    def list_evolution_campaigns(
        self, agent_id: str, *, history_days: int | None = None, before: str | None = None,
    ) -> list[EvolutionCampaign]:
        params: dict[str, str] = {}
        if history_days is not None:
            if type(history_days) is not int or not 1 <= history_days <= 30:
                raise ValueError("history_days must be an integer from 1 to 30")
            params["history_days"] = str(history_days)
        if before is not None:
            if history_days is None or not re.fullmatch(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", before):
                raise ValueError("before requires history_days and a campaign UUID")
            params["before"] = before
        path = f"{self.api_prefix}/agents/{_id(agent_id)}/evolution/campaigns"
        return self._request_json(list[EvolutionCampaign], "GET", path + ("?" + urllib.parse.urlencode(params) if params else ""))

    def decide_evolution(
        self, agent_id: str, campaign_id: str, action: EvolutionAction,
    ) -> EvolutionCampaign:
        if action not in ("approve", "reject", "rollback", "start-trial"):
            raise ValueError("Invalid evolution action")
        path = f"{self.api_prefix}/agents/{_id(agent_id)}/evolution/{_id(campaign_id)}/{action}"
        return self._request_json(EvolutionCampaign, "POST", path)

    def stream_run(
        self, receipt: RunReceipt, *, after_seq: int | None = None, last_event_id: str | None = None,
    ) -> Generator[StreamEvent, None, None]:
        """Follow one run. A paused interaction can be resumed from its journal id."""
        events = self.stream_session(receipt["session_id"], after_seq=after_seq, last_event_id=last_event_id)
        with closing(events):
            for event in events:
                if event.run_id != receipt["run_id"]:
                    continue
                yield event
                if event.event in ("agent.run.completed", "agent.run.failed", "agent.run.quarantined"):
                    return
                if event.event == "agent.run.status" and event.data.get("status") in _TERMINAL:
                    return

    def stream_session(
        self,
        session_id: str,
        *,
        after_seq: int | None = None,
        last_event_id: str | None = None,
    ) -> Generator[StreamEvent, None, None]:
        query = f"?after_seq={after_seq}" if after_seq is not None else ""
        path = f"{self.api_prefix}/sessions/{_id(session_id)}/stream{query}"
        headers = {"Accept": "text/event-stream"}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id

        with self._open("GET", path, None, headers=headers, auth=True) as resp:
            if resp.headers.get_content_type() != "text/event-stream":
                raise LamposError(502, "Expected a Gateway event stream", "invalid_stream")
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
                except ValueError:
                    raise LamposError(502, "Invalid Gateway event envelope", "invalid_stream") from None
                if not isinstance(parsed, dict):
                    raise LamposError(502, "Expected a Gateway event object", "invalid_stream")
                inner = parsed["data"] if isinstance(parsed.get("data"), dict) else {}
                ev = StreamEvent(
                    event=parsed["type"] if isinstance(parsed.get("type"), str) else event_name,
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
                    value = value.removeprefix(" ")
                else:
                    field, value = line, ""
                if field == "event":
                    event_name = value
                elif field == "id":
                    event_id = value
                elif field == "data":
                    data_lines.append(value)
            # Without a blank delimiter an interrupted frame cannot advance the cursor.

    def _request_json(
        self,
        shape: type[_Response],
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        headers: dict[str, str] | None = None,
        auth: bool = True,
        expected_status: int | None = None,
        owner_only: bool = False,
    ) -> _Response:
        options = {"owner_only": True} if owner_only else {}
        revision = self._account_revision
        with self._open(method, path, body, headers=headers, auth=auth, **options) as resp:
            if expected_status is not None and resp.status != expected_status:
                raise LamposError(502, "Unexpected Gateway status", "invalid_response")
            try:
                data = json.load(resp)
            except (ValueError, UnicodeError):
                raise LamposError(502, "Invalid Gateway JSON", "invalid_response") from None
        if owner_only and revision != self._account_revision:
            raise LamposError(401, "Account changed during request")
        is_list = get_origin(shape) is list
        record = get_args(shape)[0] if is_list else shape
        rows = data if is_list else [data]
        required: frozenset[str] = getattr(record, "__required_keys__")
        if not isinstance(rows, list) or any(not isinstance(r, dict) or not required.issubset(r) for r in rows):
            raise LamposError(502, f"Expected {record.__name__} response", "invalid_response")
        if record is EvolutionCampaign:
            for row in rows:
                _check_feedback_counts(row)
        if record is EvalJob:
            cases = data.get("cases", [])
            if not isinstance(cases, list) or not all(_valid_case_verdict(row) for row in cases):
                raise LamposError(502, "Invalid evaluation case verdict", "invalid_response")
            try:
                _metrics(data)
            except ValueError:
                raise LamposError(502, "Invalid event metrics", "invalid_response") from None
        if record is _JobPage:
            items = data["items"]
            if not isinstance(items, list) or any(
                not isinstance(item, dict) or "cases" in item or "event_metrics" in item for item in items
            ):
                raise LamposError(502, "Invalid evaluation summary", "invalid_response")
        return cast(_Response, data)

    def _open(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None,
        *,
        headers: dict[str, str] | None = None,
        auth: bool = True,
        owner_only: bool = False,
    ) -> Any:
        def send(req: urllib.request.Request) -> Any:
            if not owner_only:
                return urllib.request.urlopen(req, timeout=self.timeout)
            try:
                return _delivery.owner_open(self.base_url, req, timeout=min(self.timeout, 240))
            except urllib.error.HTTPError as exc:
                if 300 <= exc.code < 400:
                    exc.close()
                    raise LamposError(502, "Unexpected Gateway redirect", "invalid_response") from None
                raise

        def build_req(token: str | None) -> urllib.request.Request:
            req_headers = dict(headers or {})
            data: bytes | None = None
            if body is not None:
                data = json.dumps(body).encode("utf-8")
                req_headers.setdefault("Content-Type", "application/json")
            if auth and token:
                req_headers["Authorization"] = f"Bearer {token}"
            return urllib.request.Request(
                f"{self.base_url}{path}",
                data=data,
                headers=req_headers,
                method=method,
            )

        with self._rotation:
            issued_with, revision = self.access_token, self._account_revision
        try:
            return send(build_req(issued_with))
        except urllib.error.HTTPError as exc:
            if auth and exc.code == 401 and self.refresh_token:
                exc.read()
                exc.close()
                with self._rotation:
                    if revision != self._account_revision:
                        raise LamposError(401, "Account changed during retry") from None
                    if self.access_token == issued_with:
                        if owner_only:
                            self._refresh_session(owner_only=True)
                        else:
                            self.refresh_session()
                    retry = build_req(self.access_token)
                try:
                    return send(retry)
                except urllib.error.HTTPError as retry_exc:
                    raise self._to_error(retry_exc) from None
            raise self._to_error(exc) from None

    @staticmethod
    def _to_error(exc: urllib.error.HTTPError) -> LamposError:
        with exc:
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
