"""Personal creator controls. No application key is sent to these endpoints."""
from __future__ import annotations

import hashlib
import json
import re
import secrets
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, TypedDict

from ._schema import _reject_non_json_number, check_json_answer, check_schema
from .metrics import EvalEventMetrics

if TYPE_CHECKING:
    from .client import LamposClient


class AgentVersion(TypedDict):
    agent_id: str
    version: int
    system_prompt: str
    tool_policy: dict[str, Any]
    harness_defaults: dict[str, Any]


class AgentSnapshot(TypedDict):
    definition: dict[str, Any]
    version: AgentVersion
    binding: dict[str, Any]


class _ToolCallOptions(TypedDict, total=False):
    # Omit on every call in a turn, or use contiguous stages starting at 1.
    stage: Literal[1, 2, 3, 4, 5, 6, 7, 8]


class EvalToolCall(_ToolCallOptions):
    """A synthetic result bound to one exact call in a saved evaluation case."""

    turn: Literal[1, 2, 3, 4]
    name: str
    arguments: str
    result: str


class _TransitionOptions(TypedDict, total=False):
    when: dict[str, str]
    set: dict[str, str]
    effects: list[str]


class EvalStateTransition(_TransitionOptions):
    """Apply when the one-based tool fixture executes during offline evaluation."""

    fixture: int


class EvalStateCheck(TypedDict):
    """Private state and exact effect counts expected at the end of a replay."""

    initial: dict[str, str]
    expected: dict[str, str]
    expected_effects: dict[str, int]
    transitions: list[EvalStateTransition]


EvalGrader = Literal["exact", "contains", "json_equal", "json_schema"]


class _GradingOptions(TypedDict, total=False):
    grader: EvalGrader


class EvalTurnCheck(_GradingOptions):
    """Grade an earlier assistant reply separately from the final answer."""

    turn: Literal[1, 2, 3]
    answer: str


class _CaseOptions(_GradingOptions, total=False):
    correction: str
    # A JSON object string for offline event evaluation, distinct from a live event push.
    event_payload: str
    expect_suppressed: bool
    followups: list[str]
    tool_calls: list[EvalToolCall]
    state_check: EvalStateCheck
    # Offer the pinned remote tools and fail the tool check on any proposal.
    expect_no_tool_calls: Literal[True]
    turn_checks: list[EvalTurnCheck]
    max_steps: int
    priority: Literal[1, 2, 3, 4, 5]
    must_pass: bool


class EvalCase(_CaseOptions):
    id: str
    prompt: str
    answer: str


class EvalSuiteRef(TypedDict):
    version: int
    sha256: str
    case_count: int
    diagnostic_only: bool
    created_at: str


class EvalSuite(EvalSuiteRef):
    cases: list[EvalCase]


class _SuitePage(TypedDict):
    items: list[EvalSuiteRef]


EvalContinuationMode = Literal["checkpoint", "disabled"]
EvalEventDecision = Literal["publish", "suppress"]
EvalReasoningEffort = Literal["none", "minimal", "low", "medium", "high", "xhigh"]


class _CaseDetails(TypedDict, total=False):
    model: str
    reasoning_effort: EvalReasoningEffort
    continuation_mode: EvalContinuationMode
    # Tool batches reconstructed across successful requests. A batch can count more than once.
    replayed_batches: int
    output: str
    truncated: bool
    error_code: str
    # Present only when the final reply was graded against an inline schema.
    # This observation is independent of other constraints and the overall grade.
    json_schema_matched: bool
    event_decision: EvalEventDecision
    # Explicit zero measures tool restraint. An absent count is unmeasured.
    tool_calls_expected: int
    tool_calls_observed: int
    tool_calls_matched: int
    # Staged trials only. A measured zero is distinct from an absent observation.
    tool_calls_premature: int
    # Both verdicts are absent for cases without a measured state check.
    state_matched: bool
    effects_matched: bool
    checked_turns: list[int]
    failed_turns: list[int]
    input_tokens: int
    cached_tokens: int
    output_tokens: int
    cost_micros: int


class EvalCaseResult(_CaseDetails):
    id: str
    status: Literal["PASSED", "FAILED", "ERROR"]
    steps: int
    elapsed_ms: float


class _JobDetails(TypedDict, total=False):
    cases: list[EvalCaseResult]
    event_metrics: EvalEventMetrics
    failure_code: str


class EvalJob(_JobDetails):
    job_id: str
    agent_id: str
    agent_version: int
    suite_version: int
    suite_sha256: str
    status: Literal["QUEUED", "RUNNING", "COMPLETED", "FAILED", "CANCELED"]
    total: int
    completed: int
    passed: int
    failed: int
    errors: int
    created_at: str
    updated_at: str


class _JobPage(TypedDict):
    items: list[EvalJob]


class _Canary(TypedDict, total=False):
    canary_enabled: bool


class DeveloperApp(_Canary):
    app_id: str
    agent_id: str
    name: str
    revision: int
    status: Literal["ACTIVE", "DISABLED"]
    created_at: str
    updated_at: str


class _AppPage(TypedDict):
    apps: list[DeveloperApp]


@dataclass(frozen=True)
class AppGrant:
    app: DeveloperApp
    app_key: str = field(repr=False)


class _PolicyOptions(TypedDict, total=False):
    canary_traffic_pct: int
    min_canary_runs: int
    max_canary_days: int
    max_friction_rate_delta: float
    statistical_gate: bool
    signal_threshold: int
    candidate_count: int
    max_generations: int
    max_prompt_growth_pct: float
    min_targeted_gain: float
    max_anchor_drop: float
    max_token_growth_pct: float
    max_latency_growth_pct: float


class EvolutionPolicy(_PolicyOptions):
    enabled: bool
    mode: Literal["DISABLED", "SUGGEST_ONLY", "AUTO_CANARY"]
    allowed_targets: list[Literal["PROMPT", "SKILL_CRYSTALLIZATION", "HARNESS_TUNING"]] | None


def _path(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value):
        raise ValueError("Invalid resource ID")
    return value


def _revision(version: int, minimum: int = 1) -> int:
    if type(version) is not int or version < minimum:
        raise ValueError("Invalid version")
    return version


def _operation(value: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", value):
        raise ValueError("An operation requires a lowercase UUID")
    return value


def suite_reference(suite: EvalSuiteRef) -> dict[str, Any]:
    digest = suite.get("sha256", "")
    if not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("A suite requires its exact SHA-256 digest")
    return {"suite_version": _revision(suite.get("version", 0)), "suite_sha256": digest}


def _json_object(value: object, limit: int) -> bool:
    try:
        return (isinstance(value, str) and len(value.encode()) <= limit
                and isinstance(json.loads(value, parse_int=str, parse_float=str,
                                          parse_constant=_reject_non_json_number), dict))
    except (ValueError, RecursionError):
        return False


def _check_answer(answer: object, grader: object) -> None:
    if (not isinstance(answer, str) or len(answer) > 4096 or not answer.strip() or "\0" in answer
            or grader not in ("exact", "contains", "json_equal", "json_schema")):
        raise ValueError("Invalid reference answer or grader")
    # The server compiles contains as a quoted literal with the same byte limit.
    escaped = sum(c in r"\.+*?()|[]{}^$" for c in answer) if grader == "contains" else 0
    try:
        if len(answer.encode()) + escaped > 4096:
            raise ValueError
        if grader == "json_equal":
            check_json_answer(answer)
        elif grader == "json_schema":
            check_schema(answer)
    except (ValueError, RecursionError):
        raise ValueError("Invalid reference answer for this grader") from None


def _check_case(case: EvalCase) -> None:
    if "expect_no_tool_calls" in case and (
        case["expect_no_tool_calls"] is not True or "tool_calls" in case or "event_payload" in case
    ):
        raise ValueError("expect_no_tool_calls requires true and excludes tool_calls and event_payload")
    suppressed = case.get("expect_suppressed", False)
    if type(suppressed) is not bool or (suppressed and "event_payload" not in case):
        raise ValueError("Only event cases may expect suppression")
    if "event_payload" not in case:
        if case.get("grader") in ("json_equal", "json_schema"):
            _check_answer(case.get("answer"), case["grader"])
        return
    if not _json_object(case["event_payload"], 4096):
        raise ValueError("Event payload must be a JSON object string up to 4096 UTF-8 bytes")
    if any(field in case for field in ("followups", "tool_calls", "turn_checks")):
        raise ValueError("Event cases cannot include followups, tool calls or turn checks")
    answer, grader = case.get("answer"), case.get("grader", "exact")
    if suppressed:
        if answer != "" or grader != "exact":
            raise ValueError("Suppression requires an empty answer and the exact grader")
    else:
        _check_answer(answer, grader)


def _check_turns(case: EvalCase) -> None:
    if "turn_checks" not in case:
        return
    checks, prompts = case["turn_checks"], case.get("followups")
    if (not isinstance(checks, list) or not isinstance(prompts, list)
            or not 1 <= len(checks) <= len(prompts) <= 3):
        raise ValueError("Turn checks require one to three intermediate turns")
    previous = 0
    for check in checks:
        if not isinstance(check, dict) or set(check) - {"turn", "answer", "grader"}:
            raise ValueError("Invalid turn check")
        turn, answer, grader = check.get("turn"), check.get("answer"), check.get("grader", "exact")
        if type(turn) is not int or not previous < turn <= len(prompts):
            raise ValueError("Check distinct intermediate turns in increasing order")
        previous = turn
        _check_answer(answer, grader)


def _check_tool_calls(case: EvalCase) -> None:
    if "tool_calls" not in case:
        return
    calls = case["tool_calls"]
    if not isinstance(calls, list) or not 1 <= len(calls) <= 8:
        raise ValueError("A tool replay requires one to eight calls")
    previous, previous_stage = 0, 0
    seen = []
    for call in calls:
        if not isinstance(call, dict) or call.keys() - {"stage"} != {"turn", "name", "arguments", "result"}:
            raise ValueError("Expected a turn, tool name, arguments and result")
        turn, name = call["turn"], call["name"]
        if (type(turn) is not int or not max(1, previous) <= turn <= min(4, 1 + len(case.get("followups", [])))
                or not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,63}", name)):
            raise ValueError("Invalid tool name or unordered replay turn")
        stage = call.get("stage", 0)
        if "stage" in call and (type(stage) is not int or not 1 <= stage <= 8):
            raise ValueError("Tool stages must be integers from 1 to 8")
        if turn != previous:
            previous_stage = 0
        elif bool(stage) != bool(previous_stage):
            raise ValueError("Stage every tool call in a turn or omit stage throughout that turn")
        if not previous_stage <= stage <= previous_stage + 1:
            raise ValueError("Tool stages must start at 1 and stay equal or advance by 1")
        previous, previous_stage = turn, stage
        raw = call["arguments"]
        if not isinstance(raw, str) or len(raw.encode()) > 4096 or not _json_object(call["result"], 8192):
            raise ValueError("Replay arguments and result must be bounded JSON object strings")
        try:
            arguments = check_json_answer(raw, compare_numbers=True)
        except (ValueError, RecursionError):
            raise ValueError("Invalid replay arguments") from None
        if not isinstance(arguments, dict):
            raise ValueError("Replay arguments must encode a JSON object")
        # Compare at most eight parsed objects. Always submit the original text.
        key = turn, stage, name, arguments
        if key in seen:
            raise ValueError("Duplicate replay call")
        seen.append(key)


def _state_name(name: object) -> bool:
    return isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", name) is not None


def _state_fields(fields: object, initial: dict[str, str] | None = None) -> bool:
    return (isinstance(fields, dict) and 1 <= len(fields) <= 32
            and all(_state_name(k) and (initial is None or k in initial)
                    and isinstance(v, str) and v.strip() and "\0" not in v and len(v.encode()) <= 256
                    for k, v in fields.items()))


def _check_state(case: EvalCase) -> None:
    if "state_check" not in case:
        return
    check = case["state_check"]
    calls = case.get("tool_calls", [])
    if not any(c.get("stage") == 1 for c in calls):
        raise ValueError("State checks require staged tool calls")
    if not isinstance(check, dict) or check.keys() != EvalStateCheck.__required_keys__:
        raise ValueError("Expected initial, expected, expected_effects and transitions")
    initial, expected = check["initial"], check["expected"]
    if (not _state_fields(initial) or not _state_fields(expected, initial)
            or expected.keys() != initial.keys()):
        raise ValueError("Initial and expected state must describe the same 1 to 32 fields")
    counts = check["expected_effects"]
    if (not isinstance(counts, dict) or len(counts) > 32
            or any(not _state_name(k) or type(n) is not int or not 1 <= n <= 64 for k, n in counts.items())):
        raise ValueError("Expected positive effect counts up to 64")
    transitions = check["transitions"]
    if not isinstance(transitions, list) or not 1 <= len(transitions) <= 8:
        raise ValueError("Expected one to eight state transitions")
    seen: set[int] = set()
    for change in transitions:
        if (not isinstance(change, dict) or change.keys() - {"fixture", "when", "set", "effects"}
                or not {"set", "effects"}.intersection(change)):
            raise ValueError("A transition must set fields or record effects")
        index = change.get("fixture")
        if type(index) is not int or not 1 <= index <= len(calls) or index in seen:
            raise ValueError("Use a distinct one-based fixture index for each transition")
        seen.add(index)
        for key in ("when", "set"):
            if key in change and not _state_fields(change[key], initial):
                raise ValueError("Use fields declared in the initial state")
        if "effects" in change:
            effects = change["effects"]
            if not isinstance(effects, list) or not 1 <= len(effects) <= 8 or not all(map(_state_name, effects)):
                raise ValueError("A transition can record one to eight named effects")


class CreatorAPI:
    def __init__(self, client: LamposClient):
        self._client = client
        self._agents = client.api_prefix + "/agents"
        self._apps = client.api_prefix + "/developer/apps"

    def _agent(self, agent_id: str) -> str:
        return self._agents + "/" + _path(agent_id)

    def _delete(self, path: str, headers: dict[str, str] | None = None) -> None:
        with self._client._open("DELETE", path, None, headers=headers) as response:
            if response.status != 204:
                from .client import LamposError
                raise LamposError(502, "Expected a deletion receipt", "invalid_response")

    def create_agent(self, agent_id: str, blueprint: dict[str, Any], *,
                     visibility: Literal["PRIVATE", "PUBLIC"] = "PRIVATE",
                     archetype: Literal["COMPANION", "TASK_SPECIALIST"] = "COMPANION") -> AgentSnapshot:
        return self._client._request_json(AgentSnapshot, "POST", self._agents, {
            "agent_id": _path(agent_id), "visibility": visibility, "archetype": archetype, "version": blueprint,
        })

    def get_agent(self, agent_id: str, *, expected_version: int | None = None) -> AgentSnapshot:
        query = "" if expected_version is None else f"?version={_revision(expected_version)}"
        return self._client._request_json(AgentSnapshot, "GET", self._agent(agent_id) + query)

    def publish_agent(self, agent_id: str, blueprint: dict[str, Any], *, expected_version: int) -> AgentVersion:
        return self._client._request_json(AgentVersion, "POST", self._agent(agent_id) + "/versions", blueprint,
                                          headers={"If-Match": f'"{_revision(expected_version)}"'})

    def publish_eval_suite(self, agent_id: str, cases: list[EvalCase], *, expected_version: int,
                           operation_id: str) -> EvalSuiteRef:
        for case in cases:
            _check_case(case)
            _check_turns(case)
            _check_tool_calls(case)
            _check_state(case)
        return self._client._request_json(EvalSuiteRef, "POST", self._agent(agent_id) + "/eval-suites", {
            "operation_id": _operation(operation_id), "expected_version": _revision(expected_version, 0), "cases": cases,
        })

    def list_eval_suites(self, agent_id: str) -> list[EvalSuiteRef]:
        return self._client._request_json(_SuitePage, "GET", self._agent(agent_id) + "/eval-suites")["items"]

    def get_eval_suite(self, agent_id: str, version: int) -> EvalSuite:
        path = self._agent(agent_id) + f"/eval-suites/{_revision(version)}"
        return self._client._request_json(EvalSuite, "GET", path)

    def start_eval_job(self, agent_id: str, *, agent_version: int, suite: EvalSuiteRef, operation_id: str) -> EvalJob:
        return self._client._request_json(EvalJob, "POST", self._agent(agent_id) + "/eval-jobs", {
            "operation_id": _operation(operation_id), "agent_version": _revision(agent_version), **suite_reference(suite),
        })

    def list_eval_jobs(self, agent_id: str) -> list[EvalJob]:
        return self._client._request_json(_JobPage, "GET", self._agent(agent_id) + "/eval-jobs")["items"]

    def get_eval_job(self, agent_id: str, job_id: str) -> EvalJob:
        return self._client._request_json(EvalJob, "GET", self._agent(agent_id) + "/eval-jobs/" + _operation(job_id))

    def cancel_eval_job(self, agent_id: str, job_id: str) -> None:
        self._delete(self._agent(agent_id) + "/eval-jobs/" + _operation(job_id))

    def get_evolution_policy(self, agent_id: str) -> EvolutionPolicy:
        return self._client._request_json(EvolutionPolicy, "GET", self._agent(agent_id) + "/evolution/policy")

    def set_evolution_policy(self, agent_id: str, policy: EvolutionPolicy) -> EvolutionPolicy:
        return self._client._request_json(EvolutionPolicy, "PUT", self._agent(agent_id) + "/evolution/policy", dict(policy))

    def list_apps(self) -> list[DeveloperApp]:
        return self._client._request_json(_AppPage, "GET", self._apps)["apps"]

    def _issue(self, path: str, data: dict[str, Any], revision: int | None = None) -> AppGrant:
        key = secrets.token_hex(32)
        data["api_key_sha256"] = hashlib.sha256(key.encode("ascii")).hexdigest()
        headers = None if revision is None else {"If-Match": f'"{_revision(revision)}"'}
        return AppGrant(self._client._request_json(DeveloperApp, "POST", path, data, headers=headers), key)

    def create_app(self, name: str, agent_id: str, *, canary_enabled: bool = False) -> AppGrant:
        return self._issue(self._apps, {"name": name, "agent_id": _path(agent_id), "canary_enabled": canary_enabled})

    def rotate_app(self, app_id: str, *, revision: int) -> AppGrant:
        return self._issue(self._apps + "/" + _path(app_id) + "/rotate", {}, revision)

    def revoke_app(self, app_id: str, *, revision: int) -> None:
        self._delete(self._apps + "/" + _path(app_id), {"If-Match": f'"{_revision(revision)}"'})
