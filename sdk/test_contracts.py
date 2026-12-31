"""Validate shared wire cases, then test both published clients against a disposable lampd."""
from __future__ import annotations

import argparse
import base64
import contextlib
import http.server
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from urllib.parse import parse_qsl
from urllib.request import urlopen

import jsonschema
import yaml
from referencing import Registry
from referencing.jsonschema import DRAFT202012

SDK = Path(__file__).resolve().parent
ROOT = SDK.parent
SCHEMAS = ROOT / "api/openapi/v1"


def verify_agent_paths(registry, origin, docs):
    """Keep every Agent route visible to Gateway clients, including the legacy /v1 aliases."""
    agent = docs["agent-api.yaml"]
    gateway = docs["gateway.yaml"]
    public = gateway["paths"]
    prefix = agent["servers"][0]["url"]
    agent_refs = registry.resolver(origin + "agent-api.yaml")
    public_refs = registry.resolver(origin + "gateway.yaml")
    methods = {"get", "put", "patch", "post", "delete", "head", "options"}

    def resolve(value, refs):
        for _ in range(16):
            if not isinstance(value, dict) or "$ref" not in value:
                return value, refs
            link = refs.lookup(value["$ref"])
            value, refs = link.contents, link.resolver
        raise AssertionError("Cyclic or excessively deep OpenAPI reference")

    def signature(item, refs, default_auth):
        item, refs = resolve(item, refs)

        def shape(obj):
            return resolve(obj, refs)[0]

        return {
            method: (
                op.get("security", default_auth),
                [shape(p) for p in item.get("parameters", []) + op.get("parameters", [])],
                shape(op.get("requestBody")),
                {code: shape(body) for code, body in op["responses"].items()},
            )
            for method, op in item.items() if method in methods
        }

    for path, item in agent["paths"].items():
        actual = public[prefix + path]
        if signature(item, agent_refs, agent["security"]) != signature(actual, public_refs, gateway["security"]):
            raise AssertionError(f"Gateway alias differs from the Agent API for {path}")
    ids = {}
    for path, item in public.items():
        for method, op in resolve(item, public_refs)[0].items():
            if method not in methods:
                continue
            name = op.get("operationId")
            if name and name in ids:
                raise AssertionError(f"Duplicate operation {name} on {path} and {ids[name]}")
            ids[name] = path
            for requirement in op.get("security", []):
                missing = set(requirement) - gateway["components"]["securitySchemes"].keys()
                if missing:
                    raise AssertionError(f"Unknown Gateway security scheme on {path}: {missing}")


def verify_case_effort(agent, row):
    """A reported effort needs a model. Older receipts may omit the effort or both fields."""
    schema = agent["components"]["schemas"]["AgentEvalJob"]["properties"]["cases"]["items"]
    validator = jsonschema.Draft202012Validator(schema)
    legacy = {k: v for k, v in row.items() if k != "reasoning_effort"}
    unknown = {k: v for k, v in legacy.items() if k != "model"}
    validator.validate(legacy)
    validator.validate(unknown)
    for effort in ("none", "minimal", "low", "medium", "high", "xhigh"):
        validator.validate({**legacy, "reasoning_effort": effort})
    if (validator.is_valid({**unknown, "reasoning_effort": "none"}) or
            any(validator.is_valid({**legacy, "reasoning_effort": invalid}) for invalid in ("", "other", None, 1))):
        raise AssertionError("Invalid reasoning effort accepted by the Agent API schema")


def verify_case_continuation(agent, row):
    """Check legacy fixtures and distinguish an absent observation from an observed zero."""
    schema = agent["components"]["schemas"]["AgentEvalJob"]["properties"]["cases"]["items"]
    validator = jsonschema.Draft202012Validator(schema)
    legacy = {k: v for k, v in row.items() if k not in ("continuation_mode", "replayed_batches")}
    answer_only = {k: v for k, v in legacy.items() if not k.startswith("tool_calls_")}
    validator.validate(legacy)
    validator.validate(answer_only)
    for mode in ("checkpoint", "disabled"):
        validator.validate({**legacy, "continuation_mode": mode})
        validator.validate({**legacy, "continuation_mode": mode, "replayed_batches": 0})
    validator.validate({**legacy, "continuation_mode": "checkpoint", "replayed_batches": 3})
    for fields in (
        {"continuation_mode": "unknown"}, {"continuation_mode": None}, {"replayed_batches": 0},
        {"continuation_mode": "disabled", "replayed_batches": 1},
        *({"continuation_mode": "checkpoint", "replayed_batches": n} for n in (-1, 1.5, True, None)),
    ):
        if validator.is_valid({**legacy, **fields}):
            raise AssertionError("Invalid continuation measurement accepted by the Agent API schema")
    if validator.is_valid({**answer_only, "continuation_mode": "disabled"}):
        raise AssertionError("Continuation accepted on a graded answer-only case")


def verify_tool_stages(agent, fixtures):
    """Validate the public stage shape. The clients check ordering across fixture rows."""
    validator = jsonschema.Draft202012Validator({
        "components": agent["components"], "$ref": "#/components/schemas/AgentSuiteCase",
    })
    for case in fixtures["toolStageCases"]:
        validator.validate(case)
    base = fixtures["toolStageCases"][0]
    call = {k: v for k, v in base["tool_calls"][0].items() if k != "stage"}
    validator.validate({**base, "tool_calls": [call]})
    validator.validate({**base, "tool_calls": [{**call, "stage": n} for n in range(1, 9)]})
    for fields in ({"stage": bad} for bad in (0, -1, 9, True, None, "1", 1.5)):
        if validator.is_valid({**base, "tool_calls": [{**call, **fields}]}):
            raise AssertionError(f"Invalid tool stage accepted: {fields}")
    if validator.is_valid({**base, "tool_calls": [{**call, "Stage": 1}]}):
        raise AssertionError("An alias must not silently enable a tool stage")
    result = jsonschema.Draft202012Validator(
        agent["components"]["schemas"]["AgentEvalJob"]["properties"]["cases"]["items"]
    )
    measured = {"id": "test", "steps": 2, "elapsed_ms": 5, "status": "FAILED", "error_code": "tool_calls_mismatch",
                "tool_calls_expected": 2, "tool_calls_observed": 2, "tool_calls_matched": 1, "tool_calls_premature": 1}
    result.validate(measured)
    for invalid in (
        {"tool_calls_expected": 0, "tool_calls_matched": 0}, {"status": "ERROR", "error_code": "trial_failed"},
        {"tool_calls_observed": 0, "tool_calls_matched": 0},
        *({"tool_calls_premature": n} for n in (-1, True, 1.5, "0", None)),
    ):
        if result.is_valid({**measured, **invalid}):
            raise AssertionError(f"Invalid premature tool count accepted: {invalid}")


def verify_tool_restraint(agent, fixtures):
    """The catalog is offered even when the expected number of calls is zero."""
    validator = jsonschema.Draft202012Validator({
        "components": agent["components"], "$ref": "#/components/schemas/AgentSuiteCase",
    })
    for case in fixtures["toolRestraintCases"]:
        validator.validate(case)
    simple = fixtures["toolRestraintCases"][1]
    for invalid in fixtures["invalidToolRestraintOptions"]:
        if validator.is_valid({**simple, **invalid}):
            raise AssertionError(f"Invalid tool restraint options accepted: {invalid}")
    result = jsonschema.Draft202012Validator(
        agent["components"]["schemas"]["AgentEvalJob"]["properties"]["cases"]["items"]
    )
    measured = {"id": "test", "steps": 1, "elapsed_ms": 5, "status": "PASSED", "tool_calls_expected": 0}
    for invalid in (
        {"tool_calls_observed": 1}, {"tool_calls_matched": 1}, {"event_decision": "publish"},
        {"status": "ERROR", "error_code": "tool_configuration_invalid"},
        {"status": "FAILED", "tool_calls_observed": 1},
        {"status": "FAILED", "error_code": "tool_calls_mismatch"},
        {"status": "FAILED", "error_code": "tool_and_answer_mismatch", "tool_calls_observed": 0},
    ):
        if result.is_valid({**measured, **invalid}):
            raise AssertionError(f"Contradictory tool restraint result accepted: {invalid}")


def verify_trial_feedback(agent, fixtures):
    """Only active business campaigns may carry live conversation ratings."""
    schemas = agent["components"]["schemas"]
    validator = jsonschema.Draft202012Validator({
        "components": agent["components"], "$ref": "#/components/schemas/EvolutionCampaign",
    })
    campaign = fixtures["campaigns"][0]
    trial = campaign["trial"]
    empty = dict.fromkeys([*schemas["FeedbackReason"]["enum"], "unclassified"], 0)
    feedback = {"baseline": empty, "candidate": {**empty, "unclassified": 1, "wrong_tool": 1}}
    active = {**trial, "feedback": feedback}
    validator.validate(campaign)
    reasons = dict.fromkeys([*schemas["FeedbackReason"]["enum"], "false_positive", "false_negative", "incorrect_briefing"], 1)
    validator.validate({**campaign, "business_feedback_count": len(reasons), "business_feedback_reasons": reasons})
    arm = jsonschema.Draft202012Validator(schemas["CanaryBriefingArm"])
    counts = trial["briefings"]["baseline"]
    for fields in fixtures["validBriefingContentCounts"]:
        arm.validate({**counts, **fields})
    for key in ("content_correct", "content_incorrect"):
        if any(arm.is_valid({**counts, key: invalid}) for invalid in (None, -1, True, 0.5, "1")):
            raise AssertionError(f"Invalid {key} count accepted")
    validator.validate({**campaign, "trial": fixtures["trial"]})
    validator.validate({**campaign, "trial": active})
    invalid_feedback = [
        None, {"baseline": empty}, {"candidate": empty}, {**feedback, "other": empty},
        {**feedback, "baseline": {**empty, "false_positive": 1}},
        *({**feedback, "candidate": {k: 0 for k in empty if k != missing}} for missing in empty),
        *({**feedback, "baseline": {**empty, "unclassified": n}} for n in (-1, True, 1.5, None)),
    ]
    for invalid in (
        {**campaign, "rollout_status": "PROMOTED", "trial": active},
        {**campaign, "trial": {**fixtures["trial"], "feedback": feedback}},
        {**campaign, "trial": {**active, "business_traffic": False}},
        *({**campaign, "trial": {**trial, "feedback": value}} for value in invalid_feedback),
    ):
        if validator.is_valid(invalid):
            raise AssertionError(f"Invalid trial feedback accepted by the Agent API schema: {invalid}")


def verify_business_outcomes(agent, fixtures):
    def validator(schema):
        return jsonschema.Draft202012Validator({"components": agent["components"], "allOf": [schema]})

    suite = validator({"$ref": "#/components/schemas/AgentSuiteCase"})
    case = fixtures["stateCase"]
    suite.validate(case)
    suite.validate({**fixtures["toolStageCases"][0], "state_check": fixtures["auditStateCheck"]})
    unstaged = [{k: v for k, v in call.items() if k != "stage"} for call in case["tool_calls"]]
    if suite.is_valid({**case, "tool_calls": unstaged}) or suite.is_valid({k: v for k, v in case.items() if k != "tool_calls"}):
        raise AssertionError("A state check requires staged tool calls")
    op = agent["paths"]["/runs/{run_id}/business-outcome"]["post"]
    if op["security"] != [{"appKey": [], "appOwner": []}] or not {"204", "409"} <= op["responses"].keys():
        raise AssertionError("Business outcome requires app credentials and an idempotent receipt")
    body = validator(op["requestBody"]["content"]["application/json"]["schema"])
    if set(agent["components"]["schemas"]["BusinessOutcome"]["enum"]) != set(fixtures["businessOutcomes"]):
        raise AssertionError("Update both SDKs to support the published business outcomes")
    for value in fixtures["businessOutcomes"]:
        body.validate({"outcome": value})
    if any(body.is_valid(bad) for bad in ({}, {"outcome": "pending"}, {"outcome": "failed", "text": "private"})):
        raise AssertionError("Invalid business outcome accepted")
    campaign = fixtures["campaigns"][0]
    trial = {**campaign["trial"], "outcomes": fixtures["trialOutcomes"]}
    check = validator({"$ref": "#/components/schemas/EvolutionCampaign"})
    check.validate({**campaign, "trial": trial})
    closed = {**trial, **fixtures["trialCutoff"]}
    check.validate({**campaign, "trial": closed})
    for missing in ("business_traffic", "outcomes", "deadline"):
        if check.is_valid({**campaign, "trial": {k: v for k, v in closed.items() if k != missing}}):
            raise AssertionError(f"Enrollment cutoff without {missing}")
    for bad in ({**trial, "outcomes": {}}, {**trial, "business_traffic": False}):
        if check.is_valid({**campaign, "trial": bad}):
            raise AssertionError("Invalid outcome counts accepted")
    historical = {k: v for k, v in campaign.items() if k != "trial"}
    historical["rollout_status"] = "ROLLED_BACK"
    arm = {"passed": 1, "tokens": 300, "p95_ms": 7.5}
    pair = {"cases": 3, "trials_per_case": 3, "baseline": arm, "candidate": arm}
    change = {"ordinal": 1, "candidate_version": 2, "training": pair,
              "holdout": {"cases": 1, "trials_per_case": 3}}
    history = {"candidates": [change], "manual_rollback": True, "business_receipts": fixtures["trialOutcomes"]}
    check.validate({**historical, "history": history})
    for invalid in ({**change, "holdout": {**pair, "cases": 1}}, {**change, "prompt": "private"},
                    {**change, "training": {"cases": 1, "trials_per_case": 3}}):
        if check.is_valid({**historical, "history": {"candidates": [invalid]}}):
            raise AssertionError("Unsafe or incomplete evolution evidence accepted")


def verify_event_assessments(agent, fixtures):
    """Check the distinction between missing reports, null rates and measured zeros."""
    paths = agent["paths"]

    def validator(schema):
        return jsonschema.Draft202012Validator({"components": agent["components"], "allOf": [schema]})

    job = fixtures["eventGraded"]
    metrics = job["event_metrics"]
    detail = validator({"$ref": "#/components/schemas/AgentEvalJob"})
    for missing in metrics:
        if detail.is_valid({**job, "event_metrics": {k: v for k, v in metrics.items() if k != missing}}):
            raise AssertionError(f"Event metric {missing} must be present even when null or zero")
    for change in ({"total": 0}, {"unknown": -1}, {"errors": True}, {"pending": 0.5},
                   {"recall": 1.1}, {"miss_rate": -0.1}, {"false_positive_rate": "0"}):
        if detail.is_valid({**job, "event_metrics": {**metrics, **change}}):
            raise AssertionError("Invalid event metric accepted")
    listing = paths["/agents/{agent_id}/eval-jobs"]["get"]["responses"]["200"]
    page = validator(listing["content"]["application/json"]["schema"])
    summary = {k: v for k, v in job.items() if k not in ("cases", "event_metrics")}
    page.validate({"items": [summary]})
    for key in ("cases", "event_metrics"):
        if page.is_valid({"items": [{**summary, key: job[key]}]}):
            raise AssertionError("A list must omit evaluation details")
    review = paths["/runs/{run_id}/briefing-review"]["post"]
    body = validator(review["requestBody"]["content"]["application/json"]["schema"])
    if not {"400", "409"}.issubset(review["responses"]) or any(body.is_valid(value) for value in (
        {}, {"expected_decision": None}, {"expected_decision": "false_positive"},
        {"expected_decision": "publish", "reason": "incorrect_answer"},
        {"content_verdict": "correct"}, *fixtures["invalidBriefingReviews"],
    )):
        raise AssertionError("Invalid briefing review contract")
    feedback = paths["/runs/{run_id}/feedback"]["post"]
    body = validator(feedback["requestBody"]["content"]["application/json"]["schema"])
    if any(body.is_valid({"rating": "negative", "reason": r}) for r in ("false_positive", "false_negative", "incorrect_briefing")):
        raise AssertionError("Briefing classifications cannot be submitted as ordinary feedback")


def verify_schema_grading(agent, fixtures):
    """Check both encoded answers and their decoded, restricted schema objects."""
    components = agent["components"]
    schema = jsonschema.Draft202012Validator({
        "components": components, "$ref": "#/components/schemas/AgentSuiteSchemaObject",
    })
    cases = fixtures["schemaAssessments"][0]["body"]["cases"]
    for case in cases:
        for check in [case, *case.get("turn_checks", [])]:
            if check.get("grader") == "json_schema":
                schema.validate(json.loads(check["answer"]))
    rows = fixtures["schemaGraded"]["cases"]
    if [(item["id"], item.get("grader") == "json_schema") for item in cases] != [
        (row["id"], "json_schema_matched" in row) for row in rows
    ]:
        raise AssertionError("Unexpected final schema verdict coverage")
    result = jsonschema.Draft202012Validator(
        components["schemas"]["AgentEvalJob"]["properties"]["cases"]["items"]
    )
    for verdict in fixtures["validCaseVerdicts"]:
        result.validate({"id": "test", "steps": 4, "elapsed_ms": 100, **verdict})
    for status, value in (("PASSED", False), ("ERROR", True), ("FAILED", None), ("FAILED", 1)):
        if result.is_valid({**rows[-1], "status": status, "json_schema_matched": value}):
            raise AssertionError("Invalid final schema verdict accepted")


def verify_call_delivery(agent, gateway, fixture):
    paths = agent["paths"]
    preview = paths["/call-handoffs/preview"]["post"]
    confirm = paths["/call-handoffs/confirm"]["post"]
    read = paths["/runs/{run_id}/call-handoff"]["get"]
    download = paths["/sessions/{session_id}/artifacts/{artifact_id}/download"]["get"]
    media = gateway["paths"]["/v1/realtime/calls/{call_id}/media"]["get"]
    if any(op.get("security") != [{"bearer": []}] for op in (preview, confirm, read, download)):
        raise AssertionError("Only personal clients can authorize handoffs and downloads")

    def validator(content):
        schema = content["content"]["application/json"]["schema"]
        return jsonschema.Draft202012Validator({"components": agent["components"], "allOf": [schema]},
                                              format_checker=jsonschema.FormatChecker())

    spec = fixture["preview"]
    review = {**spec, **fixture["review"]}
    decision = {**spec, "expected_action_hash": review["action_hash"]}
    admitted = {**review, **fixture["admitted"]}
    validator(preview["requestBody"]).validate(spec)
    validator(preview["responses"]["200"]).validate(review)
    validator(confirm["requestBody"]).validate(decision)
    validator(confirm["responses"]["202"]).validate(admitted)
    validator(read["responses"]["200"]).validate({**admitted, **fixture["completed"]})
    for op, value in ((preview, decision), (preview, {**spec, "actor_id": "other"}), (confirm, spec),
                      (confirm, {**decision, "expected_action_hash": "bad"}), (confirm, {**decision, "run_id": "x"})):
        if validator(op["requestBody"]).is_valid(value):
            raise AssertionError("Call handoffs must separate the task from its approval")
    for op in (download, media):
        headers = op["responses"]["200"]["headers"]
        if headers["X-Lamp-Artifact-SHA256"]["schema"]["pattern"] != "^[a-f0-9]{64}$" or "Content-Disposition" not in headers:
            raise AssertionError("Downloads need a verified digest and file name")
    if download["responses"]["200"]["headers"]["Content-Length"]["schema"]["maximum"] != 128 << 20:
        raise AssertionError("Update both SDK download limits")
    if not any(p.get("name") == "event_seq" and p["schema"]["minimum"] == 1 for p in media["parameters"]):
        raise AssertionError("An explicit call download must identify the selected event")


def verify_inbox_and_evidence(agent, fixtures):
    """Only the owner can act on a proposal or attach a source; business apps may read scoped memory evidence."""
    paths = agent["paths"]
    owner_only = {"/inbox", "/inbox/metrics", "/inbox/{item_id}/approve", "/inbox/{item_id}/dismiss"}
    for path in owner_only:
        for operation in paths[path].values():
            if operation.get("security") != [{"bearer": []}]:
                raise AssertionError(f"Expected owner authentication on {path}")
    if paths["/memory/evidence"]["post"].get("security") != [{"bearer": []}]:
        raise AssertionError("Expected owner authentication on POST /memory/evidence")
    app_readable = [{"bearer": []}, {"appServiceBearer": []}, {"appKey": [], "appOwner": []}]
    for path in ("/memory/evidence", "/memory/{memory_id}/evidence"):
        if paths[path]["get"].get("security") != app_readable:
            raise AssertionError(f"Expected owner or app authentication on GET {path}")
    shared = owner_only | {"/memory/evidence", "/memory/{memory_id}/evidence"}

    def body(operation):
        schema = operation["requestBody"]["content"]["application/json"]["schema"]
        return jsonschema.Draft202012Validator({"components": agent["components"], "allOf": [schema]})

    approve = paths["/inbox/{item_id}/approve"]["post"]
    expected = {"expected_action_hash": fixtures["inbox"]["items"][0]["action_hash"]}
    approval = body(approve)
    invalid = ({}, {"expected_action_hash": "bad"}, {**expected, "foreground_prompt": "edit"})
    if ("409" not in approve["responses"] or
            not any(p.get("required") and p["name"] == "Idempotency-Key" for p in approve["parameters"]) or
            any(approval.is_valid(v) for v in invalid)):
        raise AssertionError("Approval requires a key and the exact reviewed hash")

    evidence = body(paths["/memory/evidence"]["post"])
    required = {"document_page": "page_number", "image_region": "bbox_json",
                "audio_video_span": "start_ms", "artifact_chunk": "content_sha256"}
    for anchor in fixtures["evidencePage"]["items"]:
        request = {k: v for k, v in anchor.items() if k not in ("evidence_id", "created_at")}
        evidence.validate(request)
        field = required[anchor["modality"]]
        del request[field]
        if evidence.is_valid(request):
            raise AssertionError(f"Missing evidence field accepted: {field}")
    return shared


def verify_inbox_metrics(agent, gateway, fixtures):
    """Both public URLs expose the same owner-only, read-only cohort."""
    if "proactive_inbox_metrics" not in gateway["components"]["schemas"]["Capabilities"]["properties"]["available"]["description"]:
        raise AssertionError("Missing personal inbox metrics capability")
    for doc, path, prefix in ((agent, "/inbox/metrics", ""), (gateway, "/v1/inbox/metrics", "./agent-api.yaml")):
        item = doc["paths"][path]
        op = item["get"]
        schema = op["responses"]["200"]["content"]["application/json"]["schema"]
        if (set(item) != {"get"} or op.get("security") != [{"bearer": []}] or op.get("parameters")
                or "requestBody" in op or schema != {"$ref": prefix + "#/components/schemas/InboxMetrics"}):
            raise AssertionError(f"Unexpected owner metrics contract at {path}")
    validator = jsonschema.Draft202012Validator(
        {"components": agent["components"], "$ref": "#/components/schemas/InboxMetrics"},
        format_checker=jsonschema.FormatChecker(),
    )
    row, empty = fixtures["inboxMetrics"], fixtures["emptyInboxMetrics"]
    validator.validate(row)
    validator.validate(empty)
    for delta in fixtures["inboxMetricsSamples"]:
        validator.validate({**empty, **delta})
    invalid = [{k: v for k, v in row.items() if k != key} for key in row]
    invalid.extend({**row, **delta} for delta in (
        {"miss_rate": 0.1}, {"as_of": "yesterday"}, {"verified_rate": 1.1}, {"queued": -1}, {"conflicts": 1.5},
        {"verified_rate": None}, {"adoption_rate": None}, {"failed": True},
    ))
    invalid.extend([{**empty, "adoption_rate": 0}, {**empty, "verified_rate": 0}])
    if any(validator.is_valid(item) for item in invalid):
        raise AssertionError("Malformed or incomplete inbox metrics accepted")


def verify_calendar_prep(agent, fixture):
    """Check both control routes and every public calendar execution outcome."""
    paths = agent["paths"]
    create, replace = paths["/triggers"]["post"], paths["/triggers/{trigger_id}"]["put"]

    def validator(schema):
        return jsonschema.Draft202012Validator({"components": agent["components"], "allOf": [schema]},
                                                format_checker=jsonschema.FormatChecker())

    def response(op, status):
        return validator(op["responses"][status]["content"]["application/json"]["schema"])

    spec, pending = fixture["spec"], fixture["pending"]
    snap, draft = spec["snapshot"], pending["draft_payload"]
    body = create["requestBody"]["content"]["application/json"]
    if (body["examples"]["calendarPrep"]["value"] != spec
            or validator(body["x-developer-managed-schema"]).is_valid(spec)):
        raise AssertionError("Calendar preparation is a personal subscription")
    for op, code, revision in ((create, "201", 1), (replace, "200", 2)):
        request = validator(op["requestBody"]["content"]["application/json"]["schema"])
        request.validate(spec)
        response(op, code).validate({**spec, **fixture["metadata"], "revision": revision})
        for bad in ({"kind": "EVENT_STREAM"}, {"pause_reason": "CONNECTION_UNAVAILABLE"},
                    {"snapshot": {"kind": snap["kind"], "connection_id": snap["connection_id"]}},
                    {"snapshot": {**snap, "prep_connection_id": "bad"}},
                    {"snapshot": {**snap, "kind": "google_calendar_next_24h"}},
                    {"snapshot": {**snap, "kind": "gmail_unread_counts"}}, {"snapshot": {**snap, "url": "custom"}}):
            if request.is_valid({**spec, **bad}):
                raise AssertionError(f"Invalid calendar schedule accepted: {bad}")

    trigger = response(paths["/triggers/{trigger_id}"]["get"], "200")
    paused = {**spec, **fixture["metadata"], "revision": 2, "pause_reason": "CONNECTION_UNAVAILABLE"}
    next_fire = paused.pop("next_fire_at")
    trigger.validate(paused)
    for bad in ({"status": "CANCELED"}, {"next_fire_at": next_fire}, {"pause_reason": "OTHER"}):
        if trigger.is_valid({**paused, **bad}):
            raise AssertionError("Inconsistent paused subscription accepted")

    page = response(paths["/inbox"]["get"], "200")
    page.validate({"items": [pending]})
    approval = response(paths["/inbox/{item_id}/approve"]["post"], "202")
    run = fixture["execution_run_id"]
    approved = {**pending, "status": "APPROVED", "approval_run_id": run}
    if agent["components"]["schemas"]["CalendarPrepStatus"]["enum"] != fixture["statuses"]:
        raise AssertionError("Check both SDKs for new calendar preparation outcomes")
    for status in fixture["statuses"]:
        item = {**approved, "execution_status": status}
        page.validate({"items": [item]})
        approval.validate({"session_id": pending["session_id"], "item": item, "execution_run_id": run})
    for item in (approved, {**approved, "execution_status": "DONE"}, {**pending, "execution_status": "VERIFIED"},
                 {**pending, "source_run_id": ""}, {**pending, "target_connector": "gmail"},
                 {**pending, "draft_payload": {**draft, "shift_minutes": 14}},
                 {**pending, "draft_payload": {**draft, "instance": "private"}}):
        if page.is_valid({"items": [item]}):
            raise AssertionError("Invalid calendar inbox record accepted")


def verify_contracts():
    fixtures = json.loads((SDK / "contracts.json").read_text(encoding="utf8"))
    docs = {name: yaml.safe_load((SCHEMAS / name).read_text(encoding="utf8"))
            for name in ("agent-api.yaml", "gateway.yaml", "bff.yaml")}
    origin = "https://sdk.test.invalid/"
    registry = Registry().with_resources(
        (origin + name, DRAFT202012.create_resource(doc)) for name, doc in docs.items()
    )
    agent = docs["agent-api.yaml"]
    verify_agent_paths(registry, origin, docs)
    verify_case_effort(agent, fixtures["graded"]["cases"][0])
    verify_case_continuation(agent, fixtures["graded"]["cases"][0])
    verify_tool_restraint(agent, fixtures)
    verify_tool_stages(agent, fixtures)
    verify_trial_feedback(agent, fixtures)
    verify_business_outcomes(agent, fixtures)
    verify_event_assessments(agent, fixtures)
    verify_schema_grading(agent, fixtures)
    statuses = docs["gateway.yaml"]["components"]["schemas"]["Run"]["properties"]["status"]["enum"]
    if sorted(statuses) != sorted(fixtures["eventRunStatuses"]):
        raise AssertionError("Update both SDKs to handle the published event run statuses")
    states = agent["components"]["schemas"]["BusinessEventStatus"]["properties"]["review_state"]["enum"]
    if sorted(states) != sorted(fixtures["eventReviewStates"]):
        raise AssertionError("Update both SDKs to handle the published batch review states")
    shared = {"/memory/items", "/triggers", "/triggers/{trigger_id}", "/triggers/{trigger_id}/events"}
    correction = "/memory/items/{memory_id}/correct"
    uses = "/memory/items/{memory_id}/uses"
    shared.update({correction, uses, "/memory/items/{memory_id}"})
    if agent["paths"][uses]["get"].get("security") != [{"bearer": []}]:
        raise AssertionError("Only the personal owner can inspect memory use")
    if agent["paths"][correction]["post"].get("security") != [{"bearer": []}]:
        raise AssertionError("Only the personal owner can correct a memory")
    shared.update(verify_inbox_and_evidence(agent, fixtures))
    verify_inbox_metrics(agent, docs["gateway.yaml"], fixtures)
    verify_calendar_prep(agent, fixtures["calendarPrep"])
    verify_call_delivery(agent, docs["gateway.yaml"], fixtures["callTask"])
    for path in shared:
        ref = docs["bff.yaml"]["paths"][path]["$ref"]
        if registry.resolver(origin + "bff.yaml").lookup(ref).contents != agent["paths"][path]:
            raise AssertionError(f"BFF and Gateway contracts differ for {path}")
    cases = (fixtures["requests"] + fixtures["businessEvents"] + fixtures["eventAssessments"]
             + fixtures["batchLookups"] + fixtures["eventReviewLookups"] + fixtures["schemaAssessments"])
    for case in cases:
        name = "gateway.yaml" if case["path"].startswith("/v1/") else "agent-api.yaml"
        doc = docs[name]
        op = doc["paths"][case["path"]][case.get("method", "POST").lower()]

        def dereference(entry, source=origin + name):
            if "$ref" not in entry:
                return entry
            return registry.resolver(source).lookup(entry["$ref"]).contents

        def validate(schema, value, source=origin + name, components=doc["components"]):
            validator = jsonschema.Draft202012Validator(
                {"$id": source, "components": components, "allOf": [schema]},
                registry=registry, format_checker=jsonschema.FormatChecker(),
            )
            validator.validate(value)

        body = dereference(op.get("requestBody", {}))
        if "body" in case:
            validate(body["content"]["application/json"]["schema"], case["body"])
            if case["path"] in ("/triggers", "/triggers/{trigger_id}/events"):
                validate(body["content"]["application/json"]["x-developer-managed-schema"], case["body"])
        elif body.get("required"):
            raise AssertionError(f"{case['path']} is missing its required body")
        query = dict(parse_qsl(case.get("query", "").removeprefix("?"), strict_parsing=True))
        for param in map(dereference, op.get("parameters", [])):
            if param["name"] == "If-Match" and ("if_match" in case or param.get("required")):
                validate(param["schema"], case["if_match"])
            if param["name"] == "Idempotency-Key" and ("key" in case or param.get("required")):
                validate(param["schema"], case["key"])
            if param["in"] == "query" and (param["name"] in query or param.get("required")):
                value = query.pop(param["name"])
                if param["schema"].get("type") in ("boolean", "integer"):
                    value = json.loads(value)
                validate(param["schema"], value)
        if query:
            raise AssertionError(f"Undocumented query parameters for {case['path']}: {list(query)}")
        if "status" in case and str(case["status"]) not in op["responses"]:
            raise AssertionError(f"Undocumented response status for {case['path']}")
        if "response" in case:
            values = dict(fixtures, eventPage=[fixtures["eventTrigger"]],
                          trial={**fixtures["campaign"], "rollout_status": "CANARY_ACTIVE", "trial": fixtures["trial"]})
            success = next(v for code, v in op["responses"].items() if str(code).startswith("2"))
            schema = dereference(success)["content"]["application/json"]["schema"]
            validate(schema, values[case["response"]])
    print(f"Checked {len(cases)} SDK wire cases, {len(agent['paths'])} Agent API paths "
          "and BFF inbox, memory and trigger routes.", flush=True)


class Model(http.server.BaseHTTPRequestHandler):
    """Only inference is simulated. Admission, decisions, streaming and recovery use real HTTP."""

    def log_message(self, *_):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        last = request["messages"][-1]
        delta, finish = {"content": "Done"}, "stop"
        if last["role"] == "user" and last["content"] in ("question", "approval"):
            ask = last["content"] == "question"
            args = {"question": "Pick one", "allow_freeform": False, "allow_multiple": False,
                    "options": [{"id": "one", "label": "One"}]} if ask else {
                        "title": "Draft", "kind": "markdown", "content": "Before editing"}
            fn = {"name": "ask_user" if ask else "canvas_create", "arguments": json.dumps(args)}
            delta = {"tool_calls": [{"index": 0, "id": "pick" if ask else "draft", "type": "function", "function": fn}]}
            finish = "tool_calls"
        elif last["role"] == "tool" and last["tool_call_id"] == "pick":
            if json.loads(last["content"]).get("option_ids") != ["one"]:
                self.send_error(422)
                return
        part = {"choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        data = f"data: {json.dumps(part)}\n\ndata: [DONE]\n\n".encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class Receiver(http.server.BaseHTTPRequestHandler):
    """A real outbox receiver. Reject the first delivery to exercise a Gateway retry."""

    def log_message(self, *_):
        pass

    def do_POST(self):
        if self.path != "/callback" or self.headers.get("Authorization") or self.headers.get("X-Lamp-App-Key"):
            self.send_error(400)
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        run = json.loads(body)["run_id"]
        deliveries = self.server.events.setdefault(run, [])
        deliveries.append({"body": base64.b64encode(body).decode("ascii"),
                           "event_id": self.headers["X-Lamp-Event-ID"], "signature": self.headers["X-Lamp-Signature-256"]})
        self.send_response(503 if len(deliveries) == 1 else 204)
        self.end_headers()

    def do_GET(self):
        data = json.dumps(self.server.events.get(self.path[1:], [])).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@contextlib.contextmanager
def gateway(tmp: Path, executable: Path, *, canvas_read: bool = False):
    with (http.server.ThreadingHTTPServer(("127.0.0.1", 0), Model) as model,
          http.server.HTTPServer(("127.0.0.1", 0), Receiver) as hooks):
        thread = threading.Thread(target=model.serve_forever, daemon=True)
        thread.start()
        hooks.events = {}
        delivery = threading.Thread(target=hooks.serve_forever, daemon=True)
        delivery.start()
        try:
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                address = f"127.0.0.1:{probe.getsockname()[1]}"
            url = f"http://{address}"
            config = yaml.safe_load((ROOT / "deploy/configs/lamp.loopback.yaml").read_text(encoding="utf8"))
            config.update(listen=address, interop_public_origin=url, requires_approval=["canvas_create"])
            receiver = f"http://127.0.0.1:{hooks.server_port}"
            config["tenant_apps"] = [{"id": "sdk-shop", "name": "SDK Shop", "api_key_env": "SDK_APP_KEY",
                                      "allowed_agent_ids": ["dot-default"], "webhook_url": receiver + "/callback",
                                      "webhook_signing_secret_env": "SDK_WEBHOOK_KEY"}]
            config["profiles"]["primary"]["tool_names"] = ["canvas_create"]
            if canvas_read:
                config["profiles"]["primary"]["tool_names"].append("canvas_read")
            providers = config["providers"]
            providers["endpoints"]["sdk"] = {
                "protocol": "openai-chat", "model": "local-chat", "timeout": "10s", "max_concurrency": 4,
                "base_url": f"http://127.0.0.1:{model.server_port}/v1",
            }
            for role in ("dot.chat", "dot.economy", "subagent.worker"):
                providers["routes"][role] = ["sdk"]
            (tmp / "sdk.yaml").write_text(yaml.safe_dump(config), encoding="utf8")
            env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "SDK_", "OTEL_"))}
            fixture = {"SDK_APP_KEY": secrets.token_urlsafe(32), "SDK_WEBHOOK_KEY": secrets.token_urlsafe(32),
                       "SDK_RECEIVER": receiver}
            env.update(fixture)
            env["NO_PROXY"] = env["no_proxy"] = "localhost,127.0.0.1"
            server = subprocess.Popen([str(executable), "--config", "sdk.yaml", "--roles=all"],
                                      cwd=tmp, env=env)
            try:
                for _ in range(200):
                    if server.poll() is not None:
                        raise RuntimeError("lampd exited during startup")
                    try:
                        with urlopen(url + "/healthz", timeout=1):
                            break
                    except OSError:
                        time.sleep(0.05)
                else:
                    raise TimeoutError("lampd did not become ready")
                yield url, fixture
            finally:
                if server.poll() is None:
                    server.terminate()
                    try:
                        server.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        server.kill()
                        server.wait()
        finally:
            model.shutdown()
            thread.join()
            hooks.shutdown()
            delivery.join()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lampd", type=Path, help="existing local binary, defaults to a fresh Go build")
    args = parser.parse_args()
    verify_contracts()
    with tempfile.TemporaryDirectory(prefix="lampos-sdk-") as work:
        tmp = Path(work)
        binary = args.lampd
        if not binary:
            binary = tmp / ("lampd.exe" if os.name == "nt" else "lampd")
            subprocess.run(["go", "build", "-o", str(binary), "./cmd/lampd"], cwd=ROOT, check=True)
        with gateway(tmp, binary.resolve()) as (url, fixture):
            env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "SDK_"))}
            env.update(fixture, LAMP_SDK_GATEWAY=url, NO_PROXY="localhost,127.0.0.1", no_proxy="localhost,127.0.0.1")
            subprocess.run(["node", "call_fixture.mjs"], cwd=SDK, env=env, check=True, timeout=35)
            env["LAMP_SDK_CALL_FIXTURE"] = "1"
            subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
                           cwd=SDK / "python", env=env, check=True, timeout=90)
            subprocess.run([shutil.which("npm.cmd" if os.name == "nt" else "npm"), "test"],
                           cwd=SDK / "typescript", env=env, check=True, timeout=120)


if __name__ == "__main__":
    main()
