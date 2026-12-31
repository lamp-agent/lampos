"""Read two completed LampOS creator jobs and compare paired grades without exposing case data."""

import json
import math
import os
import re
import sys
import urllib.request
from http.client import HTTPException
from pathlib import Path
from typing import get_args
from urllib.parse import urlsplit

if __name__ == "__main__":
    sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk/python"))

from lampos_sdk import (
    EvalCaseResult,
    EvalContinuationMode,
    EvalEventDecision,
    EvalJob,
    EvalReasoningEffort,
    LamposClient,
    LamposError,
    compare_event_metrics,
)

USAGE = "Usage: python examples/business-sdk/compare_revisions.py AGENT_ID BASELINE_JOB_ID CANDIDATE_JOB_ID"
JOB_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
METERS = ("input_tokens", "cached_tokens", "output_tokens", "cost_micros")
REPLAY_COUNTERS = ("tool_calls_expected", "tool_calls_observed", "tool_calls_matched")
EFFORTS = get_args(EvalReasoningEffort)
CONTINUATION_MODES = get_args(EvalContinuationMode)
EVENT_DECISIONS = get_args(EvalEventDecision)


class Incomparable(ValueError):
    """Only static, safe explanations may be shown by the CLI."""


def count(value: object) -> bool:
    return type(value) is int and 0 <= value <= 2**63 - 1


def valid_turns(value: object) -> bool:
    return (isinstance(value, list) and len(value) <= 3 and
            all(type(turn) is int and 1 <= turn <= 3 for turn in value) and value == sorted(set(value)))


def index_cases(job: EvalJob, agent: str) -> dict[str, EvalCaseResult]:
    if job.get("agent_id") != agent:
        raise Incomparable("Job belongs to a different Agent.")
    if any(not count(job.get(key)) for key in (
        "agent_version", "suite_version", "total", "completed", "passed", "failed", "errors",
    )):
        raise Incomparable("Invalid job counters or versions.")
    digest = job.get("suite_sha256")
    if (not job["agent_version"] or not job["suite_version"] or not isinstance(digest, str)
            or not re.fullmatch("[a-f0-9]{64}", digest)):
        raise Incomparable("Missing or invalid Agent or suite revision.")
    rows = job.get("cases")
    if (job.get("status") != "COMPLETED" or job.get("failure_code") or job["errors"]
            or not 1 <= job["total"] <= 32 or job["completed"] != job["total"]
            or not isinstance(rows, list) or len(rows) != job["total"]):
        raise Incomparable("Both jobs must have complete results and no execution errors.")

    indexed = {}
    for row in rows:
        if not isinstance(row, dict):
            raise Incomparable("Invalid case result.")
        key = row.get("id")
        if not isinstance(key, str) or not re.fullmatch("[A-Za-z0-9._-]{1,64}", key) or key in indexed:
            raise Incomparable("Missing, invalid or duplicate case ID.")
        # FAILED can carry a diagnostic such as answer_mismatch. Only ERROR
        # means the trial itself could not be graded.
        if row.get("status") not in ("PASSED", "FAILED") or (row["status"] == "PASSED" and row.get("error_code")):
            raise Incomparable("Each case must have a final grade without execution errors.")
        if "json_schema_matched" in row and (
                type(row["json_schema_matched"]) is not bool
                or (row["status"] == "PASSED" and not row["json_schema_matched"])):
            raise Incomparable("Invalid final JSON Schema verdict.")
        model = row.get("model")
        if not isinstance(model, str) or not model.strip() or "[redacted]" in model.lower():
            raise Incomparable("A comparable model identifier is required for every case.")
        if "reasoning_effort" in row and row["reasoning_effort"] not in EFFORTS:
            raise Incomparable("Invalid reasoning effort in a case result.")
        if "continuation_mode" in row and (
                row["continuation_mode"] not in CONTINUATION_MODES or "tool_calls_expected" not in row):
            raise Incomparable("Invalid continuation mode or missing tool call expectation.")
        if "replayed_batches" in row and (
                "continuation_mode" not in row or not count(row["replayed_batches"])
                or (row["continuation_mode"] == "disabled" and row["replayed_batches"] != 0)):
            raise Incomparable("Invalid replayed batch measurement.")
        elapsed = row.get("elapsed_ms")
        if (not count(row.get("steps")) or type(elapsed) not in (int, float)
                or not 0 <= elapsed <= 2**63 - 1 or not math.isfinite(elapsed)):
            raise Incomparable("Missing or invalid step count or latency.")
        if any(row.get(k) is not None and not count(row[k]) for k in METERS):
            raise Incomparable("Invalid token or cost measurement.")
        if (row.get("cached_tokens") is not None and row.get("input_tokens") is not None
                and row["cached_tokens"] > row["input_tokens"]):
            raise Incomparable("Cached tokens exceed input tokens.")
        checked, failed = row.get("checked_turns", []), row.get("failed_turns", [])
        if (not valid_turns(checked) or not valid_turns(failed) or not set(failed).issubset(checked)
                or (failed and row["status"] == "PASSED")
                or (not failed and row.get("error_code") == "turn_checks_mismatch")):
            raise Incomparable("Inconsistent intermediate turn grades.")
        if "event_decision" in row:
            if (row["event_decision"] not in EVENT_DECISIONS or "checked_turns" in row or "failed_turns" in row
                    or any(k in row for k in REPLAY_COUNTERS)):
                raise Incomparable("Invalid event decision or incompatible case observations.")
        elif row.get("error_code") == "event_decision_mismatch" and not (
                isinstance(job.get("event_metrics"), dict) and job["event_metrics"].get("unknown")):
            raise Incomparable("Missing event decision for a mismatched case.")
        tool_mismatch = row.get("error_code") in ("tool_calls_mismatch", "tool_and_answer_mismatch")
        if tool_mismatch or "tool_calls_premature" in row or any(k in row for k in REPLAY_COUNTERS):
            # Explicit zero grades restraint. Only the two measurement
            # counters can omit zero once an expectation is present.
            expected = row.get("tool_calls_expected", -1)
            observed, matched = row.get("tool_calls_observed", 0), row.get("tool_calls_matched", 0)
            if (not all(count(n) for n in (expected, observed, matched)) or expected > 8
                    or matched > min(expected, observed)
                    or (expected == 0 and tool_mismatch != (observed != 0))
                    or (row["status"] == "PASSED" and not expected == observed == matched)):
                raise Incomparable("Inconsistent tool replay counters.")
            if "tool_calls_premature" in row:
                early = row["tool_calls_premature"]
                if (not expected or not count(early) or early > observed - matched
                        or tool_mismatch != (observed != expected or matched != expected)):
                    raise Incomparable("Inconsistent staged tool replay counters.")
        outcome_error = row.get("error_code") == "business_outcome_mismatch"
        if outcome_error or "state_matched" in row or "effects_matched" in row:
            state, effects = row.get("state_matched"), row.get("effects_matched")
            if (type(state) is not bool or type(effects) is not bool or "tool_calls_premature" not in row
                    or outcome_error != (not tool_mismatch and not (state and effects))):
                raise Incomparable("Inconsistent business outcome verdicts.")
        indexed[key] = row
    passed = sum(row["status"] == "PASSED" for row in rows)
    if (job["passed"], job["failed"]) != (passed, len(rows) - passed):
        raise Incomparable("Reported totals disagree with individual grades.")
    return indexed


def summarize(job: EvalJob) -> dict:
    rows = job["cases"]
    passed = job["passed"]
    # Nearest rank, without interpolating a latency that never occurred.
    elapsed = sorted(row["elapsed_ms"] for row in rows)
    totals: dict = {k: sum(row[k] for row in rows) if all(row.get(k) is not None for row in rows) else None for k in METERS}
    schemas = [row["json_schema_matched"] for row in rows if "json_schema_matched" in row]
    if schemas:
        totals["json_schema_checked"] = len(schemas)
        totals["json_schema_matched"] = sum(schemas)
    events = [row for row in rows if "event_decision" in row]
    if events:
        totals["event_decisions"] = {
            "publish": sum(row["event_decision"] == "publish" for row in events),
            "suppress": sum(row["event_decision"] == "suppress" for row in events),
            "mismatched": sum(row.get("error_code") == "event_decision_mismatch" for row in events),
        }
    fixtures = [row for row in rows if "tool_calls_expected" in row]
    if fixtures:
        totals.update({k: sum(row.get(k, 0) for row in fixtures) for k in REPLAY_COUNTERS})
        early = [row["tool_calls_premature"] for row in fixtures if "tool_calls_premature" in row]
        if early:
            totals["tool_calls_premature"] = sum(early)
        # A missing observation is unknown even when the configured mode is disabled.
        totals["replayed_batches"] = (sum(row["replayed_batches"] for row in fixtures)
                                      if all("replayed_batches" in row for row in fixtures) else None)
    if any(row.get("checked_turns") for row in rows):
        totals["checked_turn_count"] = sum(len(row.get("checked_turns", [])) for row in rows)
        totals["failed_turn_count"] = sum(len(row.get("failed_turns", [])) for row in rows)
    cost = totals["cost_micros"]
    return {
        "agent_version": job["agent_version"],
        "passed": passed,
        "failed": job["failed"],
        "pass_rate": passed / len(rows),
        "p95_ms": elapsed[(95 * len(rows) - 1) // 100],
        "total_steps": sum(row["steps"] for row in rows),
        **totals,
        "cost_per_success_micros": cost / passed if passed and cost is not None else None,
    }


def compare(agent: str, baseline: EvalJob, candidate: EvalJob) -> dict:
    before, after = index_cases(baseline, agent), index_cases(candidate, agent)
    if baseline["agent_version"] == candidate["agent_version"] or baseline["job_id"] == candidate["job_id"]:
        raise Incomparable("Select jobs from different Agent versions.")
    if any(baseline[k] != candidate[k] for k in ("suite_version", "suite_sha256")):
        raise Incomparable("Suite versions and digests must match.")
    if before.keys() != after.keys():
        raise Incomparable("The sets of graded cases differ.")
    if any(row["model"] != after[key]["model"] for key, row in before.items()):
        raise Incomparable("Reported model identifiers differ for a paired case.")
    if any(row.get("reasoning_effort") != after[key].get("reasoning_effort") for key, row in before.items()):
        raise Incomparable("Reasoning effort differs or was reported for only one version of a paired case.")
    # Older Gateways and default routing may omit effort on both sides.
    # This does not establish that both models received the same setting.
    unreported = sum("reasoning_effort" not in row for row in before.values())
    if any(row.get("tool_calls_expected") != after[key].get("tool_calls_expected") for key, row in before.items()):
        raise Incomparable("Tool replay expectations differ for a paired case.")
    # The Gateway checks stages against the pinned suite. Compare only its
    # measured case IDs, without fetching prompts or fixture arguments.
    staged = {key for key, row in before.items() if "tool_calls_premature" in row}
    if staged != {key for key, row in after.items() if "tool_calls_premature" in row}:
        raise Incomparable("Staged tool coverage differs for a paired case.")
    if any(row.get("continuation_mode") != after[key].get("continuation_mode") for key, row in before.items()):
        raise Incomparable("Continuation mode differs or was reported for only one version of a paired case.")
    outcomes = {key for key, row in before.items() if "state_matched" in row}
    if outcomes != {key for key, row in after.items() if "state_matched" in row}:
        raise Incomparable("Business outcome coverage differs for a paired case.")
    if any(row.get("checked_turns", []) != after[key].get("checked_turns", []) for key, row in before.items()):
        raise Incomparable("Intermediate turn coverage differs for a paired case.")
    schemas = {key for key, row in before.items() if "json_schema_matched" in row}
    if schemas != {key for key, row in after.items() if "json_schema_matched" in row}:
        raise Incomparable("Final JSON Schema coverage differs for a paired case.")
    try:
        metrics = compare_event_metrics(baseline, candidate)
    except ValueError:
        raise Incomparable("Inconsistent event metrics for the paired jobs.") from None
    # The server cannot identify which retained action was contradictory.
    # Do not derive transitions, mismatches or successes from ambiguous rows.
    unknown = any(m is not None and m["unknown"] for m in (metrics["baseline"], metrics["candidate"]))
    events = {key for key, row in before.items() if "event_decision" in row}
    if not unknown and events != {key for key, row in after.items() if "event_decision" in row}:
        raise Incomparable("Event decision coverage differs for a paired case.")
    fixed = sum(row["status"] == "FAILED" and after[key]["status"] == "PASSED" for key, row in before.items())
    regressed = sum(row["status"] == "PASSED" and after[key]["status"] == "FAILED" for key, row in before.items())
    report = {
        "suite_version": baseline["suite_version"],
        "suite_sha256": baseline["suite_sha256"],
        "total": len(before),
        "fixed": fixed,
        "regressed": regressed,
        "unchanged": len(before) - fixed - regressed,
        "reasoning_effort": {"matched_pairs": len(before) - unreported, "unreported_pairs": unreported},
        "baseline": summarize(baseline),
        "candidate": summarize(candidate),
        "interpretation": "One observed grade per case per version. Descriptive only. No statistical or rollout verdict.",
    }
    if unreported:
        report["interpretation"] += " Matching reasoning effort is unverified for pairs missing both settings."
    if schemas:
        old = {key for key in schemas if before[key]["json_schema_matched"]}
        new = {key for key in schemas if after[key]["json_schema_matched"]}
        report["json_schema"] = {
            "total": len(schemas), "fixed": len(new - old), "regressed": len(old - new),
            "unchanged": len(schemas) - len(old ^ new),
        }
    if "event_metrics" in baseline or "event_metrics" in candidate:
        report["event_metrics"] = metrics
        if metrics["status"] == "unreported":
            report["interpretation"] += " One job omitted event metrics. Event rate changes are unavailable."
        elif unknown:
            report["interpretation"] += (" Unknown decisions are excluded from rates. Rate changes and action "
                                         "transitions are withheld. Overall grades still include those cases.")
            for side in ("baseline", "candidate"):
                report[side].pop("event_decisions", None)
    if events and not unknown:
        # A changed decision is directional. The grade can also depend on the published text.
        changed = [key for key in events if before[key]["event_decision"] != after[key]["event_decision"]]
        silenced = sum(after[key]["event_decision"] == "suppress" for key in changed)
        report["event_decisions"] = {
            "total": len(events), "publish_to_suppress": silenced,
            "suppress_to_publish": len(changed) - silenced, "unchanged": len(events) - len(changed),
        }
    fixtures = [row for row in before.values() if "tool_calls_expected" in row]
    if fixtures:
        matched = sum("continuation_mode" in row for row in fixtures)
        report["continuation_mode"] = {"matched_pairs": matched, "unreported_pairs": len(fixtures) - matched}
        if matched < len(fixtures):
            report["interpretation"] += " Missing continuation modes remain unverified."
        report["interpretation"] += " Batch counts describe request reconstruction only. Model use is unknown."
    if staged:
        old = {key for key in staged if before[key]["tool_calls_premature"]}
        new = {key for key in staged if after[key]["tool_calls_premature"]}
        report["staged_tool_calls"] = {
            "total": len(staged), "fixed": len(old - new), "regressed": len(new - old),
            "unchanged": len(staged) - len(old ^ new),
        }
    if outcomes:
        # A correct final state can still come with duplicate notifications.
        for field, name in (("state_matched", "business_state"), ("effects_matched", "business_effects")):
            old = {key for key in outcomes if before[key][field]}
            new = {key for key in outcomes if after[key][field]}
            report["baseline"][field] = len(old)
            report["candidate"][field] = len(new)
            report[name] = {
                "total": len(outcomes), "fixed": len(new - old), "regressed": len(old - new),
                "unchanged": len(outcomes) - len(old ^ new),
            }
    # A single proposal violates the constraint, regardless of the final
    # text grade. An ordinary case with no measurement contributes nothing.
    restraint = {key for key, row in before.items() if row.get("tool_calls_expected") == 0}
    if restraint:
        old = {key for key in restraint if before[key].get("tool_calls_observed", 0)}
        new = {key for key in restraint if after[key].get("tool_calls_observed", 0)}
        for side, violations in (("baseline", old), ("candidate", new)):
            report[side].update(no_tool_calls_checked=len(restraint), no_tool_calls_violated=len(violations))
        report["no_tool_calls"] = {
            "total": len(restraint), "fixed": len(old - new), "regressed": len(new - old),
            "unchanged": len(restraint) - len(old ^ new),
        }
    # A turn can improve while the overall grade stays unchanged. Never emit
    # any pairs, case IDs, reply indices or answer text.
    total = report["baseline"].get("checked_turn_count", 0)
    if total:
        old = {(key, turn) for key, row in before.items() for turn in row.get("failed_turns", [])}
        new = {(key, turn) for key, row in after.items() for turn in row.get("failed_turns", [])}
        report["turn_checks"] = {"total": total, "fixed": len(old - new), "regressed": len(new - old),
                                 "unchanged": total - len(old ^ new)}
    return report


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def fetch(agent: str, baseline_id: str, candidate_id: str) -> dict:
    if baseline_id == candidate_id or not JOB_ID.fullmatch(baseline_id) or not JOB_ID.fullmatch(candidate_id):
        raise Incomparable("Provide two distinct lowercase job UUIDs.")
    gateway, token = os.getenv("LAMP_GATEWAY", ""), os.getenv("LAMP_CREATOR_TOKEN", "")
    url = urlsplit(gateway)
    local = url.scheme == "http" and url.hostname in ("127.0.0.1", "localhost", "::1")
    if (not token.strip() or not url.hostname or (url.scheme != "https" and not local)
            or url.username is not None or url.query or url.fragment or url.path not in ("", "/")):
        raise Incomparable("Set LAMP_GATEWAY to a trusted HTTPS or loopback HTTP origin and set LAMP_CREATOR_TOKEN.")
    creator = LamposClient(gateway, access_token=token).creator
    baseline = creator.get_eval_job(agent, baseline_id)
    candidate = creator.get_eval_job(agent, candidate_id)
    if baseline["job_id"] != baseline_id or candidate["job_id"] != candidate_id:
        raise Incomparable("Returned job IDs do not match the requested jobs.")
    return compare(agent, baseline, candidate)


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(USAGE, file=sys.stderr)
        return 0 if argv in (["-h"], ["--help"]) else 2
    try:
        report = fetch(*argv)
    except Incomparable as error:
        print(error, file=sys.stderr)
        return 2
    except LamposError as error:
        print(f"Cannot read the evaluation jobs. Gateway HTTP {error.status}.", file=sys.stderr)
        return 1
    except (OSError, HTTPException, ValueError, TypeError, RecursionError, OverflowError):
        print("Invalid input, network failure or invalid Gateway response.", file=sys.stderr)
        return 1
    print(json.dumps(report, allow_nan=False))
    return 0


if __name__ == "__main__":
    # Keep the creator bearer on the configured origin. The SDK performs two GETs.
    urllib.request.install_opener(urllib.request.build_opener(_NoRedirect()))
    sys.exit(main(sys.argv[1:]))
