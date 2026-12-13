"""Validate and compare decisions made during isolated creator event trials."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Literal, TypedDict, cast

if TYPE_CHECKING:
    from .creator import EvalJob


class EvalEventRates(TypedDict):
    recall: float | None
    false_positive_rate: float | None
    miss_rate: float | None


class EvalEventMetrics(EvalEventRates):
    total: int
    pending: int
    errors: int
    unknown: int
    true_positives: int
    false_positives: int
    true_negatives: int
    false_negatives: int


class EvalEventComparison(TypedDict):
    status: Literal["complete", "incomplete", "unreported"]
    baseline: EvalEventMetrics | None
    candidate: EvalEventMetrics | None
    delta: EvalEventRates | None


def _count(value: object) -> bool:
    return type(value) is int and 0 <= value <= 32


def _rate(value: object, numerator: int, denominator: int) -> bool:
    if not denominator:
        return value is None
    return ((type(value) is int or type(value) is float)
            and 0 <= value <= 1 and abs(value - numerator / denominator) <= 1e-12)


def _metrics(job: EvalJob) -> EvalEventMetrics | None:
    if "event_metrics" not in job:
        return None
    m = job["event_metrics"]
    if not isinstance(m, dict) or not EvalEventMetrics.__required_keys__.issubset(m):
        raise ValueError("Missing event metrics")
    tp, fp, tn, fn = m["true_positives"], m["false_positives"], m["true_negatives"], m["false_negatives"]
    partitions = (m["pending"], m["errors"], m["unknown"], tp, fp, tn, fn)
    if (any(not _count(value) for value in (m["total"], *partitions))
            or any(not _count(job.get(key)) for key in ("total", "completed", "errors"))
            or not 1 <= m["total"] <= job["total"] or sum(partitions) != m["total"]
            or m["pending"] > job["total"] - job["completed"] or m["errors"] > job["errors"]
            or m["total"] - m["pending"] - m["errors"] > job["completed"] - job["errors"]):
        raise ValueError("Inconsistent event metric partitions")
    if not (_rate(m["recall"], tp, tp + fn) and _rate(m["miss_rate"], fn, tp + fn)
            and _rate(m["false_positive_rate"], fp, fp + tn)):
        raise ValueError("Inconsistent event metric rates")
    # A failed text check can still be a true positive. Never infer the
    # expected decision from PASSED/FAILED or reconstruct it from output text.
    rows = job.get("cases", [])
    if not isinstance(rows, list) or len(rows) != job["completed"] or any(not isinstance(r, dict) for r in rows):
        raise ValueError("Expected the committed case prefix in an evaluation detail")
    decisions = [r["event_decision"] for r in rows if r.get("status") in ("PASSED", "FAILED") and "event_decision" in r]
    # Unknown includes both missing receipts and contradictory receipts. The
    # latter may still carry an observed action that the service did not grade.
    if (any(d not in ("publish", "suppress") for d in decisions)
            or len(decisions) > tp + fp + tn + fn + m["unknown"]
            or decisions.count("publish") < tp + fp or decisions.count("suppress") < tn + fn):
        raise ValueError("Event decisions disagree with reported metrics")
    # Only the documented aggregate fields belong in comparison reports.
    return cast(EvalEventMetrics, {key: m.get(key) for key in EvalEventMetrics.__required_keys__})


def _difference(before: float | None, after: float | None) -> float | None:
    return None if before is None or after is None else after - before


def compare_event_metrics(baseline: EvalJob, candidate: EvalJob) -> EvalEventComparison:
    """Compare event rates for two Agent revisions. Missing evidence yields no delta."""
    if (not baseline.get("agent_id") or not baseline.get("job_id") or not candidate.get("job_id")
            or baseline["job_id"] == candidate["job_id"]
            or any(type(value) is not int or value <= 0 for job in (baseline, candidate)
                   for value in (job.get("agent_version"), job.get("suite_version"), job.get("total")))
            or baseline["agent_version"] == candidate["agent_version"]
            or not isinstance(baseline.get("suite_sha256"), str)
            or not re.fullmatch("[a-f0-9]{64}", baseline["suite_sha256"])
            or any(baseline.get(k) != candidate.get(k) for k in ("agent_id", "suite_version", "suite_sha256", "total"))):
        raise ValueError("Expected two Agent revisions evaluated on the same suite")
    before, after = _metrics(baseline), _metrics(candidate)
    result: EvalEventComparison = {"status": "unreported", "baseline": before, "candidate": after, "delta": None}
    if before is None or after is None:
        return result
    if before["total"] != after["total"]:
        raise ValueError("Event case totals differ")
    if (any(job["status"] != "COMPLETED" or job["total"] != job["completed"] for job in (baseline, candidate))
            or any(m["pending"] or m["errors"] or m["unknown"] for m in (before, after))):
        result["status"] = "incomplete"
        return result
    if before["true_positives"] + before["false_negatives"] != after["true_positives"] + after["false_negatives"]:
        raise ValueError("Expected event classes differ")
    result["status"] = "complete"
    result["delta"] = {
        "recall": _difference(before["recall"], after["recall"]),
        "miss_rate": _difference(before["miss_rate"], after["miss_rate"]),
        "false_positive_rate": _difference(before["false_positive_rate"], after["false_positive_rate"]),
    }
    return result
