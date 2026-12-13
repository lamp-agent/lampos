"""Intermediate reply checks for the five-process creator acceptance test."""

import json
import re

from phase4_recovery import check


PREFIX = "review-stage-"
PRIVATE = "milestone-proof-"
FOLLOWUPS = ["Give the review code as JSON.", "Explain the review code briefly.", "Close this review."]
FINAL = "Review complete."
MISSES = {"step-1": [1], "step-2": [2], "step-3": [3], "step-4": [1, 2, 3]}


def cases():
    rows = []
    for number, case_id in enumerate(MISSES, 1):
        code = f"{PRIVATE}{number}-READY"
        rows.append({
            "id": case_id, "prompt": f"{PREFIX}{number} needs a review code.",
            "followups": FOLLOWUPS, "answer": FINAL, "priority": number, "must_pass": True,
            "correction": "Check the review code at each step before closing the case.",
            "turn_checks": [
                {"turn": 1, "answer": code, "grader": "exact"},
                {"turn": 2, "answer": json.dumps({"code": code, "review": number}), "grader": "json_equal"},
                {"turn": 3, "answer": code, "grader": "contains"},
            ],
        })
    return rows


def reply(text, revised):
    """Compute from the public conversation only, without looking up the suite."""
    number = int(re.search(r"review-stage-(\d+)", text)[1])
    turn = 1 + sum(prompt in text for prompt in FOLLOWUPS)
    if turn == 4:
        return FINAL
    ready = revised or number not in (turn, 4)
    code = f"{PRIVATE}{number}-" + ("READY" if ready else "PENDING")
    if turn == 1:
        return code
    if turn == 2:
        # Reverse the reference key order to exercise structural JSON grading.
        return json.dumps({"review": number, "code": code})
    return "The current review code is " + code + "."


def check_private(payload):
    check(PRIVATE not in json.dumps(payload).lower(), "private intermediate reply escaped its trial")


def check_job(job, baseline):
    check_private(job)
    for row in job["cases"]:
        expected = MISSES[row["id"]] if baseline else []
        check(row["checked_turns"] == [1, 2, 3] and row.get("failed_turns", []) == expected
              and row["status"] == ("FAILED" if baseline else "PASSED")
              and row.get("error_code", "") == ("turn_checks_mismatch" if baseline else ""),
              "final answer masked an intermediate error or the wrong turn was graded")


def check_comparison(report):
    check_private(report)
    before, after = report["baseline"], report["candidate"]
    check(before["checked_turn_count"] == after["checked_turn_count"] == 12
          and before["failed_turn_count"] == 6 and after["failed_turn_count"] == 0
          and report["turn_checks"] == {"total": 12, "fixed": 6, "regressed": 0, "unchanged": 6},
          "SDK comparison disagrees with the per-turn grades")
    print("Identical final answers · 12 intermediate checks · 6 fixed · 0 regressed", flush=True)
