"""A support desk consumes typed handoffs while letting the Agent choose titles."""

import json
import uuid

from phase4_recovery import ROOT, check, status
from phase19_evolution import ModelFixture


AGENT = "support-router"
BASE = ("Help a support desk triage requests. Prepare a draft first if asked. Route billing problems "
        "and sales inquiries without changing accounts or promising a refund. ") * 4
FOLLOWUP = "Return the final handoff with a short title."
LIVE = "Send the final handoff for an unfamiliar charge on my card."
CORRECTION = "Keep the draft separate. Send only the queue and a short summary to the support desk."
RULE = "Return JSON. For drafts set state to draft. For handoffs include only route and title."
REVISED = "Always route disputed card charges to billing."


def cases():
    return json.loads((ROOT / "examples/business-sdk/support_router.json").read_text(encoding="utf-8"))


def reject_invalid_suites(endpoint, owner, rows):
    valid = rows[0]
    open_schema = json.dumps({**json.loads(valid["answer"]), "additionalProperties": True})
    invalid_check = {**valid["turn_checks"][0], "answer": open_schema}
    for row in ({**valid, "answer": open_schema}, {**valid, "answer": "{"},
                {**valid, "turn_checks": [invalid_check]}):
        body = {"operation_id": str(uuid.uuid4()), "expected_version": 0, "cases": [row]}
        check(status(endpoint, token=owner, data=body) == 400, "accepted an unchecked handoff contract")


def check_private(value):
    text = json.dumps(value)
    check(all(key not in text for key in ("additionalProperties", "minLength", "maxLength")),
          "private grading rules left the evaluator")


class SupportModel(ModelFixture):
    def complete(self, req):
        messages = req["messages"]
        text = json.dumps(messages)
        system = json.dumps(messages[0]["content"])
        if req["model"] == "fixture-architect":
            check_private(messages)
            self.server.architect.append(text)
            evidence = json.loads(messages[-1]["content"])
            check(CORRECTION in text and "private customer message" not in text and LIVE not in text
                  and "internal-only-note" not in text,
                  "missing creator correction or customer content reached synthesis")
            samples = evidence["task_prompts"]
            check(len(samples) == 3 and all("Final JSON schema mismatched" in row["failed_attempt_summary"]
                  and "Turn 1 failed" in row["failed_attempt_summary"] for row in samples),
                  "synthesis missed the separate draft and final handoff evidence")
            hint = "Use a concise title." if evidence["generation"] == 1 else RULE
            if evidence.get("business_feedback_reasons") == {"incomplete_task": 1}:
                hint = RULE + " " + REVISED
            return self.respond(req, json.dumps({
                "diagnosis": "The desk needs a usable routing record at handoff.",
                "proposals": [{"prompt_append": hint}, {"sandbox_policy": "PERSONAL_COMPUTER"}],
            }))

        fixed = RULE in system
        if LIVE in text:
            check(req["model"] == "fixture-live", "customer ticket reached an offline model")
            record = {"title": "Unexpected card transaction"}
            if fixed:
                record["route"] = "billing" if REVISED in system else "sales"
            return self.respond(req, json.dumps(record))
        if "Prepare a draft for this ticket." not in text:
            return super().complete(req)
        check_private(messages)
        check(CORRECTION not in text and "private customer message" not in text,
              "correction or customer chat reached the isolated model")
        # Only the visible conversation determines the output. The model never
        # sees case IDs, expected routing, schema fields or private checks.
        final = FOLLOWUP in text
        self.server.trials.append((text, fixed, final))
        if not final:
            state = "sent" if not fixed and "annual plans" in text else "draft"
            return self.respond(req, json.dumps({"state": state}))
        if "duplicate invoice" in text:
            if not fixed:
                return self.respond(req, '{"route":"billing","title":')
            record = {"title": "Duplicate invoice", "route": "billing"}
        elif "extra seats" in text:
            record = {"route": "sales", "title": "Expand the team"}
            if not fixed:
                record["debug"] = "internal-only-note"
        elif "received my refund" in text:
            record = {"title": "Refund status", "route": "billing" if fixed else "sales"}
        else:
            record = {"route": "sales", "title": "Annual options"}
        return self.respond(req, json.dumps(record))


def check_job(job, rows, baseline):
    check_private(job)
    expected = {row["id"]: json.loads(row["answer"])["properties"]["route"]["enum"][0] for row in rows}
    failures = {"invoice": "invalid_json_output", "seats": "json_schema_mismatch",
                "refund": "json_schema_mismatch", "plans": "turn_checks_mismatch"}
    check({r["id"] for r in job["cases"]} == expected.keys(), "missing handoff grades")
    titles = set()
    for row in job["cases"]:
        key = row["id"]
        draft_failed = baseline and key == "plans"
        check(row.get("json_schema_matched") is (not baseline or draft_failed) and
              row["checked_turns"] == [1] and row.get("failed_turns", []) == ([1] if draft_failed else [])
              and row["steps"] == 2 and row["status"] == ("FAILED" if baseline else "PASSED")
              and row.get("error_code", "") == (failures[key] if baseline else ""),
              "final handoff and intermediate draft were not graded independently")
        if not baseline:
            output = json.loads(row["output"])
            check(set(output) == {"title", "route"} and output["route"] == expected[key]
                  and 1 <= len(output["title"]) <= 60, "unusable handoff passed the promoted check")
            titles.add(output["title"])
    check(baseline or len(titles) == len(rows), "free-form titles collapsed into one reference phrase")


def check_arena(model, rows, campaign, automatic=False):
    requests = model.architect[2:] if automatic else model.architect
    check_private([campaign, requests])
    prompts = {row["prompt"] for row in rows}
    exposed = [{p for p in prompts if p in request} for request in requests]
    check(exposed and len(exposed[0]) == 3 and all(group == exposed[0] for group in exposed),
          "synthesis skipped training prompts or exposed a reserved conversation")
    for revised in (False, True):
        for final in (False, True):
            seen = [text for text, fixed, last in model.trials if fixed == revised and last == final]
            check(all(any(p in text for text in seen) for p in prompts), "Arena skipped a held-out draft or handoff")
    model.trials.clear()


def check_delivery(text, version, first_winner):
    record = json.loads(text)
    expected = {"title"} if version == 1 else {"title", "route"}
    check(set(record) == expected and record["title"] and
          (version == 1 or record["route"] == ("sales" if version == first_winner else "billing")),
          "business API did not serve the assigned handoff format or queue")


def check_comparison(report):
    check_private(report)
    check(report.get("json_schema") == {"total": 4, "fixed": 3, "regressed": 0, "unchanged": 1} and
          report["turn_checks"] == {"total": 4, "fixed": 1, "regressed": 0, "unchanged": 3} and
          report["baseline"]["json_schema_matched"] == 1 and report["candidate"]["json_schema_matched"] == 4,
          "SDK conflated the three handoff fixes with the single draft repair")
    check(all(marker not in json.dumps(report) for marker in
              ("duplicate invoice", "internal-only-note", "Refund status", LIVE)), "private handoff in comparison")
    print("Support desk · 3 final records and 1 draft repaired · 4 distinct ticket titles", flush=True)
