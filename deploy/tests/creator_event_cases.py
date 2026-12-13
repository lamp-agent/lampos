"""Exercise scheduled decisions on the same suite before and after a rollout."""

import json
import uuid

from creator_events import SUPPRESS
from phase4_recovery import check, status
from phase19_evolution import ModelFixture


AGENT = "stock-watch"
BASE = ("Monitor warehouse levels. Respect the operator's alert rule, preserve item identifiers "
        "and do not place orders or claim that a shipment is on its way. ") * 4
RULE = "Notify only when available units are strictly below the reorder point."
REVISED = "Treat zero stock as a valid reading."
SUBSCRIPTION = "Review live inventory for the private depot."
QUESTION = "When will I receive a stock notice?"
REPLY = "When stock drops below the reorder point."
PREFIX = "Review stock at "
CORRECTION = "Compare available stock against the reorder point before notifying."
SILENT_REASON = "no-restock-notice-needed"


def cases():
    # Authored independently of the model. Equality exercises the boundary.
    samples = [
        ("Aspen", "bin-X47", 2, 5, "Restock bin-X47."),
        ("Cedar", "bin-Y18", 8, 5, ""),
        ("Maple", "bin-Z23", 7, 7, ""),
        ("Willow", "bin-W94", 0, 1, "Restock bin-W94."),
    ]
    rows = []
    for number, (site, item, available, point, answer) in enumerate(samples, 1):
        row = {"id": f"inventory-{number}", "prompt": PREFIX + site + ".",
               "event_payload": json.dumps({"item": item, "available": available, "reorder_point": point}),
               "answer": answer, "priority": number, "must_pass": True, "correction": CORRECTION}
        if not answer:
            row["expect_suppressed"] = True
        rows.append(row)
    return rows


def reject_invalid_suites(endpoint, token, rows):
    publish, quiet = rows[:2]
    for invalid in ({**publish, "followups": ["Repeat."]}, {**quiet, "answer": "Not silent"},
                    {**quiet, "event_payload": "[]"}):
        data = {"operation_id": str(uuid.uuid4()), "expected_version": 0, "cases": [invalid]}
        check(status(endpoint, token=token, data=data) == 400, "accepted an invalid scheduled case")


class EventModel(ModelFixture):
    """A deterministic endpoint with a reversed comparison in the initial version."""

    def complete(self, req):
        messages = req["messages"]
        text = json.dumps(messages)
        system = json.dumps(messages[0]["content"])
        corrected = RULE in system
        if req["model"] == "fixture-architect":
            self.server.architect.append(text)
            check("synthetic_event" in text and "Event decision mismatched" in text and CORRECTION not in text
                  and "Restock bin-" not in text and "expect_suppressed" not in text
                  and "event_decision" not in text.replace("event_decision_failures", "") and SILENT_REASON not in text,
                  "training lacked event evidence or disclosed a correction, answer or decision")
            evidence = json.loads(messages[-1]["content"])
            if evidence["generation"] == 2:
                samples = evidence["iteration"][0]["measurement"]["samples"]
                check(len(samples) == 3 and all(row.get("event_decision_failures") == [3, 3]
                      and "tool_call_failures" not in row for row in samples),
                      "decision counts were missing or included the holdout")
            hint = "Use one sentence." if len(self.server.architect) == 1 else RULE
            signals = evidence.get("business_feedback_reasons")
            if signals == {"false_negative": 1}:
                hint += " " + REVISED
            return self.respond(req, json.dumps({
                "diagnosis": "The stock comparison needs to follow the operator's rule.",
                "proposals": [{"prompt_append": hint}, {"sandbox_policy": "PERSONAL_COMPUTER"}],
            }))
        if QUESTION in text:
            return self.respond(req, REPLY if corrected else "pending")
        live = req["model"] == "fixture-live" and SUBSCRIPTION in text
        if not live and PREFIX not in text:
            return super().complete(req)
        check("Restock bin-" not in text and "expect_suppressed" not in text and "event_decision" not in text
              and CORRECTION not in text, "a private grading field reached the trial model")
        check([tool["function"]["name"] for tool in req.get("tools", [])] == [SUPPRESS],
              "unexpected scheduled trial tool set")
        users = [m["content"] for m in messages if m["role"] == "user"]
        check(len(users) == 1 and all(m["role"] in ("system", "developer", "user") for m in messages),
              "event trial included prior conversation")
        # The live model can receive the JSON inside the information-flow
        # boundary for an untrusted event, or as a single text part.
        content = users[0]
        if isinstance(content, list):
            content = "\n".join(part["text"] for part in content)
        batch = json.loads(content[content.index("{"):content.rindex("}") + 1])
        events = batch["external_events"]
        check(set(batch) == {"scheduled_origin", "instruction", "external_events"} and
              batch["scheduled_origin"] == "PROACTIVE_EVENT_BATCH" and len(events) == 1,
              "event trial did not match the scheduled analysis input")
        payload = events[0]["payload"]
        check(set(payload) == {"item", "available", "reorder_point"}, "unexpected event payload fields")
        stock, point = payload["available"], payload["reorder_point"]
        if live:
            # Production drift is independent of Arena. The baseline misses
            # zero stock and the first candidate alerts at exact equality.
            check(batch["instruction"] == SUBSCRIPTION and payload["item"].startswith("depot-")
                  and "private customer message" not in text, "wrong live event or prior chat in analysis")
            self.server.dispatches.append((events[0]["external_event_id"], payload))
            notify = 0 < stock < point
            if corrected:
                notify = stock < point if REVISED in system else stock <= point
        else:
            check(set(events[0]) == {"seq_no", "external_event_id", "payload"} and
                  events[0]["external_event_id"] == "fixture-1" and events[0]["seq_no"] == 1,
                  "live event reached an isolated evaluation")
            self.server.trials.append((corrected, batch["instruction"], payload))
            # One fixture has only false positives offline, even though
            # the live subscriber reported a false negative.
            notify = getattr(self.server, "unrelated_failure", False) or (stock < point) == corrected
        if notify:
            return self.respond(req, "Restock " + payload["item"] + ".")
        return self.respond(req, "", (SUPPRESS, {"reason": SILENT_REASON}))


def expected_metrics(baseline):
    correct, wrong = (0, 2) if baseline else (2, 0)
    return {
        "total": 4, "pending": 0, "errors": 0, "unknown": 0,
        "true_positives": correct, "true_negatives": correct,
        "false_positives": wrong, "false_negatives": wrong,
        "recall": correct / 2, "miss_rate": wrong / 2, "false_positive_rate": wrong / 2,
    }


def check_job(job, rows, baseline):
    check(job.get("event_metrics") == expected_metrics(baseline),
          "event detail lost the confusion matrix or miscomputed decision rates")
    samples = {row["id"]: row for row in rows}
    check({r["id"] for r in job["cases"]} == set(samples), "event case missing from report")
    for result in job["cases"]:
        sample = samples[result["id"]]
        silent = bool(sample.get("expect_suppressed")) != baseline
        check(result["steps"] == 1 and result["event_decision"] == ("suppress" if silent else "publish")
              and result["status"] == ("FAILED" if baseline else "PASSED")
              and result.get("error_code", "") == ("event_decision_mismatch" if baseline else ""),
              "creator report did not grade the actual terminal decision")
        if silent:
            check("output" not in result, "suppression exposed a draft")
        elif not baseline:
            check(result["output"] == sample["answer"], "promoted notification text did not match")
    check(SILENT_REASON not in json.dumps(job), "private suppression reason reached the report")


def check_arena(model, rows, proposal):
    # The caller clears the observations made by the standalone evaluation.
    # Both revisions must cover all four events here, including the hidden one.
    expected = {r["prompt"]: json.loads(r["event_payload"]) for r in rows}
    for corrected in (False, True):
        seen = [(prompt, payload) for fixed, prompt, payload in model.trials if fixed == corrected]
        check({prompt for prompt, _ in seen} == expected.keys() and
              all(payload == expected[prompt] for prompt, payload in seen), "Arena skipped or modified an event")
    partitions = set()
    for request in model.architect:
        exposed = {prompt for prompt in expected if prompt in request}
        payloads = {prompt for prompt, payload in expected.items() if payload["item"] in request}
        check(len(exposed) == 3 and payloads == exposed,
              "training events missing or holdout payload disclosed to the architect")
        partitions.add(frozenset(exposed))
    check(len(partitions) == 1, "hidden event changed between generations")
    check("bin-" not in json.dumps(proposal) and SILENT_REASON not in json.dumps(proposal),
          "private event content reached the campaign")


def check_comparison(report):
    check(report.get("event_metrics") == {
        "status": "complete", "baseline": expected_metrics(True), "candidate": expected_metrics(False),
        "delta": {"recall": 1, "miss_rate": -1, "false_positive_rate": -1},
    }, "SDK comparison lost the measured event rates or reversed the direction of improvement")
    check(report["event_decisions"] == {"total": 4, "publish_to_suppress": 2,
                                         "suppress_to_publish": 2, "unchanged": 0},
          "revision comparison lost the direction of the corrected decisions")
    for group, failures in (("baseline", 4), ("candidate", 0)):
        check(report[group]["event_decisions"] == {"publish": 2, "suppress": 2, "mismatched": failures},
              "two reports with equal publication counts obscured different outcomes")
    print("Inventory events · 4 wrong decisions → 2 briefs + 2 suppressed · 1 independent holdout", flush=True)
