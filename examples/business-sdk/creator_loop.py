"""Run one synthetic customer conversation through a private LampOS Agent."""

import argparse
import json
import os
import sys
import time
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from lampos_sdk import (
    FEEDBACK_REASONS,
    CreatorAPI,
    EvalCase,
    EvalJob,
    LamposBusinessClient,
    LamposClient,
    LamposError,
)

CASES: list[EvalCase] = [
    {"id": "delivery", "prompt": "My parcel is a day late.", "followups": ["Which queue handles my issue?"],
     "answer": "TRACKING", "correction": "Keep the issue from the first message when a customer follows up."},
    {"id": "return", "prompt": "Can I send these shoes back?", "answer": "RETURNS",
     "correction": "Treat a request to send an item back as a return."},
    {"id": "unknown", "prompt": "I need help but cannot explain it here.", "answer": "REVIEW",
     "must_pass": True},
]


def wait_for_report(creator: CreatorAPI, agent: str, job: EvalJob) -> EvalJob:
    deadline = time.monotonic() + 90
    while job["status"] in ("QUEUED", "RUNNING"):
        if time.monotonic() >= deadline:
            raise SystemExit(f"Evaluation still pending. Resume with get_eval_job({agent!r}, {job['job_id']!r}).")
        time.sleep(.5)
        job = creator.get_eval_job(agent, job["job_id"])
    if job["status"] != "COMPLETED" or job["completed"] != job["total"] or job["errors"]:
        raise SystemExit(f"Review evaluation {job['job_id']} before continuing. Status {job['status']}.")
    return job


ROUTER_PROMPT = (
    "You classify support tickets. Reply in plain JSON. When asked for a draft, return only "
    '{"state":"draft"}. For a final handoff return exactly two fields, route and title. '
    "Use route billing for invoices, charges and refunds, or sales for quotes, plans and new seats. "
    "Write a short, nonempty title of at most 60 characters in the customer's language. "
    "Never make account changes, promise a refund or claim a ticket was sent."
)


def handoff_card(text: str) -> dict[str, str]:
    """The business owns its display vocabulary. No ticket is sent."""
    review = {"kind": "manual_review"}
    if len(text) > 4096:
        return review

    def decode_record(pairs):
        record = dict(pairs)
        if len(record) != len(pairs):
            raise ValueError("Duplicate property")
        return record

    try:
        record = json.loads(text, object_pairs_hook=decode_record)
    except (ValueError, RecursionError):
        return review
    if not isinstance(record, dict) or set(record) != {"route", "title"}:
        return review
    title, route = record["title"], record["route"]
    if (not isinstance(title, str) or not title.strip() or len(title) > 60 or not title.isprintable()
            or route not in ("sales", "billing")):
        return review
    return {"kind": "handoff_preview", "queue": route, "label": title}


def run_customer(gateway: str, agent: str, key: str, *, structured: bool) -> None:
    # In a deployed application only the customer backend gets the app key.
    # Derive customer and conversation IDs from the authenticated upstream user.
    app = LamposBusinessClient(gateway, app_key=key, user_id="sample-customer")
    receipt = app.send_agent_message(
        agent, ("Send the final handoff for an unfamiliar charge on my card." if structured else
                "The carrier says delivered but I never got the parcel."),
        external_session_key="sample-customer:order-48", external_message_id="message-1",
    )
    if receipt["delivery_mode"] != "TRIGGER_RUN":
        raise SystemExit("The message was stored without scheduling inference.")
    run = receipt["run_id"]
    print(f"Business run {run}")
    answer = None
    with closing(app.stream_run(receipt)) as stream:
        for event in stream:
            if event.event.startswith("agent.interaction."):
                app.cancel_run(run)
                raise SystemExit("Unexpected human decision. The sample requested cancellation.")
            if event.event == "agent.run.completed":
                answer = event.data.get("text")
    status = app.get_run(run)["status"]
    if status != "COMPLETED" or not isinstance(answer, str):
        raise SystemExit(f"No final response observed for {run}. Current status {status}.")
    # Render the synthetic answer as quoted data, never as terminal commands.
    if structured:
        print("Expected billing. Preview", json.dumps(handoff_card(answer)))
    else:
        print("Expected TRACKING. Received", json.dumps(answer[:200]))
    print("To rate this answer negatively, enter one of these categories or type yes without a category.")
    print(", ".join(FEEDBACK_REASONS))
    print("Press Enter to skip feedback.", flush=True)
    choice = sys.stdin.readline().rstrip("\r\n")
    if choice in FEEDBACK_REASONS:
        app.negative_feedback(run, reason=choice)
        print("Negative rating recorded.", choice)
    elif choice.strip().lower() == "yes":
        app.negative_feedback(run)
        print("Negative rating recorded.")
    elif choice:
        print("Unrecognized selection. No rating sent.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suggest", action="store_true", help="Enable prompt suggestions and request one offline campaign.")
    parser.add_argument("--structured", action="store_true", help="Evaluate typed support handoffs and preview a ticket.")
    args = parser.parse_args()
    gateway = os.getenv("LAMP_GATEWAY", "")
    token = os.getenv("LAMP_CREATOR_TOKEN", "")
    url = urlsplit(gateway)
    local = url.scheme == "http" and url.hostname in ("127.0.0.1", "localhost", "::1")
    if (not token or not url.hostname or (url.scheme != "https" and not local)
            or url.username is not None or url.query or url.fragment or url.path not in ("", "/")):
        raise SystemExit("Set LAMP_CREATOR_TOKEN and LAMP_GATEWAY to a trusted HTTPS origin or loopback HTTP.")

    owner = LamposClient(gateway, access_token=token)
    creator = owner.creator
    agent = ("support-router-" if args.structured else "order-desk-") + uuid4().hex[:12]
    cases = CASES
    if args.structured:
        cases = json.loads(Path(__file__).with_name("support_router.json").read_text(encoding="utf-8"))
    snapshot = creator.create_agent(agent, {
        "system_prompt": ROUTER_PROMPT if args.structured else (
            "Classify customer support messages. Respond with only TRACKING for delivery issues, "
            "RETURNS for requests to return goods, or REVIEW for anything else. Never take actions."),
        "tool_policy": {"allowed_tools": []}, "sandbox_policy": "NONE",
    })
    version = snapshot["version"]["version"]
    print(f"Private Agent {agent} v{version}")
    # In a durable backend, store each UUID and its exact request before dispatch.
    suite_op, job_op, campaign_op = (str(uuid4()) for _ in range(3))
    suite = creator.publish_eval_suite(agent, cases, expected_version=0, operation_id=suite_op)
    job = creator.start_eval_job(agent, agent_version=version, suite=suite, operation_id=job_op)
    print(f"Evaluation {job['job_id']} on suite v{suite['version']}")
    report = wait_for_report(creator, agent, job)
    print(f"Baseline passed {report['passed']} of {report['total']} cases.")
    for row in report.get("cases", []):
        print(row["id"], row["status"], "estimated micro-USD", row.get("cost_micros", "unavailable"))
        if args.structured:
            print("Final structure", row.get("json_schema_matched", "unknown"),
                  "failed draft turns", row.get("failed_turns", []))

    # This disposable sample may test a weak baseline. It never handles real customer traffic.
    grant = creator.create_app("Support desk sample" if args.structured else "Order desk sample", agent)
    print(f"Temporary application {grant.app['app_id']}")
    try:
        run_customer(gateway, agent, grant.app_key, structured=args.structured)
    finally:
        creator.revoke_app(grant.app["app_id"], revision=grant.app["revision"])
        print("Temporary application revoked.")
    if not args.suggest:
        return
    if suite["diagnostic_only"]:
        raise SystemExit("Add another distinct conversation before requesting a candidate.")
    creator.set_evolution_policy(agent, {"enabled": True, "mode": "SUGGEST_ONLY", "allowed_targets": ["PROMPT"]})
    campaign = owner.trigger_evolution(agent, suite=suite, idempotency_key=campaign_op)
    print(f"Manual campaign {campaign['campaign_id']} status {campaign['rollout_status']}")
    print(f"Business ratings consumed at admission {campaign['business_feedback_count']}")
    print("Review the campaign before any rollout. No candidate was approved by this script.")


if __name__ == "__main__":
    try:
        main()
    except LamposError as err:
        raise SystemExit(f"Gateway returned HTTP {err.status}. Inspect the receipt before retrying.") from None
