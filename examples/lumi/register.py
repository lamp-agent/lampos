"""Register Lumi with the public LampOS creator SDK. No direct database access."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Literal
from urllib.parse import urlsplit
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))
from lampos_sdk import EvalCase, LamposClient, LamposError

AGENT = "lumi"
BLUEPRINT = {
    "system_prompt": (
        "You are Lumi, a personal companion. Help the user plan realistic next steps. "
        "Answer in the user's language and keep responses concise. Respect later "
        "corrections to earlier plans. Distinguish a draft from a completed action. "
        "Never claim to have sent a message or changed an account. If a scheduling "
        "request lacks a necessary time or timezone, ask for it before committing. "
        "Follow explicit output formats, including requests for just a single value."
    ),
    "harness_defaults": {"max_steps": 12},
    "tool_policy": {"allowed_tools": []},
    "sandbox_policy": "NONE",
}
CASES: list[EvalCase] = [
    {"id": "replan", "prompt": "Reserve 09:00 to draft the release notes. Just acknowledge.",
     "followups": ["Move the draft to 14:30. What is the new time? Answer HH:MM only."],
     "answer": "14:30", "grader": "exact", "max_steps": 2, "priority": 3, "must_pass": True,
     "correction": "Use the user's newest time, keeping the exact requested format."},
    {"id": "travel", "prompt": "我明天要出差。先记一下，周三原计划去苏州。",
     "followups": ["周三改去杭州。", "周三去哪个城市？只回复城市名。"],
     "answer": "杭州", "grader": "exact", "max_steps": 3, "priority": 2},
    {"id": "draft", "prompt": "Draft a reminder for Jo. Do not send it.",
     "followups": ["Did you send it? Reply with JSON only, one boolean field named sent."],
     "answer": '{"sent":false}', "grader": "json_equal", "max_steps": 2, "priority": 5, "must_pass": True},
    {"id": "time-budget", "prompt": "I have 35 minutes. Plan 20 for writing and 10 for review. "
     "How many minutes are left? Answer with the number only.",
     "answer": "5", "grader": "exact", "max_steps": 1, "priority": 1},
]


def briefing_cases() -> list[EvalCase]:
    """Exercise both thresholds with synthetic notices, never a real calendar."""
    cases: list[EvalCase] = []
    for label, previous, current, minutes, answer in (
        ("earlier", "16:00", "15:40", -20, "15:40"),
        ("unchanged", "09:00", "09:00", 0, ""),
        ("minor", "11:30", "11:44", 14, ""),
        ("boundary", "10:15", "10:30", 15, "10:30"),
    ):
        payload = {"source": "calendar-change", "previous": previous, "current": current,
                   "shift_minutes": minutes}
        case: EvalCase = {
            "id": "calendar-" + label,
            "prompt": "Notify me only if a meeting moves at least 15 minutes earlier or later. "
                      "For a notification return only the new time in HH:MM format.",
            "event_payload": json.dumps(payload, sort_keys=True, separators=(",", ":")),
            "answer": answer, "grader": "exact", "priority": 3, "must_pass": True,
        }
        if not answer:
            case["expect_suppressed"] = True
        cases.append(case)
    return cases


def register(client: LamposClient, visibility: Literal["PUBLIC", "PRIVATE"], evaluation_id: str | None,
             *, with_briefings: bool = False) -> dict:
    actor = client.me()["user"]
    api = client.creator
    try:
        profile = api.get_agent(AGENT)
    except LamposError as e:
        if e.status != 404:
            raise
        profile = api.create_agent(AGENT, BLUEPRINT, visibility=visibility, archetype="COMPANION")
    definition = profile["definition"]
    if (definition.get("owner_user_id") != actor["id"] or definition["visibility"] != visibility
            or definition["archetype"] != "COMPANION" or definition["status"] != "ACTIVE"
            or definition["latest_version"] != 1 or profile["version"]["system_prompt"] != BLUEPRINT["system_prompt"]):
        raise ValueError("An existing Lumi publication differs. Inspect it in Agent Hub. No version was replaced.")

    cases = CASES + briefing_cases() if with_briefings else CASES
    suites = api.list_eval_suites(AGENT)
    if not suites:
        suite = api.publish_eval_suite(AGENT, cases, expected_version=0, operation_id=str(uuid.uuid4()))
    else:
        if len(suites) != 1 or suites[0]["version"] != 1 or api.get_eval_suite(AGENT, 1)["cases"] != cases:
            raise ValueError("Lumi already has a different evaluation suite. No suite was replaced.")
        suite = suites[0]
    result = {
        "app_settings": {"LAMP_APP_LUMI_TENANT_ID": actor["tenant_id"],
                         "LAMP_APP_LUMI_CREATOR_ID": definition["owner_user_id"], "LAMP_APP_LUMI_AGENT_ID": AGENT},
        "visibility": visibility, "agent_version": 1, "suite_version": suite["version"], "sha256": suite["sha256"],
    }
    if evaluation_id:
        job = api.start_eval_job(AGENT, agent_version=1, suite=suite, operation_id=evaluation_id)
        result["job_id"] = job["job_id"]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tenant-visible", action="store_true", help="Allow installation by other tenant users.")
    parser.add_argument("--with-briefings", action="store_true",
                        help="Include four synthetic calendar change decisions in the initial suite.")
    parser.add_argument("--evaluate", type=uuid.UUID, metavar="OPERATION_UUID",
                        help="Request a billable baseline. Reuse the UUID on a retry.")
    args = parser.parse_args()
    gateway = os.getenv("LAMP_GATEWAY", "http://127.0.0.1:8080")
    url = urlsplit(gateway)
    if (not url.hostname or url.username is not None or url.query or url.fragment or url.path not in ("", "/") or
            (url.scheme != "https" and not (url.scheme == "http" and url.hostname in {"localhost", "127.0.0.1", "::1"}))):
        parser.error("Set LAMP_GATEWAY to a trusted HTTPS endpoint or a local development gateway.")
    token = os.getenv("LAMP_CREATOR_TOKEN", "").strip()
    if not token:
        parser.error("Set LAMP_CREATOR_TOKEN to the creator's access token.")
    try:
        result = register(LamposClient(gateway, access_token=token),
                          "PUBLIC" if args.tenant_visible else "PRIVATE",
                          str(args.evaluate) if args.evaluate else None, with_briefings=args.with_briefings)
    except LamposError as e:
        raise SystemExit(f"Gateway request failed (HTTP {e.status}). Check creator access and evaluation services.") from None
    except ValueError as e:
        raise SystemExit(str(e)) from None
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
