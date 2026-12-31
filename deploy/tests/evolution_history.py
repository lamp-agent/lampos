"""Read frozen optimization history through a creator's real gateway and CLI."""

import json
import urllib.request

import bounded_optimization as bounded
import creator_outcomes
from creator_platform import operation, scenario
from creator_tools import MARKER, TOOL, tool_stack
from phase4_recovery import HTTP, call, check, status
from phase19_controls import management_cli


def endpoint(env):
    return env.gateway + "/v1/agent-api/agents/" + env.agent_id + "/evolution/campaigns?history_days=30"


def report(env):
    path = endpoint(env)
    rows = call(path, token=env.token)
    check(len(rows) == 1 and rows[0]["history"]["candidates"], "no frozen receipts")
    owner = management_cli(env.work, env.gateway, env.token, env.agent_id, "history", "--days", "30")
    check(owner["campaign_count"] == 1 and owner["proposal_count"] == 4, "history selected only passing entries")
    check(owner["campaigns"][0]["reason"] == rows[0]["reason"], "history lost the decision code")
    check(call(path + "&before=" + rows[0]["campaign_id"], token=env.token) == [], "cursor was not exclusive")
    snapshot = env.work / "receipts.json"
    snapshot.write_text(json.dumps(rows))
    offline = management_cli(env.work, env.gateway, env.token, env.agent_id, "history",
                             "--days", "30", "--file", str(snapshot), "--as-of", owner["as_of"])
    check(offline == {**owner, "source": "export"}, "offline replay changed the report")
    for secret in (env.token, "diagnosis_summary", "mutation_diff", "harvested_case_ids",
                   "prompt", "trial_id", "run_id", "session_id", "private_reserved", "review-record-",
                   "fulfillment-order-", MARKER, "private.inventory", "ORDERS_HMAC", "tool_calls"):
        check(secret not in json.dumps(owner), "raw evidence entered the report")
    return owner


class HistoryLookup(bounded.Lookup):
    def complete(self, req):
        if req["model"] != "fixture-architect":
            return super().complete(req)
        evidence = json.loads(req["messages"][-1]["content"])
        check("history" not in evidence and "holdout" not in evidence, "history entered synthesis")
        check(len(evidence["task_prompts"]) == 6, "private split changed")
        better = any(row.get("measurement", {}).get("still_failing_cases") == 6
                     for row in evidence.get("iteration") or [])
        return self.respond(req, json.dumps({
            "diagnosis": "Read the correct order.",
            "proposals": [{"tool_guidance": {TOOL: bounded.OLD if better else bounded.WRONG}},
                          {"sandbox_policy": "PERSONAL_COMPUTER"}],
        }))


def withdrawal():
    with tool_stack(HistoryLookup) as (env, model, orders):
        studio = env.bff + "/agents/" + env.agent_id
        key = bounded.configure(env, orders, studio)
        cases = orders.cases()
        for i in range(4, 8):
            cases.append({**cases[0], "id": f"order-{i}", "priority": i % 4 + 1,
                          "prompt": f"Remember fulfillment-order-{i}.",
                          "tool_calls": [{"turn": 2, "name": TOOL, "arguments": json.dumps({"id": str(i)}),
                                          "result": json.dumps({"order_status": MARKER + str(i)})}]})
        suite = call(studio + "/eval-suites", token=env.token,
                     data={"operation_id": operation(), "expected_version": 0, "cases": cases})
        controls = studio + "/evolution"
        pin = {"suite_version": suite["version"], "suite_sha256": suite["sha256"]}
        cid = call(controls + "/trigger", data=pin, token=env.token,
                   headers={"Idempotency-Key": operation()})["campaign_id"]
        bounded.campaign(env, controls, cid, "PENDING_APPROVAL")
        path = endpoint(env)
        check(status(path, token=env.auth("other")) in (403, 404), "non-creator read history")
        check(status(path, headers={"X-Lamp-App-Key": key, "X-Lamp-User-ID": "visitor"}) in (401, 403, 404),
              "business user read history")
        campaign = call(path, token=env.token)[0]
        check("reason" not in campaign, "live trial received a terminal reason")
        active = campaign["history"]
        check(all(set(p) <= {"ordinal", "candidate_version", "gate_verdict"} for p in active["candidates"]),
              "unfrozen results disclosed")
        call(controls + "/" + cid + "/approve", token=env.token, data={})
        call(controls + "/" + cid + "/rollback", token=env.token, data={})
        owner = report(env)
        row = owner["campaigns"][0]
        check(row["manual_rollback"] is True and row["reason"] == "creator_requested_rollback"
              and row["business_receipts"] is None, "wrong rollback source")
        check(owner["holdout"] == {"improved": 1, "unchanged": 1, "missing": 2, "withheld": 0, "regressed": 0},
              "rejected or unmeasured controls disappeared")
        best = next(c for c in row["candidates"] if c["candidate_version"] == row["winning_version"])
        for part, n in [("training", 6), ("holdout", 2)]:
            pair = best[part]
            check(pair["passed_delta"] == pair["cases"] == n and pair["trials_per_case"] == 3
                  and pair["candidate"]["tokens"] > 0 and pair["candidate"]["p95_ms"] > 0,
                  "missing measured pair")
        orders.check_offline()
        print("Creator withdrawal · 4 proposals · training 0/6 to 6/6 · unseen 0/2 to 2/2 · replay matched",
              flush=True)


def business(duplicate):
    with tool_stack(creator_outcomes.OrderFixture) as (env, model, orders):
        scenario(env, model, orders, order_repair=creator_outcomes, duplicate=duplicate)
        owner = report(env)
        row = owner["campaigns"][0]
        check(owner["holdout"]["withheld"] == 2 and owner["holdout"]["missing"] == 2,
              "a one-case holdout exposed per-case information")
        actual = row["business_receipts"]
        if duplicate:
            check(row["manual_rollback"] is False and row["reason"] == "business_regression"
                  and actual["candidate"]["duplicate"] == 1,
                  "watchdog rollback lost its duplicate receipt")
            current = call(endpoint(env), token=env.token)[0]
            decision = env.bff + "/agents/" + env.agent_id + "/evolution/" + current["campaign_id"]
            call(decision + "/rollback", token=env.token, data={})
            retried = call(endpoint(env), token=env.token)[0]
            check(retried["history"]["manual_rollback"] is False and retried["reason"] == row["reason"],
                  "a later human retry relabelled the watchdog decision")
        else:
            check(row["reason"] in ("canary_passed", "statistical_gate_passed", "briefing_gate_passed"),
                  "promotion reason missing")
            check(actual["baseline"]["failed"] >= 2 and actual["candidate"]["succeeded"] >= 2,
                  "business dispositions missing from history")
        print("Historical business receipts", json.dumps(actual, sort_keys=True), flush=True)
        # The temporary application was just created by this owner. Its
        # active grant is required even when the campaign has already closed.
        apps = env.gateway + "/v1/agent-api/developer/apps"
        app = next(a for a in call(apps, token=env.token)["apps"] if a["app_id"] == orders.app)
        revoke = urllib.request.Request(apps + "/" + orders.app, method="DELETE", headers={
            "Authorization": "Bearer " + env.token, "If-Match": json.dumps(str(app["revision"]))})
        with HTTP.open(revoke, timeout=10) as response:
            check(response.status == 204, "temporary app revocation failed")
        after = call(endpoint(env), token=env.token)[0]["history"]
        check("business_receipts" not in after, "revoked business outcomes remained visible")


if __name__ == "__main__":
    withdrawal()
    business(False)
    business(True)
