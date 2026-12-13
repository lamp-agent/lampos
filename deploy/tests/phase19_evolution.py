"""Exercise owner-controlled skill crystallization, evaluation, session pinning and rollback.

Run on Linux with the PostgreSQL/Valkey fixture environment from phase4_recovery.
All service requests and model responses stay on loopback. SQL queries only observe
the data committed by the public APIs and scheduler.
"""

import json
import re
import threading
import time
import urllib.request
import uuid

from phase4_recovery import HTTP, Model, call, check, listen, status, until
from phase12_paas import table_count
from phase19_controls import check_management_cli
from phase19_setup import evolution_stack


SOURCE = "What is the requested document format for this project, on behalf of editor@example.net?"
CORRECTION = "Use the full name per the project format guide."
BASE_PROMPT = "Review project documentation carefully and follow the user instructions. " * 5
PROPOSAL = {"diagnosis": "The editor needs the project naming convention.",
            "proposals": [{"prompt_append": "Consult the format guide.",
                           "skill": {"name": "format-guide", "description": "Project format conventions",
                                     "guidance": "Use the convention in references/notes.md.",
                                     "reference": "When asked for a document format, use its full lowercase name."}},
                          {"sandbox_policy": "PERSONAL_COMPUTER"}]}


class ModelFixture(Model):
    """Reads only the same OpenAI request a deployment's model would receive."""

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.complete(req)

    def complete(self, req):
        messages = req["messages"]
        model = req["model"]
        all_text = json.dumps(messages)
        system = json.dumps(messages[0]["content"])
        answer = "Acknowledged."
        tool = None
        if model == "fixture-architect":
            self.server.architect_inputs.append(messages[-1]["content"])
            answer = json.dumps(PROPOSAL)
        elif model == "fixture-judge":
            evidence = json.loads(messages[-1]["content"])
            check(evidence["human_correction"] == CORRECTION and evidence["reference_answer"] == "markdown",
                  "rubric judge did not receive the resolved counterfactual")
            passed = evidence["candidate_output"] == evidence["reference_answer"]
            answer = json.dumps({"pass": passed, "score": int(passed), "reason": "Compared the format name."})
        elif "Summarize the supplied historical conversation" in system:
            reference = re.search(r"Reference: ([A-Za-z0-9-]+)", all_text)
            if reference:
                answer = reference.group()
        elif "original reference" in json.dumps(messages[-1]["content"]):
            reference = re.search(r"Reference: ([A-Za-z0-9-]+)", all_text)
            if reference:
                answer = reference[1]
        elif "requested document format" in all_text:
            if model == "fixture-live" and "Consult the format guide." not in system:
                if CORRECTION in all_text and any(m["role"] == "tool" for m in messages):
                    answer = "markdown"
                else:
                    # Hold just this request while the user sends a real steer.
                    self.server.start_turn.set()
                    if not self.server.resume.wait(20):
                        self.send_error(408)
                        return
                    tool = ("current_time", {})
            elif "use its full lowercase name" in all_text:
                self.server.skill_reads.append(model)
                answer = "markdown"
            elif "Consult the format guide." in system and messages[-1]["role"] != "tool":
                tool = ("load_skills", {"skills": [{"skill_name": "format-guide",
                                                   "reference_paths": ["references/notes.md"]}]})
            else:
                answer = "md"
        self.respond(req, answer, tool)

    def respond(self, req, answer, tool=None, *, batch=()):
        usage = {"prompt_tokens": 120, "completion_tokens": 10, "total_tokens": 130}
        message = {"content": answer}
        reason = "stop"
        if tool:
            name, args = tool
            batch = [("call-" + name, name, args)]
        if batch:
            message = {"tool_calls": [{"id": cid, "type": "function",
                                       "function": {"name": name, "arguments": json.dumps(args)}}
                                      for cid, name, args in batch]}
            reason = "tool_calls"
        self.send_response(200)
        if req.get("stream"):
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for i, proposal in enumerate(message.get("tool_calls", [])):
                proposal["index"] = i
            self.frame(message, reason)
            self.wfile.write(("data: " + json.dumps({"choices": [], "usage": usage}) + "\n\n").encode())
            self.wfile.write(b"data: [DONE]\n\n")
        else:
            result = {"choices": [{"index": 0, "message": {"role": "assistant", **message},
                                   "finish_reason": reason}], "usage": usage}
            data = json.dumps(result).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)


def set_policy(studio, token):
    data = {"enabled": True, "mode": "SUGGEST_ONLY", "allowed_targets": ["PROMPT", "SKILL_CRYSTALLIZATION"],
            "canary_traffic_pct": 20, "min_canary_runs": 20, "max_canary_days": 30, "max_friction_rate_delta": 0.1,
            "signal_threshold": 3, "candidate_count": 2, "max_prompt_growth_pct": 15,
            "min_targeted_gain": 0.25, "max_anchor_drop": 0, "max_token_growth_pct": 200,
            "max_latency_growth_pct": 1000}
    req = urllib.request.Request(studio + "/policy", data=json.dumps(data).encode(), method="PUT",
                                 headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    with HTTP.open(req, timeout=10) as response:
        actual = json.load(response)
    check(actual == data, "owner policy limits did not survive the BFF and signed RPC")


def scenario(env, model):
    owner = env.token
    agent = env.agent_id
    neutral = env.gateway + "/v1/agent-api"
    rooms = neutral + "/sessions/"
    agent_url = neutral + "/agents/" + agent
    studio = env.bff + "/agents/" + agent + "/evolution"
    set_policy(studio, owner)
    workflows = studio + "/browser-workflows"
    check(call(workflows, token=owner) == [], "fresh Agent returned browser workflows")
    check(status(workflows, token=env.auth("other")) in (403, 404),
          "workflow statistics were available to a non-creator")

    def post(path, body):
        return call(path, data=body, token=owner, headers={"Idempotency-Key": str(uuid.uuid4())})

    def run(session, prompt):
        return post(rooms + session + "/messages", {"text": prompt})["run_id"]

    def completed(run_id):
        def query():
            s = call(neutral + "/runs/" + run_id, token=owner)["status"]
            check(s not in ("FAILED", "CANCELED", "QUARANTINED_POISON_PILL"), "turn ended in " + s)
            return s == "COMPLETED"
        until(query, "durable turn completion", seconds=35)

    for sid in (env.primary_session_id, post(agent_url + "/sessions", {})["id"]):
        model.start_turn.clear()
        model.resume.clear()
        rid = run(sid, SOURCE)
        check(model.start_turn.wait(10), "runtime did not start the authenticated source turn")
        try:
            post(rooms + sid + "/steer", {"text": CORRECTION})
        finally:
            model.resume.set()
        completed(rid)
    until(lambda: table_count(env.dsn, "SELECT count(*) FROM friction_signals WHERE kind='USER_STEER_CORRECTION'") == 2,
          "scheduler's two committed source receipts")

    operation = {"Idempotency-Key": str(uuid.uuid4())}
    trigger = call(studio + "/trigger", data={}, headers=operation, token=owner)
    cid = trigger["campaign_id"]
    retry = call(studio + "/trigger", data={}, headers=operation, token=owner)
    check(retry["campaign_id"] == cid, "retry duplicated a campaign")

    def campaign(expected):
        def find():
            row = next(r for r in call(studio + "/campaigns", token=owner) if r["campaign_id"] == cid)
            state = row["rollout_status"]
            check(state not in ("FAILED", "REJECTED"),
                  "campaign ended in " + state + ": " + row.get("reason", "") +
                  str([c.get("scorecard", {}).get("reason") for c in row.get("candidates", [])]))
            return row if state == expected else None
        return until(find, expected, seconds=90)

    proposal = campaign("PENDING_APPROVAL")
    check(call(workflows, token=owner) == [], "a reference skill appeared as a browser workflow")
    checked = check_management_cli(env.work, env.gateway, env.bff.removesuffix("/bff/v1"),
                                   owner, env.auth("other"), agent, cid)
    winner = checked["winning_version"]
    check(winner > 1 and len(proposal["harvested_case_ids"]) == 1, "inconsistent winner or duplicate regression cases")
    candidate = next(c for c in proposal["candidates"] if c.get("candidate_version") == winner)
    check(len(candidate["synthesized_skill_digests"]) == 1 and model.skill_reads.count("fixture-eval") >= 3,
          "arena did not read the synthesized CAS reference during the trials")
    score = candidate["scorecard"]
    check((score["targeted_baseline"], score["targeted_eval_score"], score["anchor_eval_score"]) == (0, 1, 1),
          "missing measured targeted gain or independent anchor grade")
    check(any(c.get("scorecard", {}).get("gate_verdict") == "REJECTED" and not c.get("candidate_version")
              for c in proposal["candidates"]), "unauthorized mutation reached a publishable version")
    check(len(model.architect_inputs) == 1 and "editor@example.net" not in str(model.architect_inputs)
          and "markdown" not in str(model.architect_inputs).lower(), "source identity or oracle entered architect inputs")
    check(post(studio + "/" + cid + "/approve", {})["rollout_status"] == "CANARY_ACTIVE", "approval failed")
    start_trial = studio + "/" + cid + "/start-trial"
    check(status(start_trial, token=env.auth("other"), data={}) in (403, 404),
          "non-creator opened comparison tasks")
    trial = post(start_trial, {})["trial"]
    check(post(start_trial, {})["trial"] == trial, "retry changed the comparison tasks or deadline")
    check(trial["deadline"] and (trial["baseline_runs"], trial["candidate_runs"]) == (0, 0),
          "comparison tasks counted as runs or omitted the rollback deadline")
    for arm, version in (("baseline", 1), ("candidate", winner)):
        room = call(env.bff + "/sessions/" + trial[arm + "_session_id"], token=owner)
        check(room["id"] != env.primary_session_id and room["agent_version"] == version
              and room["kind"] == "TASK_SUBSESSION" and room["status"] == "ACTIVE",
              "comparison task missing or bound to the wrong revision")

    sample = [post(agent_url + "/sessions", {}) for _ in range(64)]
    canaries = [s for s in sample if s["agent_version"] == winner]
    controls = [s for s in sample if s["agent_version"] == 1]
    check(canaries and controls and len(canaries) + len(controls) == len(sample), "expected both assigned cohorts")
    check(call(rooms + env.primary_session_id, token=owner)["agent_version"] == 1, "existing session moved")
    completed(run(trial["baseline_session_id"], "Confirm this control is ready."))
    canary_run = run(trial["candidate_session_id"], "What is the requested document format for this project?")
    completed(canary_run)
    check("fixture-live" in model.skill_reads, "live canary did not read the same CAS reference")
    run_uuid = str(uuid.UUID(canary_run))
    # Finish projecting the terminal receipt first. This makes the signal's
    # source timestamp the feedback transaction's observed_at in PostgreSQL.
    until(lambda: table_count(env.dsn, f"SELECT count(*) FROM evolution_run_outcomes WHERE run_id='{run_uuid}'") == 1,
          "terminal canary receipt projected before owner feedback")
    def both_projected():
        evidence = campaign("CANARY_ACTIVE")["trial"]
        return evidence["baseline_runs"] == 1 and evidence["candidate_runs"] == 1

    until(both_projected, "one terminal run in each comparison arm")
    feedback = neutral + "/runs/" + canary_run + "/feedback"
    check(status(feedback, token=env.auth("other"), data={"rating": "negative"}) in (403, 404),
          "foreign owner supplied feedback")
    started = time.monotonic_ns()
    check(status(feedback, token=owner, data={"rating": "negative"}) == 204, "owner rating failed")
    reverted = campaign("ROLLED_BACK")
    visible_ms = (time.monotonic_ns() - started) / 1_000_000
    check(reverted["reason"], "rollback lacked an audit reason")
    check(status(feedback, token=owner, data={"rating": "negative"}) == 204, "rating retry failed")
    # Both fields are written with the same database clock inside their
    # respective transactions. They are row timestamps, not WAL commit times.
    campaign_uuid = str(uuid.UUID(cid))
    database_us = table_count(env.dsn, f"""
        SELECT round(extract(epoch FROM (c.updated_at - s.created_at)) * 1000000)::bigint
        FROM evolution_campaigns c JOIN friction_signals s USING (agent_id, user_id)
        WHERE c.id='{campaign_uuid}' AND c.status='ROLLED_BACK' AND s.run_id='{run_uuid}'
          AND s.kind='EXPLICIT_NEGATIVE_FEEDBACK'
    """)
    check(all(post(agent_url + "/sessions", {})["agent_version"] == 1 for _ in range(32)),
          "new sessions were admitted to the rolled-back cohort")
    original_canary = str(uuid.UUID(canaries[0]["id"]))
    check(table_count(env.dsn, f"SELECT evolution_version FROM sessions WHERE id='{original_canary}'") == winner,
          "rollback erased the historical session assignment")
    check(call(rooms + original_canary, token=owner)["agent_version"] == 1,
          "an existing session could still execute a rolled-back revision")
    check(call(rooms + trial["candidate_session_id"], token=owner)["agent_version"] == 1
          and status(start_trial, token=owner, data={}) == 409,
          "trial access ignored rollback")
    print(f"target 0→1, anchor 1, security 1; {len(canaries)}/{len(sample)} new sessions pinned to v{winner}; "
          "watchdog rolled back; 32/32 subsequent sessions used v1", flush=True)
    print(f"Feedback source row to rollback row: {database_us / 1000:.3f} ms (PostgreSQL clock). "
          f"Feedback request start to first BFF-visible rollback: {visible_ms:.3f} ms "
          "(monotonic upper bound, 25 ms between unsuccessful polls).", flush=True)


def configure(role, config, _env):
    if role == "evolved":
        providers = config["providers"]
        providers["endpoints"]["judge"] = {**providers["endpoints"]["chat"], "model": "fixture-judge"}
        providers["routes"]["eval.judge"] = ["judge"]


if __name__ == "__main__":
    version = {"system_prompt": BASE_PROMPT, "harness_defaults": {"max_steps": 12},
               "tool_policy": {"always_loaded_tools": ["current_time", "load_skills"]},
               "sandbox_policy": "EPHEMERAL_ONLY"}
    with listen(ModelFixture, start_turn=threading.Event(), resume=threading.Event(),
                architect_inputs=[], skill_reads=[]) as model, evolution_stack(model, agent_version=version, configure=configure) as env:
        scenario(env, model)
