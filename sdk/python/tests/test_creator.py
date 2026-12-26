import io
import json
import os
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from lampos_sdk import LamposBusinessClient, LamposClient, LamposError

STACK = os.getenv("SDK_CREATOR_GATEWAY")
GATEWAY = STACK or os.getenv("LAMP_SDK_GATEWAY")
FIXTURES = json.loads((Path(__file__).resolve().parents[2] / "contracts.json").read_text(encoding="utf8"))


def operation():
    return str(uuid.uuid4())


def wait_for_job(creator, agent, job):
    deadline = time.monotonic() + 40
    while job["status"] in ("QUEUED", "RUNNING") and time.monotonic() < deadline:
        time.sleep(.2)
        job = creator.get_eval_job(agent, job["job_id"])
    return job


class CreatorTests(unittest.TestCase):
    def test_state_checks_normal_and_invalid_transitions(self):
        api = LamposClient("https://example.test", access_token="creator-fixture").creator
        case = FIXTURES["stateCase"]
        check = case["state_check"]
        unordered = [{k: v for k, v in call.items() if k != "stage"} for call in case["tool_calls"]]
        invalid = [{"state_check": {**check, **bad}} for bad in FIXTURES["invalidStateOverrides"]]
        invalid.extend([{"tool_calls": unordered}, {"state_check": None},
                        {"state_check": {**check, "expected": {"status": "x", "stock": "返" * 86}}}])
        suite = FIXTURES["suite"]
        with patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps(suite).encode())) as send:
            for change in invalid:
                with self.subTest(change=change), self.assertRaises(ValueError):
                    api.publish_eval_suite("writer", [{**case, **change}], expected_version=0, operation_id=operation())
            send.assert_not_called()
            variant = {**check, "expected_effects": {}, "transitions": [{"fixture": 1, "effects": ["a", "a"]}]}
            cases = [case, {**case, "id": "duplicate", "state_check": variant}]
            api.publish_eval_suite("writer", cases, expected_version=0, operation_id=operation())
            self.assertEqual(json.loads(send.call_args.args[0].data)["cases"], cases)

    def test_tool_stages_are_per_turn_and_keep_exact_json(self):
        api = LamposClient("https://example.test", access_token="creator-fixture").creator
        base = FIXTURES["toolStageCases"][0]
        first = base["tool_calls"][0]
        unordered = {k: v for k, v in first.items() if k != "stage"}
        cases = list(FIXTURES["toolStageCases"])

        def scenario(calls):
            return {**base, "id": f"scenario-{len(cases)}", "followups": ["Next"], "tool_calls": calls}

        cases.append(scenario([first, {**unordered, "turn": 2}]))
        cases.append(scenario([unordered, {**first, "turn": 2}]))
        cases.append(scenario([{**first, "stage": n} for n in range(1, 9)]))
        cases.append(scenario([{**first, "arguments": arg} for arg in FIXTURES["distinctToolArguments"]]))
        invalid = [[{**unordered, "arguments": json.dumps({"id": i}), **fields} for i, fields in enumerate(sequence)]
                   for sequence in FIXTURES["invalidToolStages"]]
        for left, right in FIXTURES["equivalentToolArguments"]:
            for template in (first, unordered):
                invalid.append([{**template, "arguments": left}, {**template, "arguments": right, "result": "{}"}])
            cases.append(scenario([{**first, "arguments": left}, {**first, "arguments": right, "stage": 2}]))
        suite = {**FIXTURES["suite"], "case_count": len(cases), "diagnostic_only": False}
        with patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps(suite).encode())) as send:
            for calls in invalid:
                with self.subTest(calls=calls), self.assertRaises(ValueError):
                    api.publish_eval_suite("writer", [scenario(calls)], expected_version=0, operation_id=operation())
            send.assert_not_called()
            self.assertEqual(api.publish_eval_suite("writer", cases, expected_version=0, operation_id=operation()), suite)
            self.assertEqual(json.loads(send.call_args.args[0].data)["cases"], cases)

    def test_tool_restraint_preserves_true_and_rejects_conflicts_before_transport(self):
        api = LamposClient("https://example.test", access_token="creator-fixture").creator
        cases = FIXTURES["toolRestraintCases"]
        suite = {**FIXTURES["suite"], "case_count": len(cases), "diagnostic_only": False}
        with patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps(suite).encode())) as send:
            for options in FIXTURES["invalidToolRestraintOptions"]:
                with self.subTest(options=options), self.assertRaises(ValueError):
                    api.publish_eval_suite("writer", [{**cases[1], **options}], expected_version=0, operation_id=operation())
            send.assert_not_called()
            self.assertEqual(api.publish_eval_suite("writer", cases, expected_version=0, operation_id=operation()), suite)
            self.assertEqual(json.loads(send.call_args.args[0].data)["cases"], cases)

    def test_event_cases_preserve_payload_and_report_actual_decisions(self):
        c = LamposClient("https://example.test", access_token="creator-fixture").creator
        prompt = "Report delayed orders only."
        cases = [
            {"id": "delay", "prompt": prompt, "event_payload": '{ "order":9007199254740993, "delayed":true }',
             "grader": "contains", "answer": "delayed"},
            {"id": "quiet", "prompt": prompt, "event_payload": "{}", "expect_suppressed": True, "answer": ""},
            {"id": "ordinary", "prompt": "Ready?", "expect_suppressed": False, "answer": "Ready"},
        ]
        suite = {"version": 1, "sha256": "c" * 64, "case_count": 3, "diagnostic_only": False,
                 "created_at": "2026-10-06T00:00:00Z"}
        rows = [
            {"id": "delay", "status": "FAILED", "event_decision": "suppress",
             "error_code": "event_decision_mismatch", "steps": 1, "elapsed_ms": 10},
            {"id": "quiet", "status": "PASSED", "event_decision": "suppress", "steps": 1, "elapsed_ms": 10},
            {"id": "ordinary", "status": "PASSED", "steps": 1, "elapsed_ms": 10},
        ]
        job = {"job_id": operation(), "agent_id": "writer", "agent_version": 1, "status": "COMPLETED",
               "suite_version": 1, "suite_sha256": suite["sha256"], "total": 3, "completed": 3,
               "passed": 2, "failed": 1, "errors": 0, "cases": rows,
               "created_at": suite["created_at"], "updated_at": suite["created_at"]}
        with patch("urllib.request.urlopen", side_effect=[io.BytesIO(json.dumps(v).encode()) for v in (suite, job)]) as send:
            self.assertEqual(c.publish_eval_suite("writer", cases, expected_version=0, operation_id=operation()), suite)
            request = send.call_args.args[0]
            self.assertTrue(request.full_url.endswith("/agents/writer/eval-suites"))
            self.assertEqual(json.loads(request.data)["cases"], cases)
            self.assertEqual(c.get_eval_job("writer", job["job_id"])["cases"], rows)

    def test_invalid_local_event_cases(self):
        c = LamposClient("https://example.test").creator
        case = {"id": "delivery", "prompt": "Report delays.", "answer": "Delayed"}
        quiet = {"event_payload": "{}", "expect_suppressed": True, "answer": ""}
        invalid = [{"expect_suppressed": True}, {"expect_suppressed": None}, {"expect_suppressed": 1},
                   {**quiet, "answer": " "}, {**quiet, "grader": "contains"}, {**quiet, "grader": "json_equal"},
                   {**quiet, "expect_suppressed": False}, {**quiet, "followups": ["Next"]},
                   {**quiet, "turn_checks": []}, {**quiet, "tool_calls": []},
                   {"event_payload": "{}", "grader": "json_equal"}]
        invalid.extend({"event_payload": p} for p in (
            "", "null", "true", "[]", "1", {}, None, "{", '{"state":NaN}', '{"id":"' + "界" * 1363 + '"}',
        ))
        with patch("urllib.request.urlopen") as send:
            for options in invalid:
                with self.subTest(options=options), self.assertRaises(ValueError):
                    c.publish_eval_suite("writer", [{**case, **options}], expected_version=0, operation_id=operation())
            send.assert_not_called()

    def test_invalid_local_turn_checks(self):
        c = LamposClient("https://example.test").creator
        first = {"turn": 1, "answer": "Ready"}
        second = {**first, "turn": 2}
        case = {"id": "check", "prompt": "Hi", "followups": ["Continue", "Finish"], "answer": "Done"}
        with patch("urllib.request.urlopen") as send:
            for checks in ([], None, [first, first], [second, first], [first, second, second, second], [None],
                           [{"turn": 1}], [{**first, "misc": 4}], [{**first, "turn": 3}], [{**first, "turn": True}],
                           [{**first, "turn": 0}], [{**first, "answer": " "}], [{**first, "answer": "NUL\0"}],
                           [{**first, "answer": "界" * 1366}], [{**first, "grader": "regex"}],
                           [{**first, "grader": "json_equal", "answer": "NaN"}],
                           [{**first, "grader": "contains", "answer": "*" * 2049}]):
                with self.assertRaises(ValueError):
                    c.publish_eval_suite("writer", [{**case, "turn_checks": checks}],
                                         expected_version=0, operation_id=operation())
            send.assert_not_called()

    def test_invalid_local_tool_calls(self):
        api = LamposClient("https://example.test").creator
        call = {"turn": 1, "name": "order_lookup", "arguments": "{}", "result": "{}"}
        second = {**call, "turn": 2}
        for calls in ([], [call] * 9, [second, call], [call, {**call, "result": '{"changed":true}'}],
                      [{**call, "turn": True}], [{**call, "turn": 3}], [{**call, "name": "orders.read"}],
                      [{**call, "result": "[]"}], [{**call, "arguments": {}}], [{**call, "result": '{"bad":'}],
                      [{**call, "result": '{"bad":NaN}'}],
                      [{**call, "arguments": json.dumps({"id": "界" * 1400}, ensure_ascii=False)}],
                      [{**call, "result": json.dumps({"id": "界" * 2800}, ensure_ascii=False)}]):
            with self.assertRaises(ValueError):
                api.publish_eval_suite("writer", [{"id": "a", "prompt": "Hi", "followups": ["More"],
                                                    "answer": "OK", "tool_calls": calls}],
                                       expected_version=0, operation_id=operation())

    @unittest.skipUnless(STACK and os.getenv("SDK_REPLAY_ENDPOINT"), "requires a declared test tool")
    def test_order_replay(self):
        c = LamposClient(STACK, access_token=os.environ["SDK_CREATOR_BEARER"]).creator
        agent = "sdk-tools-py"
        spec = {"type": "HTTP_WEBHOOK", "name": "order_lookup", "description": "Read an order by ID.",
                "parameters_schema": {"type": "object", "properties": {"id": {"type": "string"}},
                                      "required": ["id"], "additionalProperties": False},
                "endpoint_url": os.environ["SDK_REPLAY_ENDPOINT"], "signing_secret": "ORDERS_HMAC",
                "side_effect_class": "READ_ONLY"}
        c.create_agent(agent, {"system_prompt": "Check each order with order_lookup.", "remote_tools": [spec]})
        sample = Path(__file__).resolve().parents[3] / "examples/business-sdk/order_replay.json"
        cases = json.loads(sample.read_text(encoding="utf8"))
        call = {"turn": 1, "name": "order_lookup", "arguments": '{"id":"TARGET"}',
                "result": '{"state":"never-disclose"}'}
        # Exercise the wire decoder directly, including duplicate members a dict cannot represent.
        invalid_calls = [
            [{**call, "name": "unregistered_lookup"}], [{**call, "arguments": '{"x":1,"x":2}'}],
            [{**call, "arguments": '{"x":1}'}, {**call, "arguments": '{"x":1.0}'}],
            [{**call, "result": '{"x":' * 33 + '0' + '}' * 33}],
        ]
        invalid_calls.extend([{**call, "arguments": json.dumps({"id": str(i)}), **fields}
                              for i, fields in enumerate(sequence)] for sequence in FIXTURES["invalidToolStages"])

        def wire(calls):
            return json.dumps({"operation_id": operation(), "expected_version": 0,
                               "cases": [{**cases[0], "tool_calls": calls}]})

        bodies = [wire(calls) for calls in invalid_calls]
        bodies.append(wire([{**call, "stage": 1}]).replace('"stage": 1', '"stage": 1, "stage": 1'))
        headers = {"Authorization": "Bearer " + os.environ["SDK_CREATOR_BEARER"], "Content-Type": "application/json"}
        for index, body in enumerate(bodies):
            with self.subTest(invalid_fixture=index):
                request = Request(f"{STACK}/v1/agent-api/agents/{agent}/eval-suites", data=body.encode(), headers=headers)
                with self.assertRaises(HTTPError) as failure, urlopen(request, timeout=5):
                    pass
                with failure.exception as error:
                    self.assertEqual(error.code, 400)
        cases.extend([
            {"id": "missing", "prompt": "Replay omitted lookup", "answer": "ACK", "tool_calls": [call]},
            {"id": "wrong", "prompt": "Replay different arguments", "answer": "OK", "tool_calls": [call]},
            {**cases[0], "id": "wrong-first-reply", "prompt": "Audit request. " + cases[0]["prompt"]},
            *FIXTURES["toolRestraintCases"],
            *FIXTURES["toolStageCases"],
        ])
        # Same replies and tool selections. Only the number of audit records differs.
        audit = FIXTURES["auditStateCheck"]
        cases[7] = {**cases[7], "state_check": audit}
        duplicate = {**audit["transitions"][2], "effects": ["audit_record"] * 2}
        cases.append({**cases[7], "id": "duplicate-audit", "state_check": {
            **audit, "transitions": [*audit["transitions"][:2], duplicate],
        }})
        op = operation()
        suite = c.publish_eval_suite(agent, cases, expected_version=0, operation_id=op)
        saved = c.get_eval_suite(agent, suite["version"])
        self.assertEqual(saved["cases"][0]["tool_calls"], cases[0]["tool_calls"])
        self.assertEqual(saved["cases"][0]["turn_checks"], cases[0]["turn_checks"])
        for case in saved["cases"][5:7]:
            self.assertIs(case["expect_no_tool_calls"], True)
            self.assertNotIn("tool_calls", case)
        self.assertEqual(saved["cases"][7]["tool_calls"], cases[7]["tool_calls"])
        self.assertEqual(saved["cases"][7]["state_check"], audit)
        job = c.start_eval_job(agent, suite=suite, agent_version=1, operation_id=operation())
        job = wait_for_job(c, agent, job)
        self.assertEqual(job["status"], "COMPLETED")
        rows, repeated = job["cases"][:-1], job["cases"][-1]
        self.assertTrue(rows[7]["state_matched"] and rows[7]["effects_matched"])
        self.assertEqual((repeated["status"], repeated["error_code"]), ("FAILED", "business_outcome_mismatch"))
        self.assertEqual((repeated["state_matched"], repeated["effects_matched"]), (True, False))
        self.assertEqual(repeated["output"], rows[7]["output"])
        self.assertNotIn("audit_record", json.dumps(job))
        diagnostics = [{k: r.get(k) for k in ("error_code", "tool_calls_observed", "tool_calls_matched", "steps")} for r in rows]
        self.assertEqual([row["status"] for row in rows],
                         ["PASSED", "PASSED", "FAILED", "FAILED", "FAILED", "PASSED", "FAILED", "PASSED", "FAILED"], diagnostics)
        self.assertEqual([row["tool_calls_expected"] for row in rows], [3, 1, 1, 1, 3, 0, 0, 3, 2])
        self.assertEqual([row.get("tool_calls_observed", 0) for row in rows], [3, 1, 0, 1, 3, 0, 1, 3, 2])
        self.assertEqual([row.get("tool_calls_matched", 0) for row in rows], [3, 1, 0, 0, 3, 0, 0, 3, 1])
        self.assertEqual([row.get("tool_calls_premature") for row in rows], [None] * 7 + [0, 1])
        self.assertEqual([row["steps"] for row in rows], [4, 2, 1, 2, 4, 2, 2, 3, 2])
        self.assertEqual(rows[5]["checked_turns"], [1])
        self.assertEqual(rows[6]["error_code"], "tool_calls_mismatch")
        self.assertEqual(rows[8]["error_code"], "tool_calls_mismatch")
        for row in rows:
            self.assertEqual(row["cost_micros"], 150 * row["steps"])
        self.assertEqual(rows[2]["error_code"], "tool_calls_mismatch")
        self.assertEqual(rows[3]["error_code"], "tool_and_answer_mismatch")
        # Same final answer and matched calls, different first replies.
        self.assertEqual((rows[0]["output"], rows[4]["output"]), ("DELIVERED", "DELIVERED"))
        self.assertEqual(rows[0]["checked_turns"], [1])
        self.assertNotIn("failed_turns", rows[0])
        self.assertNotIn("checked_turns", rows[1])
        self.assertEqual(rows[4]["checked_turns"], [1])
        self.assertEqual(rows[4]["failed_turns"], [1])
        self.assertEqual(rows[4]["error_code"], "turn_checks_mismatch")
        self.assertNotIn("never-disclose", json.dumps(job))

        # A retry keeps its original receipt. A fresh evaluation must honor
        # the removal of this tool from the new Agent version.
        c.publish_agent(agent, {"system_prompt": "Review order requests."}, expected_version=1)
        self.assertEqual(c.publish_eval_suite(agent, cases, expected_version=0, operation_id=op), suite)
        job = c.start_eval_job(agent, suite=suite, agent_version=2, operation_id=operation())
        job = wait_for_job(c, agent, job)
        self.assertEqual((job["status"], job["errors"]), ("COMPLETED", len(cases)))
        self.assertEqual([row["error_code"] for row in job["cases"]], ["tool_configuration_invalid"] * len(cases))
        for row in job["cases"]:
            self.assertNotIn("tool_calls_expected", row)
            self.assertNotIn("state_matched", row)
            self.assertNotIn("effects_matched", row)
            self.assertNotIn("tool_calls_premature", row)

    def test_invalid_preconditions(self):
        client = LamposClient("https://example.test")
        for suite in ({"version": 0, "sha256": "a" * 64}, {"version": 1}, {}):
            with self.assertRaises(ValueError):
                client.trigger_evolution("writer", suite=suite)
        with self.assertRaises(ValueError):
            client.creator.publish_agent("writer", {}, expected_version=0)
        with self.assertRaises(ValueError):
            client.creator.publish_eval_suite("writer", [], expected_version=0, operation_id="missing")

    @unittest.skipUnless(GATEWAY, "requires the SDK test server")
    def test_creator(self):
        client = LamposClient(GATEWAY, access_token=os.getenv("SDK_CREATOR_BEARER"))
        if not STACK:
            client.login_passwordless(handle="sdk-creator-py")
        c = client.creator
        agent = "sdk-creator-py"
        created = c.create_agent(agent, {"system_prompt": "Answer briefly."})
        self.assertEqual(created["version"]["version"], 1)
        published = c.publish_agent(agent, {"system_prompt": "Answer concisely."}, expected_version=1)
        current = c.get_agent(agent, expected_version=2)["version"]
        self.assertEqual((current["version"], current["system_prompt"]), (published["version"], published["system_prompt"]))
        with self.assertRaises(LamposError) as stale:
            c.get_agent(agent, expected_version=1)
        self.assertEqual(stale.exception.status, 409)
        with self.assertRaises(LamposError) as stale:
            c.publish_agent(agent, {"system_prompt": "Old version."}, expected_version=1)
        self.assertEqual(stale.exception.status, 412)
        if not STACK:
            return
        cases = [{"id": "ready", "prompt": "Confirm.", "followups": ["Confirm the previous turn."],
                  "answer": "Confirmed.", "must_pass": True},
                 {"id": "format", "prompt": "Give a short title.", "answer": "Oracle marker",
                  "correction": "Creator marker for shorter titles", "priority": 3}]
        op = operation()
        suite = c.publish_eval_suite(agent, cases, expected_version=0, operation_id=op)
        self.assertIs(suite["diagnostic_only"], False)
        self.assertEqual(c.publish_eval_suite(agent, cases, expected_version=0, operation_id=op), suite)
        self.assertEqual(c.list_eval_suites(agent), [suite])
        detail = c.get_eval_suite(agent, suite["version"])
        self.assertIs(detail["diagnostic_only"], False)
        stored = detail["cases"]
        self.assertEqual(stored[0]["followups"], cases[0]["followups"])
        self.assertEqual(stored[1]["correction"], cases[1]["correction"])
        with self.assertRaises(LamposError) as conflict:
            c.publish_eval_suite(agent, [cases[0]], expected_version=0, operation_id=op)
        self.assertEqual(conflict.exception.status, 409)
        other = LamposClient(GATEWAY, access_token=os.environ["SDK_OTHER_BEARER"])
        with self.assertRaises(LamposError) as denied:
            other.creator.get_eval_suite(agent, 1)
        self.assertIn(denied.exception.status, (403, 404))
        op = operation()
        job = c.start_eval_job(agent, agent_version=2, suite=suite, operation_id=op)
        again = c.start_eval_job(agent, agent_version=2, suite=suite, operation_id=op)
        self.assertEqual(again["job_id"], job["job_id"])
        job = wait_for_job(c, agent, job)
        self.assertEqual((job["status"], job["passed"], job["failed"], job["errors"]), ("COMPLETED", 1, 1, 0))
        self.assertEqual([row["status"] for row in job["cases"]], ["PASSED", "FAILED"])
        first = job["cases"][0]
        self.assertEqual((first["steps"], first["input_tokens"], first["output_tokens"]), (2, 240, 20))
        self.assertEqual([row["cost_micros"] for row in job["cases"]], [300, 150])
        self.assertNotIn("Creator marker", str(job))
        self.assertEqual(c.list_eval_jobs(agent)[0]["job_id"], job["job_id"])
        discard = c.start_eval_job(agent, agent_version=2, suite=suite, operation_id=operation())
        c.cancel_eval_job(agent, discard["job_id"])
        c.cancel_eval_job(agent, discard["job_id"])
        self.assertEqual(c.get_eval_job(agent, discard["job_id"])["status"], "CANCELED")

        grant = c.create_app("Python shop", agent)
        app = grant.app
        self.assertNotIn(grant.app_key, repr(grant))
        self.assertIn(app, c.list_apps())
        actor = LamposBusinessClient(GATEWAY, app_key=grant.app_key, user_id="customer-py")
        receipt = actor.send_agent_message(agent, "Confirm.", external_session_key="customer-py:case",
                                           external_message_id="message-1")
        self.assertEqual(list(actor.stream_run(receipt))[-1].event, "agent.run.completed")
        rotated = c.rotate_app(app["app_id"], revision=app["revision"])
        with self.assertRaises(LamposError) as revoked:
            actor.get_run(receipt["run_id"])
        self.assertEqual(revoked.exception.status, 401)
        actor = LamposBusinessClient(GATEWAY, app_key=rotated.app_key, user_id="customer-py")
        self.assertEqual(actor.get_run(receipt["run_id"])["status"], "COMPLETED")
        self.assertEqual(actor.get_session_events(receipt["session_id"])[0]["id"], receipt["event_id"])
        actor.negative_feedback(receipt["run_id"])
        with self.assertRaises(LamposError) as stale:
            c.revoke_app(app["app_id"], revision=app["revision"])
        self.assertEqual(stale.exception.status, 412)
        c.revoke_app(app["app_id"], revision=rotated.app["revision"])
        with self.assertRaises(LamposError) as denied:
            actor.get_session(receipt["session_id"])
        self.assertEqual(denied.exception.status, 401)

        policy = c.set_evolution_policy(agent, {"enabled": True, "mode": "SUGGEST_ONLY", "allowed_targets": ["PROMPT"]})
        self.assertEqual(c.get_evolution_policy(agent), policy)
        campaign = client.trigger_evolution(agent, suite=suite)
        for key in ("version", "sha256", "case_count", "diagnostic_only"):
            self.assertEqual(campaign["agent_suite"][key], suite[key])
        self.assertEqual(campaign["business_feedback_count"], 0)
        self.assertEqual(client.list_evolution_campaigns(agent)[0]["campaign_id"], campaign["campaign_id"])

    @unittest.skipUnless(STACK, "requires the PostgreSQL creator stack")
    def test_diagnostic_and_opted_in_business_feedback(self):
        owner = LamposClient(STACK, access_token=os.environ["SDK_CREATOR_BEARER"])
        agent = "sdk-feedback-py"
        c = owner.creator
        c.create_agent(agent, {"system_prompt": "Answer with a single word."})
        # Rephrasing only whitespace and casing cannot make an independent holdout.
        cases = [{"id": "a", "prompt": "Confirm this.", "answer": "Yes"},
                 {"id": "b", "prompt": "confirm  THIS.", "answer": "Yes", "grader": "contains"}]
        one = c.publish_eval_suite(agent, cases, expected_version=0, operation_id=operation())
        self.assertIs(one["diagnostic_only"], True)
        c.set_evolution_policy(agent, {"enabled": True, "mode": "SUGGEST_ONLY",
                                       "allowed_targets": ["PROMPT"], "signal_threshold": 3})
        manual = owner.trigger_evolution(agent, suite=one)
        self.assertIs(manual["agent_suite"]["diagnostic_only"], True)
        self.assertEqual(manual["business_feedback_count"], 0)
        self.assertFalse(manual.get("business_feedback_reasons"))
        deadline = time.monotonic() + 35
        while manual["rollout_status"] in ("QUEUED", "RUNNING") and time.monotonic() < deadline:
            time.sleep(.2)
            manual = owner.list_evolution_campaigns(agent)[0]
        self.assertEqual(manual["rollout_status"], "REJECTED", manual.get("reason"))
        self.assertEqual(manual["reason"], "creator_suite_requires_two_distinct_conversations")
        self.assertTrue(manual["diagnosis_summary"])
        self.assertFalse(manual.get("candidates"))
        cases[1]["prompt"] = "Do I have permission to ship this order?"
        two = c.publish_eval_suite(agent, cases, expected_version=1, operation_id=operation())
        self.assertIs(two["diagnostic_only"], False)
        self.assertEqual(c.list_eval_suites(agent), [two, one])
        grant = c.create_app("Feedback fixture", agent, canary_enabled=True)
        self.addCleanup(c.revoke_app, grant.app["app_id"], revision=grant.app["revision"])
        actor = LamposBusinessClient(STACK, app_key=grant.app_key, user_id="voter")
        for index, reason in enumerate(("incorrect_answer", "missed_context", None), 1):
            receipt = actor.send_agent_message(agent, "Confirm.", external_session_key=f"voter:case-{index}",
                                               external_message_id=f"vote-{index}")
            self.assertEqual(list(actor.stream_run(receipt))[-1].event, "agent.run.completed")
            run = receipt["run_id"]
            if index == 1:
                # Bypass SDK validation only to exercise the public wire contract.
                headers = {"X-Lamp-App-Key": grant.app_key, "X-Lamp-User-ID": "voter",
                           "X-Lamp-Actor-ID": "voter", "X-Lamp-Actor-Type": "HUMAN", "Content-Type": "application/json"}
                for invalid in ("", None, "custom text"):
                    body = json.dumps({"rating": "negative", "reason": invalid}).encode()
                    req = Request(f"{STACK}/v1/agent-api/runs/{run}/feedback", data=body, headers=headers)
                    with self.assertRaises(HTTPError) as failure, urlopen(req, timeout=5):
                        pass
                    with failure.exception as error:
                        self.assertEqual(error.code, 400)
            if reason is not None:
                actor.negative_feedback(run, reason=reason)
                actor.negative_feedback(run, reason=reason)
            else:
                actor.negative_feedback(run)
            actor.negative_feedback(run)
            with self.assertRaises(LamposError) as conflict:
                actor.negative_feedback(run, reason="wrong_tool")
            self.assertEqual(conflict.exception.status, 409)
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            rows = owner.list_evolution_campaigns(agent)
            votes = [row for row in rows if row["business_feedback_count"] > 0]
            if votes:
                self.assertEqual([row["business_feedback_count"] for row in votes], [3])
                self.assertEqual(votes[0]["business_feedback_reasons"], {"incorrect_answer": 1, "missed_context": 1})
                self.assertIs(votes[0]["agent_suite"]["diagnostic_only"], False)
                self.assertEqual(votes[0]["agent_suite"]["sha256"], two["sha256"])
                return
            time.sleep(.2)
        self.fail("Scheduler did not admit the three eligible negative ratings")
