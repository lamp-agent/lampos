import io
import json
import os
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone
from email.message import Message
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from lampos_sdk import FEEDBACK_REASONS, LamposBusinessClient, LamposClient, LamposError

FIXTURE = json.loads((Path(__file__).resolve().parents[2] / "contracts.json").read_text(encoding="utf8"))
LIVE = os.getenv("LAMP_SDK_GATEWAY")


class Response(io.BytesIO):
    def __init__(self, data=b"{}", mime="application/json"):
        super().__init__(data)
        self.status = 200
        self.headers = Message()
        self.headers["Content-Type"] = mime


class CalendarPrepTests(unittest.TestCase):
    def setUp(self):
        self.client = LamposClient("http://localhost", access_token="fixture")
        self.case = FIXTURE["calendarPrep"]
        self.spec, self.item = self.case["spec"], self.case["pending"]
        self.trigger = {**self.spec, **self.case["metadata"]}

    @staticmethod
    def reply(row, status=200):
        response = Response(json.dumps(row).encode() if row is not None else b"")
        response.status = status
        return response

    def test_personal_schedule_lifecycle(self):
        trigger = self.trigger
        path = "/triggers/" + trigger["id"]
        edited = {**self.spec, "cron": "*/10 * * * *"}
        replacement = {**trigger, **edited, "revision": 2}
        calls = [
            ("POST", "/triggers", None, self.spec, 201, trigger),
            ("GET", path, None, None, 200, trigger),
            ("PUT", path, '"1"', edited, 200, replacement),
            ("DELETE", path, '"2"', None, 204, None),
        ]

        def send(req, timeout):
            method, route, rev, body, status, result = calls.pop(0)
            self.assertEqual((req.get_method(), req.selector), (method, "/v1/agent-api" + route))
            self.assertEqual(req.get_header("Authorization"), "Bearer fixture")
            self.assertEqual(req.get_header("If-match"), rev)
            self.assertEqual(json.loads(req.data) if req.data else None, body)
            return self.reply(result, status)

        with patch("urllib.request.urlopen", send):
            self.assertEqual(self.client.create_calendar_prep_trigger(self.spec), trigger)
            self.assertEqual(self.client.get_calendar_prep_trigger(trigger["id"]), trigger)
            self.assertEqual(self.client.replace_calendar_prep_trigger(trigger["id"], edited, revision=1), replacement)
            self.client.cancel_calendar_prep_trigger(trigger["id"], revision=2)
        self.assertFalse(calls)

    def test_paused_check_uses_current_revision_to_reconnect(self):
        paused = {**self.trigger, "revision": 2, "pause_reason": "CONNECTION_UNAVAILABLE"}
        paused.pop("next_fire_at")
        updated = {**self.spec, "snapshot": {**self.spec["snapshot"], "prep_connection_id": FIXTURE["session"]}}
        active = {**self.trigger, **updated, "revision": 3}
        with patch("urllib.request.urlopen") as send:
            send.return_value = self.reply(paused)
            current = self.client.get_calendar_prep_trigger(paused["id"])
            self.assertEqual(current, paused)
            send.return_value = self.reply(active)
            self.assertEqual(self.client.replace_calendar_prep_trigger(
                current["id"], updated, revision=current["revision"]), active)
            self.assertEqual(send.call_args.args[0].get_header("If-match"), '"2"')
            for bad in ({"next_fire_at": self.trigger["next_fire_at"]}, {"status": "CANCELED"}, {"pause_reason": "OTHER"}):
                send.return_value = self.reply({**paused, **bad})
                with self.assertRaises(LamposError):
                    self.client.get_calendar_prep_trigger(paused["id"])

    def test_binding_errors(self):
        snap = self.spec["snapshot"]
        with patch("urllib.request.urlopen") as send:
            for change in ({"kind": "EVENT_STREAM"}, {"snapshot": None}, {"cron": "bad"}, {"fire_at": "now"},
                           {"pause_reason": "CONNECTION_UNAVAILABLE"},
                           {"snapshot": {**snap, "prep_connection_id": snap["connection_id"].upper()}},
                           {"snapshot": {**snap, "kind": "google_calendar_next_24h"}},
                           {"snapshot": {**snap, "prep_connection_id": None}}, {"snapshot": {**snap, "url": "custom"}}):
                with self.assertRaises(ValueError):
                    self.client.create_calendar_prep_trigger({**self.spec, **change})
            with self.assertRaises(ValueError):
                self.client.cancel_calendar_prep_trigger(self.trigger["id"], revision=0)
            send.assert_not_called()
            for field in ({"snapshot": {**snap, "connection_id": FIXTURE["session"]}}, {"signed_events": True},
                          {"session_id": FIXTURE["session"]}, {"agent_id": "other"}, {"revision": 0}):
                send.return_value = self.reply({**self.trigger, **field}, 201)
                with self.assertRaises(LamposError):
                    self.client.create_calendar_prep_trigger(self.spec)

    def test_approval_and_verification_are_separate(self):
        run, item = self.case["execution_run_id"], self.item
        approved = {**item, "status": "APPROVED", "approval_run_id": run}
        with patch("urllib.request.urlopen") as send:
            send.return_value = self.reply({"items": [item]})
            self.assertEqual(self.client.list_inbox(status="PENDING_APPROVAL")["items"], [item])
            later = {**item, "draft_payload": {**item["draft_payload"], "previous_start": "2026-04-03T09:45:00Z",
                                               "shift_minutes": 30}}
            later.pop("target_account_label")
            send.return_value = self.reply({"items": [later]})
            self.assertEqual(self.client.list_inbox()["items"], [later])
            for status in self.case["statuses"]:
                receipt = {"item": {**approved, "execution_status": status},
                           "session_id": item["session_id"], "execution_run_id": run}
                send.return_value = self.reply(receipt, 202)
                self.assertEqual(self.client.approve_inbox_item(
                    item["item_id"], item["action_hash"], idempotency_key="approve"), receipt)
                req = send.call_args.args[0]
                self.assertEqual(req.selector, "/v1/agent-api/inbox/" + item["item_id"] + "/approve")
                self.assertEqual(json.loads(req.data), {"expected_action_hash": item["action_hash"]})
                self.assertEqual(req.get_header("Idempotency-key"), "approve")
            send.return_value = self.reply({**receipt, "item": approved}, 202)
            with self.assertRaises(LamposError):
                self.client.approve_inbox_item(item["item_id"], item["action_hash"])
            bad = [{**item, "draft_payload": {**item["draft_payload"], **d}} for d in self.case["invalidDrafts"]]
            for row in [approved, {**approved, "execution_status": "DONE"}, {**item, "execution_status": "VERIFIED"},
                        {**item, "source_run_id": ""}, {**item, "target_connector": "gmail"}, *bad]:
                send.return_value = self.reply({"items": [row]})
                with self.assertRaises(LamposError):
                    self.client.list_inbox()


class InboxMetricsTests(unittest.TestCase):
    def test_decisions_and_finished_calendar_cohorts(self):
        client = LamposClient("http://localhost", access_token="fixture")
        empty = FIXTURE["emptyInboxMetrics"]
        with patch("urllib.request.urlopen") as send:
            for delta in [{}, *FIXTURE["inboxMetricsSamples"]]:
                row = {**empty, **delta}
                send.return_value = Response(json.dumps(row).encode())
                self.assertEqual(client.getInboxMetrics(), row)

    def test_malformed_metrics(self):
        client = LamposClient("http://localhost", access_token="fixture")
        row, empty = FIXTURE["inboxMetrics"], FIXTURE["emptyInboxMetrics"]
        invalid = [{**row, **delta} for delta in FIXTURE["invalidInboxMetrics"]]
        invalid.extend({k: v for k, v in row.items() if k != key} for key in row)
        invalid.extend([{**empty, "adoption_rate": 0}, {**empty, "verified_rate": 0}])
        with patch("urllib.request.urlopen") as send:
            for record in invalid:
                send.return_value = Response(json.dumps(record).encode())
                with self.assertRaises(LamposError) as caught:
                    client.get_inbox_metrics()
                self.assertEqual((caught.exception.status, caught.exception.code), (502, "invalid_response"))


class TestLamposClient(unittest.TestCase):
    def test_openapi_cases(self):
        session, run, key = (FIXTURE[k] for k in ("session", "run", "key"))
        cases = list(FIXTURE["requests"])
        replies = dict(FIXTURE, trial={**FIXTURE["campaign"], "rollout_status": "CANARY_ACTIVE", "trial": FIXTURE["trial"]})

        def submit(req, timeout):
            case = cases.pop(0)
            prefix = "" if case["path"].startswith("/v1/") else "/v1/agent-api"
            path = case["path"].format(session_id=session, run_id=run, campaign_id=key, item_id=case.get("item_id"),
                                       memory_id=case.get("memory_id"),
                                       agent_id="writer", operation_id="restore", job_id=FIXTURE["job"]["job_id"])
            self.assertEqual(req.selector, prefix + path + case.get("query", ""))
            self.assertEqual(req.get_method(), case.get("method", "POST"))
            self.assertEqual(req.get_header("Authorization"), "Bearer fixture")
            self.assertEqual(req.get_header("Idempotency-key"), case.get("key"))
            self.assertEqual(json.loads(req.data) if req.data else None, case.get("body"))
            if case.get("status") == 204:
                receipt = Response(b"")
                receipt.status = 204
                return receipt
            return Response(json.dumps(replies.get(case.get("response"), {})).encode())

        client = LamposClient("http://localhost", access_token="fixture")
        with patch("urllib.request.urlopen", submit):
            self.assertIs(client.me()["loopback_chat"], True)
            client.send_message(session, "Hi", mode="queue", idempotency_key="turn-1", attachment_ids=["a"],
                                response_directives="Brief", overrides={"max_steps": 2})
            client.send_agent_message("writer", "Hi", session_id=session)
            client.approve_hitl(run, "review", "MODIFY_AND_APPROVE", call_id="invoke", modified_args={"limit": 5})
            client.approve_hitl(run, "review", "REJECT", call_id="invoke", feedback="Wrong document")
            client.respond_to_question(run, "question", call_id="ask", selected_option_ids=["one"],
                                       freeform_text="Additional context")
            client.negative_feedback(run, reason="missed_context")
            client.negative_feedback(run)
            client.steer_session(session, "Shorter", idempotency_key="steer-1")
            client.cancel_run(run, clear_queue=True)
            client.fork_session(session, operation_id="fork", seq_no=5, expected_revision=0,
                                expected_head_seq_no=5, fork_workspace=False)
            client.preview_rewind(session, mode="CONVERSATION_ONLY", target_seq_no=3)
            client.rewind_session(session, mode="CONVERSATION_ONLY", operation_id="restore", target_seq_no=3,
                                  expected_revision=1, expected_head_seq_no=5)
            client.get_timeline_operation(session, "restore")
            client.start_call()
            client.start_call(mode="video", binary_audio=True, sync_call_context=False, transport="auto")
            self.assertEqual(client.trigger_evolution("writer", idempotency_key=key)["campaign_id"], key)
            self.assertEqual(client.list_evolution_campaigns("writer"), FIXTURE["campaigns"])
            self.assertEqual(client.decide_evolution("writer", key, "start-trial")["trial"]["candidate_runs"], 0)
            self.assertEqual(client.list_connectors()[0]["account_label"], "work")
            page = client.list_memories(
                query="Project 蓝", kind="SEMANTIC", history=True, limit=5,
                window={"axis": "evidence", "from": "2026-01-01T00:00:00Z", "until": "2026-01-08T00:00:00Z"},
            )
            self.assertEqual(page, FIXTURE["memories"])
            inbox = client.list_inbox(status="PENDING_APPROVAL", limit=10)
            self.assertEqual(inbox, FIXTURE["inbox"])
            self.assertEqual(client.get_inbox_metrics(), FIXTURE["inboxMetrics"])
            proposal = inbox["items"][0]
            receipt = client.approve_inbox_item(proposal["item_id"], proposal["action_hash"], idempotency_key="approve-1")
            self.assertEqual(receipt["execution_run_id"], receipt["item"]["approval_run_id"])
            self.assertEqual(receipt["execution_run_id"], run)
            dismissed = client.dismiss_inbox_item(FIXTURE["dismissedItem"]["item"]["item_id"])
            self.assertEqual(dismissed["item"]["status"], "DISMISSED")
            self.assertNotIn("execution_run_id", dismissed)
            source = {k: v for k, v in FIXTURE["pageAnchor"].items() if k not in ("evidence_id", "created_at")}
            anchor = client.create_memory_evidence(source)
            self.assertEqual(anchor, FIXTURE["pageAnchor"])
            self.assertEqual(client.list_memory_evidence(anchor["memory_id"]), FIXTURE["evidencePage"])
            corrected = client.correct_memory(anchor["memory_id"], "a" * 64, FIXTURE["correctedMemory"]["fact"])
            self.assertEqual(corrected, FIXTURE["correctedMemory"])
            self.assertEqual(client.list_memory_uses(anchor["memory_id"], history=True), FIXTURE["memoryUses"])
            client.forget_memory(anchor["memory_id"], history=True)
            suite = client.creator.publish_eval_suite("writer", [
                {"id": "context", "prompt": "Remember project 42.", "followups": ["Use project_name to reply with its name only."],
                 "turn_checks": [{"turn": 1, "answer": "Acknowledged."}],
                 "tool_calls": [{"turn": 2, "name": "project_name", "arguments": '{"id":"42"}', "result": '{"name":"Maple"}'}],
                 "answer": "Maple", "correction": "Preserve capitalization."},
            ], expected_version=0, operation_id="60000000-0000-4000-8000-000000000006")
            job = client.creator.start_eval_job("writer", agent_version=2, suite=suite,
                                                operation_id="70000000-0000-4000-8000-000000000007")
            graded = client.creator.get_eval_job("writer", job["job_id"])
            self.assertEqual(graded["cases"][0]["cost_micros"], 0)
            self.assertEqual(graded["cases"][0]["reasoning_effort"], "high")
            self.assertEqual(graded["cases"][0]["continuation_mode"], "checkpoint")
            self.assertEqual(graded["cases"][0]["replayed_batches"], 0)
            self.assertEqual(graded["cases"][0]["tool_calls_matched"], 1)
            self.assertEqual(graded["cases"][0]["checked_turns"], [1])
            self.assertEqual(graded["cases"][0]["failed_turns"], [1])
            self.assertEqual(graded["cases"][0]["error_code"], "turn_checks_mismatch")
            campaign = client.trigger_evolution("writer", suite=suite, idempotency_key="90000000-0000-4000-8000-000000000009")
            self.assertEqual(campaign["agent_suite"], suite)
            self.assertTrue(campaign["agent_suite"]["diagnostic_only"])
            self.assertEqual(campaign["business_feedback_count"], 0)
            with self.assertRaisesRegex(ValueError, "requires axis"):
                client.list_memories(window={"axis": "valid"})
        self.assertFalse(cases)

    def test_approval_preserves_key_and_hash_on_refresh_and_surfaces_conflict(self):
        client = LamposClient("http://localhost", access_token="old", refresh_token="rotate")
        item = FIXTURE["inbox"]["items"][0]
        with patch("urllib.request.urlopen", side_effect=[
            HTTPError("http://localhost", 401, "", {}, Response()),
            Response(b'{"access_token":"new","refresh_token":"next","expires_in":60,"token_type":"Bearer"}'),
            HTTPError("http://localhost", 409, "", {}, Response()),
        ]) as send:
            with self.assertRaises(LamposError) as conflict:
                client.approveInboxItem(item["item_id"], item["action_hash"])
            self.assertEqual(conflict.exception.status, 409)
            first, _, retry = [call.args[0] for call in send.call_args_list]
            self.assertTrue(first.get_header("Idempotency-key"))
            self.assertEqual(first.get_header("Idempotency-key"), retry.get_header("Idempotency-key"))
            self.assertEqual(json.loads(first.data), {"expected_action_hash": item["action_hash"]})
            self.assertEqual(first.data, retry.data)

    def test_reject_unrelated_inbox_and_evidence_receipts(self):
        client = LamposClient("http://localhost")
        proposal = FIXTURE["inbox"]["items"][0]
        cases = [
            (client.list_inbox, (), {"items": None}),
            (client.approve_inbox_item, (proposal["item_id"], "0" * 64), FIXTURE["approvedItem"]),
            (client.approve_inbox_item, (proposal["item_id"], proposal["action_hash"]),
             {**FIXTURE["approvedItem"], "execution_run_id": "unrelated"}),
            (client.dismissInboxItem, (proposal["item_id"],), FIXTURE["dismissedItem"]),
            (client.list_memory_evidence, ("unrelated",), FIXTURE["evidencePage"]),
        ]
        for method, args, reply in cases:
            response = Response(json.dumps(reply).encode())
            with self.subTest(method=method), patch("urllib.request.urlopen", return_value=response):
                with self.assertRaises(LamposError) as invalid:
                    method(*args)
                self.assertEqual((invalid.exception.status, invalid.exception.code), (502, "invalid_response"))

    def test_feedback_categories_are_closed_for_both_clients(self):
        client = LamposClient("https://example.test")
        app = LamposBusinessClient("https://example.test", access_token="fixture")
        self.assertEqual(set(FEEDBACK_REASONS), {
            "incorrect_answer", "wrong_tool", "missed_context", "incomplete_task", "slow_response",
        })
        with patch("urllib.request.urlopen") as personal, patch("urllib.request.OpenerDirector.open") as business:
            for sender in (client, app):
                for reason in ("", None, "free text", "wrong_tool ", "MISSED_CONTEXT", [], False):
                    with self.assertRaises(ValueError):
                        sender.negative_feedback(FIXTURE["run"], reason=reason)
            personal.assert_not_called()
            business.assert_not_called()
            for reason in FEEDBACK_REASONS:
                response = Response(b"")
                response.status = 204
                business.return_value = response
                app.negative_feedback(FIXTURE["run"], reason=reason)
                self.assertEqual(json.loads(business.call_args.args[0].data), {"rating": "negative", "reason": reason})

    def test_invalid_feedback_counts_are_not_reported(self):
        client = LamposClient("https://example.test")
        for count, reasons in ((-1, {}), (65, {}), (True, {}), (2, {"extra": 1}), (2, None),
                               (2, {"wrong_tool": 0}), (1, {"wrong_tool": True}), (2, {"wrong_tool": -1}),
                               (1, {"wrong_tool": 1, "incorrect_answer": 1}), (2, {"slow_response": 1.5})):
            row = {**FIXTURE["campaign"], "business_feedback_count": count, "business_feedback_reasons": reasons}
            with (patch("urllib.request.urlopen", return_value=Response(json.dumps([row]).encode())),
                  self.assertRaises(LamposError) as invalid):
                client.list_evolution_campaigns("writer")
            self.assertEqual((invalid.exception.status, invalid.exception.code), (502, "invalid_response"))

    def test_live_trial_feedback_is_bounded_per_arm_independently_of_admission(self):
        client = LamposClient("https://example.test")
        campaign = FIXTURE["campaigns"][0]
        empty = dict.fromkeys((*FEEDBACK_REASONS, "unclassified"), 0)
        feedback = {"baseline": {**empty, "wrong_tool": 2, "unclassified": 1},
                    "candidate": {**empty, "missed_context": 3, "slow_response": 1}}
        trial = {**campaign["trial"], "feedback": feedback}
        no_votes = {"business_traffic": True, "baseline_runs": 0, "candidate_runs": 0,
                    "feedback": {"baseline": empty, "candidate": empty}}
        # Seven live ratings are valid even with five frozen at admission.
        for valid in (trial, no_votes, campaign["trial"], FIXTURE["trial"]):
            rows = [{**campaign, "trial": valid}]
            with patch("urllib.request.urlopen", return_value=Response(json.dumps(rows).encode())):
                self.assertEqual(client.list_evolution_campaigns("writer"), rows)

        invalid_feedback = [
            None, [], {"baseline": empty}, {"candidate": empty}, {**feedback, "extra": empty},
            {**feedback, "baseline": {**empty, "false_positive": 1}},
            {**feedback, "candidate": {key: 0 for key in FEEDBACK_REASONS}},
            *({**feedback, "baseline": {**empty, "incorrect_answer": n}} for n in (-1, True, 1.5, "0", None)),
        ]
        for invalid in (
            {**trial, "baseline_runs": 2, "candidate_runs": 5}, {**trial, "baseline_runs": 4, "candidate_runs": 3},
            {**trial, "candidate_runs": 4.5}, {**no_votes, "baseline_runs": True},
            {**trial, "business_traffic": False}, {**FIXTURE["trial"], "feedback": no_votes["feedback"]},
            *({**trial, "feedback": value} for value in invalid_feedback),
        ):
            body = Response(json.dumps([{**campaign, "trial": invalid}]).encode())
            with self.subTest(trial=invalid), patch("urllib.request.urlopen", return_value=body):
                with self.assertRaises(LamposError) as error:
                    client.list_evolution_campaigns("writer")
                self.assertEqual((error.exception.status, error.exception.code), (502, "invalid_response"))

        decided = {**campaign, "trial": trial, "rollout_status": "PROMOTED"}
        with (patch("urllib.request.urlopen", return_value=Response(json.dumps(decided).encode())),
              self.assertRaises(LamposError)):
            client.decide_evolution("writer", campaign["campaign_id"], "approve")

    def test_reject_invalid_payload(self):
        client = LamposClient("http://localhost")
        with patch("urllib.request.urlopen") as send:
            with self.assertRaises(TypeError):
                client.approve_hitl("run", "interaction", "APPROVE")
            with self.assertRaises(TypeError):
                client.respond_to_question("run", "question", selected_option_ids=["one"])
            with self.assertRaises(ValueError):
                client.approve_hitl("run", "review", "MODIFY_AND_APPROVE", call_id="clock")
            with self.assertRaises(ValueError):
                client.trigger_evolution("writer", idempotency_key="bad")
            with self.assertRaises(ValueError):
                client.approve_inbox_item("item", "")
            with self.assertRaises(ValueError):
                client.approve_inbox_item("item", "f" * 64, idempotency_key="")
            with self.assertRaises(ValueError):
                client.list_inbox(limit=0)
            with self.assertRaises(ValueError):
                client.list_memory_evidence("")
            with self.assertRaises(ValueError):
                client.correct_memory(FIXTURE["pageAnchor"]["memory_id"], "old", "new")
            with self.assertRaises(ValueError):
                client.correct_memory(FIXTURE["pageAnchor"]["memory_id"], "a" * 64, "界" * 683)
            with self.assertRaises(ValueError):
                client.forget_memory("../other")
            with self.assertRaises(ValueError):
                client.list_memory_uses("../other")
            with self.assertRaises(TypeError):
                client.send_message("s", "Hi", metadata={})
            with self.assertRaises(TypeError):
                client.start_call(session_id="s")
            send.assert_not_called()

    def test_rotation_and_error(self):
        client = LamposClient("http://localhost", access_token="old", refresh_token="rotate")
        def error(status):
            return HTTPError("http://localhost", status, "", {}, Response(b'{"code":"missing"}'))

        with patch("urllib.request.urlopen", side_effect=[
            error(401), Response(b'{"access_token":"new","refresh_token":"next","expires_in":60,"token_type":"Bearer"}'),
            Response(b'{"dot":{},"user":{},"primary_session":{}}'), error(404)
        ]) as fetch:
            client.me()
            requests = [call.args[0] for call in fetch.call_args_list]
            self.assertEqual([r.get_header("Authorization") for r in requests], ["Bearer old", None, "Bearer new"])
            self.assertEqual(json.loads(requests[1].data), {"refresh_token": "rotate"})
            self.assertEqual(client.refresh_token, "next")
            with self.assertRaises(LamposError) as raised:
                client.get_run("missing")
            self.assertEqual((raised.exception.status, raised.exception.code), (404, "missing"))

    def test_stream_boundary(self):
        frame = ('id: 7\r\ndata: {"type":"agent.message.delta","seq_no":7,\r\n'
                 'data: "data":{"text":"你好"}}\r\n\r\nid: 8\ndata: {}\n')
        response = Response(frame.encode(), "text/event-stream; charset=utf-8")
        with patch("urllib.request.urlopen", return_value=response) as fetch:
            client = LamposClient("http://localhost")
            events = list(client.stream_session("s", last_event_id="6"))
            self.assertEqual(fetch.call_args.args[0].get_header("Last-event-id"), "6")
            self.assertEqual([(ev.id, ev.data["text"]) for ev in events], [("7", "你好")])
            self.assertTrue(response.closed)

    def test_invalid_response_does_not_replace_tokens(self):
        client = LamposClient("http://localhost", access_token="current", refresh_token="refresh")
        with patch("urllib.request.urlopen", return_value=Response(b'{"access_token":"missing-fields"}')):
            with self.assertRaises(LamposError) as raised:
                client.refresh_session()
            self.assertEqual(raised.exception.code, "invalid_response")
            self.assertEqual((client.access_token, client.refresh_token), ("current", "refresh"))

    @unittest.skipUnless(LIVE, "run sdk/test_contracts.py to launch a disposable lampd")
    def test_live_gateway(self):
        client = LamposClient(LIVE, timeout=10)
        client.login_passwordless(handle="sdk-python")
        client.refresh_session()
        owner = client.me()
        self.assertNotIn("loopback_chat", owner)
        sid = owner["primary_session"]["id"]
        for text in ("question", "approval"):
            receipt = client.send_message(sid, text, idempotency_key=text)
            run = receipt["run_id"]
            with closing(client.stream_run(receipt)) as events:
                paused = next(ev for ev in events if ev.event in (
                    "agent.interaction.ask_user", "agent.interaction.hitl_required"))
            prompt = client.get_run(run)["interaction"]
            self.assertEqual(prompt["call_id"], paused.data["call_id"])
            if text == "question":
                client.respond_to_question(run, prompt["interaction_id"], call_id=prompt["call_id"],
                                           selected_option_ids=["one"])
            else:
                client.approve_hitl(run, prompt["interaction_id"], "MODIFY_AND_APPROVE", call_id=prompt["call_id"],
                                    modified_args={"title": "Edited", "kind": "markdown", "content": "Edited draft"})
            resumed = list(client.stream_run(receipt, last_event_id=paused.id))
            self.assertTrue(all(ev.run_id == run and ev.seq_no > paused.seq_no for ev in resumed))
            self.assertEqual(resumed[-1].event, "agent.run.completed")
            self.assertEqual(resumed[-1].data["text"], "Done")
            if text == "approval":
                self.assertTrue(any(ev.event == "agent.canvas.created" and ev.data["title"] == "Edited"
                                    for ev in resumed))

        preview = client.preview_rewind(sid, mode="CONVERSATION_ONLY", target_seq_no=0)
        fork = client.fork_session(sid, operation_id="branch-sdk", seq_no=preview["active_head_seq_no"],
                                   expected_head_seq_no=preview["active_head_seq_no"],
                                   expected_revision=preview["lineage_revision"])
        self.assertEqual(fork["session_id"], sid)
        self.assertNotEqual(fork["child_session_id"], sid)
        self.assertEqual(client.get_timeline_operation(sid, fork["operation_id"])["child_session_id"],
                         fork["child_session_id"])
        with self.assertRaises(LamposError) as stale:
            client.rewind_session(sid, operation_id="stale", mode="CONVERSATION_ONLY", target_seq_no=0,
                                  expected_revision=preview["lineage_revision"] + 1)
        self.assertEqual(stale.exception.status, 409)
        restored = client.rewind_session(sid, operation_id="restore", mode="CONVERSATION_ONLY", target_seq_no=0,
                                         expected_revision=preview["lineage_revision"],
                                         expected_head_seq_no=preview["active_head_seq_no"])
        self.assertEqual(restored["stage"], "COMPLETED")
        self.assertEqual(client.me()["primary_session"]["active_head_seq_no"], 0)
        self.assertEqual(client.list_connectors(), [])
        self.assertEqual(client.listInbox(), {"items": []})
        metrics = client.get_inbox_metrics()
        for field, value in FIXTURE["emptyInboxMetrics"].items():
            if field not in ("window_start", "as_of"):
                self.assertEqual(metrics[field], value)
        self.assertEqual(client.list_memories(), {"items": [], "evidence_time_available": False})
        req = Request(LIVE + "/v1/agent-api/memory/items", data=json.dumps({"fact": "Project 蓝"}).encode(),
                      headers={"Authorization": "Bearer " + client.access_token, "Content-Type": "application/json"})
        with urlopen(req, timeout=10) as response:
            item = json.load(response)
        end = datetime.now(timezone.utc) + timedelta(minutes=1)
        page = client.list_memories(query="蓝", history=True, window={
            "axis": "recorded", "from": item["ingested_at"], "until": end.isoformat(),
        })
        self.assertEqual(page["items"], [item])
        anchor = client.createMemoryEvidence({
            "memory_id": item["id"], "modality": "audio_video_span", "start_ms": 0, "end_ms": 1200,
            "artifact_uri": FIXTURE["pageAnchor"]["artifact_uri"], "content_sha256": "a" * 64,
            "mime_type": "audio/wav", "title": "Kickoff",
        })
        self.assertEqual(anchor["start_ms"], 0)
        self.assertEqual(client.listMemoryEvidence(item["id"]), {"items": [anchor]})
        self.assertEqual(client.list_memories(source_title="kickoff")["items"][0]["id"], item["id"])
        corrected = client.correct_memory(item["id"], item["revision"], "Project 绿")
        self.assertEqual(client.listMemoryUses(corrected["id"]), {"items": [], "recent_run_limit": 128})
        with self.assertRaises(LamposError) as expired:
            client.list_memory_uses(item["id"])
        self.assertEqual(expired.exception.status, 404)
        self.assertEqual(client.list_memory_uses(item["id"], history=True), {"items": [], "recent_run_limit": 128})
        self.assertEqual(client.correct_memory(item["id"], item["revision"], "Project 绿"), corrected)
        self.assertEqual(client.list_memories()["items"], [corrected])
        self.assertEqual(client.list_memory_evidence(corrected["id"]), {"items": []})
        self.assertEqual(client.list_memory_evidence(item["id"]), {"items": [anchor]})
        self.assertEqual(client.list_memories(source_title="kickoff")["items"], [])
        self.assertTrue(client.list_memories(history=True, source_title="kickoff")["items"][0]["corrected"])
        client.forget_memory(item["id"], history=True)
        with self.assertRaises(LamposError) as forgotten:
            client.list_memory_uses(item["id"], history=True)
        self.assertEqual(forgotten.exception.status, 404)
        self.assertEqual(client.list_memory_evidence(item["id"]), {"items": []})
        self.assertEqual(client.list_memories(history=True, source_title="kickoff")["items"], [])
        self.assertEqual(client.list_memories(history=True)["items"], [corrected])
        client.forget_memory(corrected["id"])
        with self.assertRaises(LamposError) as invalid_window:
            client.list_memories(window={"axis": "valid", "from": "2026-01-01T00:00:00Z", "until": "2025-01-01T00:00:00Z"})
        self.assertEqual(invalid_window.exception.status, 400)
        call = client.start_call(mode="video", transport="auto", sync_call_context=False)
        self.assertEqual(call["transport"], "websocket")
        self.assertFalse(call["sync_call_context"])


if __name__ == "__main__":
    unittest.main()
