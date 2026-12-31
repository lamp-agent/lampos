import io
import json
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from lampos_sdk import (
    BUSINESS_FEEDBACK_REASONS,
    BUSINESS_OUTCOMES,
    FEEDBACK_REASONS,
    LamposBusinessClient,
    LamposClient,
    LamposError,
    compare_event_metrics,
)

FIXTURE = json.loads((Path(__file__).resolve().parents[2] / "contracts.json").read_text(encoding="utf8"))
BASE = FIXTURE["eventGraded"]
METRICS = BASE["event_metrics"]
CASES = FIXTURE["eventAssessments"]
NEXT = {"agent_version": 3, "job_id": FIXTURE["key"]}


def response(value=None, status=200):
    data = io.BytesIO(json.dumps(value).encode() if value is not None else b"")
    data.status = status
    return data


class BriefingTests(unittest.TestCase):
    def setUp(self):
        self.client = LamposClient("https://example.test", access_token="creator-fixture")
        self.actor = LamposBusinessClient("https://example.test", app_key="fixture-key-" * 3, user_id="owner")

    def test_job_detail_and_idempotent_submission(self):
        body = CASES[0]["body"]
        options = {"agent_version": body["agent_version"], "operation_id": body["operation_id"],
                   "suite": {"version": body["suite_version"], "sha256": body["suite_sha256"]}}
        creator = self.client.creator
        summary = {k: v for k, v in BASE.items() if k not in ("event_metrics", "cases")}
        replies = [response(FIXTURE["eventQueued"], 202), response(BASE, 202), response(BASE), response({"items": [summary]})]
        with patch("urllib.request.urlopen", side_effect=replies) as send:
            queued = creator.start_eval_job("writer", **options)
            self.assertIsNone(queued["event_metrics"]["recall"])
            self.assertEqual(creator.start_eval_job("writer", **options), BASE)
            self.assertEqual(creator.get_eval_job("writer", BASE["job_id"]), BASE)
            self.assertEqual(creator.list_eval_jobs("writer"), [summary])
            self.assertEqual([json.loads(call.args[0].data) for call in send.call_args_list[:2]], [body, body])
        with patch("urllib.request.urlopen", return_value=response({"items": [BASE]})), self.assertRaises(LamposError):
            creator.list_eval_jobs("writer")

    def test_invalid_event_details_do_not_look_successful(self):
        invalid = [None, [], {k: v for k, v in METRICS.items() if k != "unknown"}]
        invalid.extend({**METRICS, **change} for change in (
            {"total": 6}, {"pending": True}, {"errors": -1}, {"unknown": 0.5},
            {"recall": 0}, {"miss_rate": None}, {"false_positive_rate": 1.1},
            {"false_positives": 2, "true_negatives": 0, "false_positive_rate": 1},
        ))
        for metrics in invalid:
            with (self.subTest(metrics=metrics), self.assertRaises(LamposError) as failure,
                  patch("urllib.request.urlopen", return_value=response({**BASE, "event_metrics": metrics}))):
                self.client.creator.get_eval_job("writer", BASE["job_id"])
            self.assertEqual(failure.exception.status, 502)

    def test_complete_event_metrics_count_incorrect_wording_as_a_publication(self):
        candidate = deepcopy({**BASE, **NEXT})
        candidate["cases"][3] = {**candidate["cases"][0], "id": "late"}
        candidate["event_metrics"].update(true_positives=2, false_negatives=1, recall=2 / 3, miss_rate=1 / 3)
        result = compare_event_metrics(BASE, candidate)
        self.assertEqual(result["status"], "complete")
        self.assertEqual(result["baseline"]["true_positives"], 1)
        self.assertEqual(result["delta"], {"recall": 1 / 3, "miss_rate": -1 / 3, "false_positive_rate": 0})
        for change in ({"agent_id": "other"}, {"agent_version": 2}, {"suite_sha256": "f" * 64}, {"suite_version": 9}):
            with self.assertRaises(ValueError):
                compare_event_metrics(BASE, {**candidate, **change})

    def test_missing_unknown_unfinished_and_failed_results_have_no_delta(self):
        legacy = {k: v for k, v in BASE.items() if k != "event_metrics"}
        result = compare_event_metrics(BASE, {**legacy, **NEXT})
        self.assertEqual(result, {"status": "unreported", "baseline": METRICS, "candidate": None, "delta": None})
        for reason in ("queued", "missing", "contradiction", "error"):
            row = deepcopy({**BASE, **NEXT})
            row["event_metrics"].update(unknown=1, true_positives=0, recall=0, miss_rate=1)
            if reason == "queued":
                row = {**FIXTURE["eventQueued"], **NEXT}
            elif reason == "missing":
                row["cases"][0].pop("event_decision")
            elif reason == "error":
                row["cases"][0].update(status="ERROR", error_code="quota_exceeded")
                row.update(errors=1, failed=3)
                row["event_metrics"].update(unknown=0, errors=1)
            else:
                row["cases"][0]["error_code"] = "event_decision_mismatch"
            with self.subTest(reason=reason):
                result = compare_event_metrics(BASE, row)
                self.assertEqual(result["status"], "incomplete")
                self.assertIsNone(result["delta"])
        quiet = {**BASE, "total": 1, "completed": 1, "passed": 1, "failed": 0, "cases": [BASE["cases"][2]],
                 "event_metrics": {**FIXTURE["eventQueued"]["event_metrics"], "total": 1, "pending": 0,
                                   "true_negatives": 1, "false_positive_rate": 0}}
        self.assertEqual(compare_event_metrics(quiet, {**quiet, **NEXT})["delta"],
                         {"recall": None, "miss_rate": None, "false_positive_rate": 0})

    def test_business_outcome_binds_the_actor_and_accepts_only_final_verdicts(self):
        run = FIXTURE["run"]
        self.assertEqual(list(BUSINESS_OUTCOMES), FIXTURE["businessOutcomes"])
        conflict = HTTPError("https://example.test", 409, "conflict", {}, io.BytesIO(b'{}'))
        replies = [response(status=204), response(status=204), conflict, response(status=200)]
        with patch("urllib.request.OpenerDirector.open", side_effect=replies) as send:
            for value in ("", None, "pending", "incorrect_answer", "PASSED", {}, False):
                with self.assertRaises(ValueError):
                    self.actor.report_business_outcome(run, value)
            for actor in (LamposBusinessClient("https://example.test", access_token="fixture"),
                          LamposBusinessClient("https://example.test", app_key="x" * 32, user_id="actor", actor_type="AGENT")):
                with self.assertRaises(ValueError):
                    actor.report_business_outcome(run, "failed")
            send.assert_not_called()
            for _ in range(2):
                self.actor.report_business_outcome(run, "duplicate")
            for status in (409, 502):
                with self.assertRaises(LamposError) as error:
                    self.actor.report_business_outcome(run, "succeeded")
                self.assertEqual(error.exception.status, status)
            for call, outcome in zip(send.call_args_list, ("duplicate", "duplicate", "succeeded", "succeeded"), strict=True):
                request = call.args[0]
                self.assertEqual(request.get_method(), "POST")
                self.assertEqual(request.full_url, f"https://example.test/v1/agent-api/runs/{run}/business-outcome")
                self.assertEqual(request.get_header("X-lamp-actor-id"), "owner")
                self.assertEqual(json.loads(request.data), {"outcome": outcome})

    def test_history_window_and_exclusive_cursor(self):
        row = {**FIXTURE["campaigns"][0], "history": {"candidates": []}}
        row.pop("trial", None)
        before = row["campaign_id"]
        with patch("urllib.request.urlopen", return_value=response([row])) as send:
            rows = self.client.list_evolution_campaigns("writer", history_days=30, before=before)
            self.assertEqual(rows, [row])
            self.assertTrue(send.call_args.args[0].full_url.endswith("?history_days=30&before=" + before))
            for days, cursor in [(0, None), (31, None), (True, None), (None, before), (30, "unknown")]:
                with self.assertRaises(ValueError):
                    self.client.list_evolution_campaigns("writer", history_days=days, before=cursor)
            self.assertEqual(send.call_count, 1)

    def test_business_outcomes_require_complete_counts_on_both_arms(self):
        campaign = FIXTURE["campaigns"][0]
        outcomes = FIXTURE["trialOutcomes"]
        trial = {**campaign["trial"], "outcomes": outcomes}
        row = {**campaign, "trial": trial}
        with patch("urllib.request.urlopen", return_value=response([row])):
            self.assertEqual(self.client.list_evolution_campaigns("writer"), [row])
        invalid = [None, {"baseline": outcomes["baseline"]}, {**outcomes, "extra": {}}]
        for side in outcomes:
            invalid.extend({**outcomes, side: {**outcomes[side], "pending": n}} for n in (-1, 0.5, True, None))
            invalid.append({**outcomes, side: {k: n for k, n in outcomes[side].items() if k != "succeeded"}})
        for bad in ({**row, "rollout_status": "PROMOTED"}, {**row, "trial": {**trial, "business_traffic": False}},
                    *({**row, "trial": {**trial, "outcomes": v}} for v in invalid)):
            with (self.subTest(row=bad), patch("urllib.request.urlopen", return_value=response([bad])),
                  self.assertRaises(LamposError) as error):
                self.client.list_evolution_campaigns("writer")
            self.assertEqual((error.exception.status, error.exception.code), (502, "invalid_response"))

    def test_closed_cohort_requires_outcomes_and_deadline(self):
        campaign = FIXTURE["campaigns"][0]
        trial = {**campaign["trial"], "outcomes": FIXTURE["trialOutcomes"], **FIXTURE["trialCutoff"]}
        row = {**campaign, "trial": trial}
        with patch("urllib.request.urlopen", return_value=response([row])):
            self.assertEqual(self.client.list_evolution_campaigns("writer"), [row])
        for bad in ({k: v for k, v in trial.items() if k != "outcomes"},
                    {k: v for k, v in trial.items() if k != "deadline"},
                    {**trial, "business_traffic": False}, {**trial, "deadline": None},
                    {**trial, "enrollment_closed_at": "2026-01-01T00:00:00"},
                    {**trial, "enrollment_closed_at": "2026-02-30T12:00:00Z"}):
            with (self.subTest(trial=bad), patch("urllib.request.urlopen", return_value=response([{**campaign, "trial": bad}])),
                  self.assertRaises(LamposError) as error):
                self.client.list_evolution_campaigns("writer")
            self.assertEqual((error.exception.status, error.exception.code), (502, "invalid_response"))

    def test_review_is_a_separate_actor_bound_decision(self):
        derived = {"false_positive", "false_negative", "incorrect_briefing"}
        self.assertEqual(set(BUSINESS_FEEDBACK_REASONS) - set(FEEDBACK_REASONS), derived)
        conflict = HTTPError("https://example.test", 409, "conflict", {}, io.BytesIO(b'{}'))
        with patch("urllib.request.OpenerDirector.open", side_effect=[response(status=204), response(status=204), conflict]) as send:
            for reason in derived:
                with self.assertRaises(ValueError):
                    self.actor.negative_feedback(FIXTURE["run"], reason=reason)
                with self.assertRaises(ValueError):
                    self.client.negative_feedback(FIXTURE["run"], reason=reason)
            for fields in FIXTURE["invalidBriefingReviews"]:
                with self.subTest(fields=fields), self.assertRaises(ValueError):
                    self.actor.review_briefing(FIXTURE["run"], **fields)
            for value in ("", None, [], "PUBLISH", "wrong_tool", "false_positive"):
                with self.assertRaises(ValueError):
                    self.actor.review_briefing(FIXTURE["run"], expected_decision=value)
            for actor in (LamposBusinessClient("https://example.test", access_token="fixture"),
                          LamposBusinessClient("https://example.test", app_key="x" * 32, user_id="actor", actor_type="AGENT")):
                with self.assertRaises(ValueError):
                    actor.review_briefing(FIXTURE["run"], expected_decision="publish")
                with self.assertRaises(ValueError):
                    actor.get_event_status(FIXTURE["eventTrigger"]["id"], external_event_id="event")
            send.assert_not_called()
            for _ in range(2):
                self.actor.review_briefing(FIXTURE["run"], expected_decision="publish")
            with self.assertRaises(LamposError) as error:
                self.actor.review_briefing(FIXTURE["run"], expected_decision="suppress")
            self.assertEqual(error.exception.status, 409)
            for call, case in zip(send.call_args_list, [CASES[2], CASES[2], CASES[3]], strict=True):
                req = call.args[0]
                self.assertEqual(req.get_method(), "POST")
                self.assertEqual(req.full_url, "https://example.test/v1/agent-api" + case["path"].format(run_id=FIXTURE["run"]))
                self.assertEqual(req.get_header("X-lamp-actor-id"), "owner")
                self.assertEqual(json.loads(req.data), case["body"])

    def test_content_can_follow_a_decision_without_changing_it(self):
        run = FIXTURE["run"]
        for recorded, changed in ((4, 5), (5, 4)):
            conflict = HTTPError("https://example.test", 409, "conflict", {}, io.BytesIO(b'{}'))
            replies = [response(status=204) for _ in range(4)] + [conflict]
            with patch("urllib.request.OpenerDirector.open", side_effect=replies) as send:
                self.actor.review_briefing(run, expected_decision="publish")
                for _ in range(2):
                    self.actor.review_briefing(run, **CASES[recorded]["body"])
                self.actor.review_briefing(run, expected_decision="publish")
                with self.assertRaises(LamposError) as error:
                    self.actor.review_briefing(run, **CASES[changed]["body"])
                self.assertEqual(error.exception.status, 409)
                self.assertEqual([json.loads(call.args[0].data) for call in send.call_args_list],
                                 [CASES[i]["body"] for i in (2, recorded, recorded, 2, changed)])
        # Only the Gateway can verify whether the run actually published.
        suppressed = HTTPError("https://example.test", 409, "conflict", {}, io.BytesIO(b'{}'))
        with patch("urllib.request.OpenerDirector.open", side_effect=suppressed), self.assertRaises(LamposError) as error:
            self.actor.review_briefing(run, expected_decision="publish", content_verdict="incorrect")
        self.assertEqual(error.exception.status, 409)

    def test_trial_content_counts_cover_only_true_positives(self):
        for side in ("baseline", "candidate"):
            for valid, key in ((True, "validBriefingContentCounts"), (False, "invalidBriefingContentCounts")):
                for fields in FIXTURE[key]:
                    row = deepcopy(FIXTURE["campaigns"][0])
                    row["business_feedback_reasons"]["incorrect_briefing"] = 1
                    row["trial"]["briefings"][side].update(fields)
                    with self.subTest(side=side, fields=fields), patch("urllib.request.urlopen", return_value=response([row])):
                        if valid:
                            self.assertEqual(self.client.list_evolution_campaigns("writer"), [row])
                        else:
                            with self.assertRaises(LamposError) as error:
                                self.client.list_evolution_campaigns("writer")
                            self.assertEqual((error.exception.status, error.exception.code), (502, "invalid_response"))

    def test_lookup_finds_one_suppressed_run_shared_by_two_events(self):
        trigger = FIXTURE["eventTrigger"]["id"]
        session = FIXTURE["session"]
        checks = FIXTURE["batchLookups"]
        replies = [response(FIXTURE[c["response"]]) for c in checks]
        with patch("urllib.request.OpenerDirector.open", side_effect=replies) as send:
            states = [self.actor.get_event_status(trigger, **c["body"]) for c in checks[:-1]]
            self.assertEqual(states, [FIXTURE[c["response"]] for c in checks[:-1]])
            rows = self.actor.list_session_runs(session)
            self.assertEqual(rows[0]["origin"], "PROACTIVE_EVENT_BATCH")
            self.assertEqual(rows[0]["id"], states[1]["run_id"])
            self.assertEqual(states[1]["run_id"], states[2]["run_id"])
            for call, case in zip(send.call_args_list, checks, strict=True):
                req = call.args[0]
                path = case["path"].format(trigger_id=trigger, session_id=session) + case.get("query", "")
                self.assertEqual(req.full_url, "https://example.test/v1/agent-api" + path)
                self.assertEqual(req.get_method(), case.get("method", "POST"))
                self.assertEqual(json.loads(req.data) if req.data else None, case.get("body"))
                self.assertEqual(req.get_header("X-lamp-actor-id"), "owner")

    def test_review_state_is_opt_in_and_actor_bound(self):
        trigger = FIXTURE["eventTrigger"]["id"]
        for case in FIXTURE["eventReviewLookups"]:
            row = FIXTURE[case["response"]]
            with patch("urllib.request.OpenerDirector.open", return_value=response(row)) as send:
                self.assertEqual(self.actor.get_event_status(trigger, **case["body"]), row)
                req = send.call_args.args[0]
                self.assertEqual(req.full_url, "https://example.test/v1/agent-api" + case["path"].format(trigger_id=trigger))
                self.assertEqual(req.get_header("X-lamp-actor-id"), "owner")
                self.assertEqual(json.loads(req.data), case["body"])
        with patch("urllib.request.OpenerDirector.open", return_value=response(FIXTURE["eventBatch"])) as send:
            self.actor.get_event_status(trigger, external_event_id="event", include_review=False)
            self.assertEqual(json.loads(send.call_args.args[0].data), {"external_event_id": "event"})
        with patch("urllib.request.OpenerDirector.open") as send:
            for value in (None, 1, 0, "false", []):
                with self.assertRaises(ValueError):
                    self.actor.get_event_status(trigger, external_event_id="event", include_review=value)
            send.assert_not_called()

    def test_review_state_required_only_for_requested_completed_batches(self):
        def lookup(row, include=True):
            with patch("urllib.request.OpenerDirector.open", return_value=response(row)):
                return self.actor.get_event_status(FIXTURE["eventTrigger"]["id"], external_event_id="event",
                                                   include_review=include)

        def reject(row, include=True):
            with self.subTest(row=row, include=include), self.assertRaises(LamposError) as failure:
                lookup(row, include)
            self.assertEqual((failure.exception.status, failure.exception.code), (502, "invalid_response"))

        for status in FIXTURE["eventRunStatuses"]:
            row = dict(FIXTURE["eventBatch"], status=status, batch_size=32)
            self.assertEqual(lookup(row, False), row)
            if status in ("COMPLETED", "COMPLETED_SUPPRESSED"):
                reject(row)
                for state in FIXTURE["eventReviewStates"]:
                    graded = dict(row, review_state=state)
                    self.assertEqual(lookup(graded), graded)
                    reject(graded, False)
                for state in (None, False, 1, [], "publish", "UNKNOWN"):
                    reject(dict(row, review_state=state))
                reject(dict(row, review_state="OPEN", expected_decision="publish"))
            else:
                self.assertEqual(lookup(row), row)
                reject(dict(row, review_state="OPEN"))
        for row in (FIXTURE["eventBuffered"], FIXTURE["eventCanceled"]):
            self.assertEqual(lookup(row), row)
            reject(dict(row, review_state="OPEN"))
        reject(dict(FIXTURE["eventReviewOpen"], batch_size=33))
        reject(dict(FIXTURE["eventBatch"], status="FUTURE_STATUS"))

    def test_lookup_never_guesses_a_run_id_from_a_partial_or_unrelated_result(self):
        trigger, session = FIXTURE["eventTrigger"]["id"], FIXTURE["session"]
        batch = FIXTURE["eventBatch"]
        for row in (None, {}, {"status": "COMPLETED"}, {"status": "CANCELED", "batch_size": 1},
                    {**batch, "status": "BUFFERED"}, {**batch, "batch_size": 0}, {**batch, "run_id": "invalid"},
                    {**batch, "batch_size": True}, {**batch, "payload": {}}):
            with patch("urllib.request.OpenerDirector.open", return_value=response(row)), self.assertRaises(LamposError):
                self.actor.get_event_status(trigger, external_event_id="shipment")
        canceled = {**batch, "status": "CANCELED"}
        with patch("urllib.request.OpenerDirector.open", return_value=response(canceled)):
            self.assertEqual(self.actor.get_event_status(trigger, external_event_id="shipment"), canceled)
        with patch("urllib.request.OpenerDirector.open", return_value=response([])) as send:
            for limit in (False, 0, 201):
                with self.assertRaises(ValueError):
                    self.actor.list_session_runs(session, limit=limit)
            with self.assertRaises(ValueError):
                self.actor.list_session_runs(session, status="COMPLETED")
            with self.assertRaises(ValueError):
                self.actor.get_event_status(trigger, external_event_id="")
            send.assert_not_called()
            self.assertEqual(self.actor.list_session_runs(session, status="WAITING_APPROVAL", limit=5), [])
            self.assertTrue(send.call_args.args[0].full_url.endswith("/runs?limit=5&status=WAITING_APPROVAL"))
        with (patch("urllib.request.OpenerDirector.open", return_value=response(FIXTURE["eventRuns"])),
              self.assertRaises(LamposError)):
            self.actor.list_session_runs(FIXTURE["key"])

    def test_missing_briefing_counts_are_not_zero(self):
        campaign = FIXTURE["campaigns"][0]
        stats = campaign["trial"]["briefings"]
        for details in (None, {}, {**stats, "requires_publish": 1}, {**stats, "candidate": {}},
                        {**stats, "requires_publish": False, "requires_suppress": False},
                        {**stats, "baseline": {**stats["baseline"], "pending": -1}},
                        {**stats, "candidate": {**stats["candidate"], "failed": False}}):
            row = {**campaign, "trial": {**campaign["trial"], "briefings": details}}
            with patch("urllib.request.urlopen", return_value=response([row])), self.assertRaises(LamposError):
                self.client.list_evolution_campaigns("writer")
