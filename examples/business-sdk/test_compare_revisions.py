"""Read-only paired evaluation reports. All receipts are synthetic."""

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import compare_revisions as cli

AGENT = "private-agent"
FIRST = "11111111-1111-4111-8111-111111111111"
SECOND = "22222222-2222-4222-8222-222222222222"


def job(version, grades):
    rows = [
        {"id": f"private-case-{i}", "model": f"private-model-{i % 2}", "status": "PASSED" if grade else "FAILED",
         "elapsed_ms": i + 1, "steps": 2, "input_tokens": 100, "cached_tokens": 10, "output_tokens": 20,
         "cost_micros": 5, "output": "private-answer"}
        for i, grade in enumerate(grades)
    ]
    return {
        "job_id": FIRST if version == 1 else SECOND, "agent_id": AGENT, "agent_version": version,
        "suite_version": 1, "suite_sha256": "b" * 64, "status": "COMPLETED",
        "total": len(rows), "completed": len(rows), "passed": sum(grades), "failed": len(rows) - sum(grades),
        "errors": 0, "cases": rows, "created_at": "2026-10-06T00:00:00Z", "updated_at": "2026-10-06T00:01:00Z",
        "unexpected": {"user_id": "private-user", "prompt": "private-prompt"},
    }


def paired_tool_jobs():
    baseline, candidate = job(1, [0, 1, 1]), job(2, [1, 1, 1])
    for value in (baseline, candidate):
        for row in value["cases"][:2]:
            row.update(tool_calls_expected=1, tool_calls_observed=1, tool_calls_matched=1)
    return baseline, candidate


class ReportTests(unittest.TestCase):
    @staticmethod
    def event_pair():
        fixtures = json.loads((Path(__file__).resolve().parents[2] / "sdk/contracts.json").read_text(encoding="utf8"))
        before = fixtures["eventGraded"]
        return before, deepcopy({**before, "job_id": SECOND, "agent_version": 3})

    def test_event_metric_deltas_do_not_follow_the_text_grade_or_copy_private_fields(self):
        before, after = self.event_pair()
        after["cases"][3] = {**after["cases"][0], "id": "late"}
        after["event_metrics"].update(true_positives=2, false_negatives=1, recall=2 / 3, miss_rate=1 / 3,
                                      extra="private-test")
        report = cli.compare("writer", before, after)
        self.assertEqual(report["fixed"], 0)
        self.assertEqual(report["event_metrics"]["status"], "complete")
        self.assertEqual(report["event_metrics"]["delta"], {"recall": 1 / 3, "miss_rate": -1 / 3, "false_positive_rate": 0})
        self.assertNotIn("private-test", json.dumps(report))

    def test_final_schema_changes_are_independent_of_case_and_turn_grades(self):
        fixtures = json.loads((Path(__file__).resolve().parents[2] / "sdk/contracts.json").read_text(encoding="utf8"))
        before = fixtures["schemaGraded"]
        after = deepcopy({**before, "job_id": SECOND, "agent_version": 3})
        after["cases"][0].update(json_schema_matched=False, error_code="json_schema_mismatch", output="[redacted]")
        after["cases"][1].update(json_schema_matched=True, error_code="step_limit_exceeded", truncated=True)
        after["cases"][2].update(json_schema_matched=True, error_code="step_limit_exceeded")
        after["cases"].reverse()
        report = cli.compare("writer", before, after)
        self.assertEqual(report["fixed"], 0)
        self.assertEqual(report["regressed"], 0)
        self.assertEqual(report["turn_checks"]["unchanged"], 1)
        self.assertEqual(report["json_schema"], {"total": 4, "fixed": 2, "regressed": 1, "unchanged": 1})
        self.assertEqual(report["baseline"]["json_schema_checked"], 4)
        self.assertEqual(report["baseline"]["json_schema_matched"], 2)
        self.assertEqual(report["candidate"]["json_schema_matched"], 3)
        self.assertNotIn("billing", json.dumps(report))

    def test_unknown_schema_coverage_is_not_a_failure_or_success(self):
        before, after = job(1, [0, 1]), job(2, [0, 1])
        for item in (before, after):
            item["cases"][0]["error_code"] = "invalid_json_output"
        report = cli.compare(AGENT, before, after)
        self.assertNotIn("json_schema", report)
        self.assertNotIn("json_schema_checked", report["baseline"])
        before["cases"][0]["json_schema_matched"] = False
        with self.assertRaises(cli.Incomparable):
            cli.compare(AGENT, before, after)
        for index, flag in ((0, None), (0, 1), (0, "false"), (1, False)):
            pair = job(1, [0, 1]), job(2, [0, 1])
            for item in pair:
                item["cases"][index]["json_schema_matched"] = flag
            with self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, *pair)

    def test_unknowns_hide_transitions_missing_metrics_keep_legacy_grades(self):
        before, after = self.event_pair()
        after["event_metrics"].update(unknown=1, true_positives=0, recall=0, miss_rate=1)
        after["cases"][0]["error_code"] = "event_decision_mismatch"
        for missing in (False, True):
            if missing:
                after["cases"][0].pop("event_decision")
            report = cli.compare("writer", before, after)
            self.assertEqual(report["event_metrics"]["status"], "incomplete")
            self.assertIsNone(report["event_metrics"]["delta"])
            self.assertNotIn("event_decisions", report)
            self.assertNotIn("event_decisions", report["candidate"])
            self.assertIn("Unknown decisions", report["interpretation"])
        before, after = self.event_pair()
        after.pop("event_metrics")
        partial = cli.compare("writer", before, after)
        self.assertEqual(partial["event_metrics"]["status"], "unreported")
        self.assertIsNone(partial["event_metrics"]["delta"])
        before.pop("event_metrics")
        self.assertNotIn("event_metrics", cli.compare("writer", before, after))

    def test_invalid_or_different_expected_event_classes_cannot_be_compared(self):
        for change in ({"unknown": 1}, {"recall": 1}, {"pending": -1}, {"miss_rate": None},
                       {"true_negatives": 2, "false_negatives": 1, "recall": 0.5,
                        "miss_rate": 0.5, "false_positive_rate": 1 / 3}):
            before, after = self.event_pair()
            after["event_metrics"].update(change)
            with self.subTest(change=change), self.assertRaises(cli.Incomparable):
                cli.compare("writer", before, after)

    def test_pair_by_id_and_include_failed_cost(self):
        baseline = job(1, [0, 1, 1, 0])
        candidate = job(2, [1, 0, 1, 0])
        baseline["cases"][0]["error_code"] = "answer_mismatch"
        candidate["cases"][1]["error_code"] = "step_limit_exceeded"
        candidate["cases"].reverse()
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual([report[k] for k in ("fixed", "regressed", "unchanged", "total")], [1, 1, 2, 4])
        self.assertNotIn("turn_checks", report)
        self.assertNotIn("event_decisions", report)
        self.assertNotIn("event_metrics", report)
        self.assertNotIn("event_decisions", report["baseline"])
        self.assertNotIn("continuation_mode", report)
        self.assertNotIn("no_tool_calls", report)
        self.assertNotIn("tool_calls_expected", report["candidate"])
        self.assertNotIn("replayed_batches", report["candidate"])
        self.assertEqual(report["reasoning_effort"], {"matched_pairs": 0, "unreported_pairs": 4})
        self.assertIn("unverified", report["interpretation"])
        self.assertEqual(report["baseline"], {
            "agent_version": 1, "passed": 2, "failed": 2, "pass_rate": .5, "total_steps": 8, "p95_ms": 4,
            "input_tokens": 400, "cached_tokens": 40, "output_tokens": 80,
            "cost_micros": 20, "cost_per_success_micros": 10,
        })
        self.assertNotIn("private-", json.dumps(report))

    def test_event_decisions_are_paired_separately_from_the_grade(self):
        baseline, candidate = job(1, [0, 1, 0, 1]), job(2, [1, 0, 1, 1])
        baseline["cases"][0].update(event_decision="publish", error_code="event_decision_mismatch")
        candidate["cases"][0].update(event_decision="suppress", output="")
        baseline["cases"][1].update(event_decision="suppress", output="")
        candidate["cases"][1].update(event_decision="publish", error_code="event_decision_mismatch")
        baseline["cases"][2].update(event_decision="publish", error_code="answer_mismatch")
        candidate["cases"][2].update(event_decision="publish")
        candidate["cases"].reverse()
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual([report[k] for k in ("fixed", "regressed", "unchanged")], [2, 1, 1])
        self.assertEqual(report["event_decisions"], {
            "total": 3, "publish_to_suppress": 1, "suppress_to_publish": 1, "unchanged": 1,
        })
        for side in ("baseline", "candidate"):
            self.assertEqual(report[side]["event_decisions"], {"publish": 2, "suppress": 1, "mismatched": 1})
        self.assertNotIn("private-", json.dumps(report))

    def test_rejects_invalid_decisions_and_unpaired_event_coverage(self):
        baseline, candidate = job(1, [0, 0]), job(2, [0, 0])
        baseline["cases"][0]["event_decision"] = "publish"
        candidate["cases"][1]["event_decision"] = "publish"
        with self.assertRaises(cli.Incomparable):
            cli.compare(AGENT, baseline, candidate)
        for fields in ({"event_decision": None}, {"event_decision": 1}, {"event_decision": "silence"},
                       {"event_decision": "publish", "checked_turns": [1]},
                       {"event_decision": "publish", "tool_calls_expected": 1},
                       {"error_code": "event_decision_mismatch"}):
            with self.subTest(fields=fields), self.assertRaises(cli.Incomparable):
                before, after = job(1, [0]), job(2, [0])
                for item in (before, after):
                    item["cases"][0].update(fields)
                cli.compare(AGENT, before, after)

    def test_equal_effort_is_paired_by_case_and_missing_pairs_remain_unverified(self):
        levels = ("none", "minimal", "low", "medium", "high", "xhigh")
        baseline, candidate = job(1, [0] * len(levels)), job(2, [1] * len(levels))
        for value in (baseline, candidate):
            for row, level in zip(value["cases"], levels, strict=True):
                row["reasoning_effort"] = level
        candidate["cases"].reverse()
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["reasoning_effort"], {"matched_pairs": 6, "unreported_pairs": 0})
        self.assertEqual(report["fixed"], 6)
        self.assertNotIn("unverified", report["interpretation"])
        self.assertNotIn("xhigh", json.dumps(report))
        del baseline["cases"][0]["reasoning_effort"], candidate["cases"][-1]["reasoning_effort"]
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["reasoning_effort"], {"matched_pairs": 5, "unreported_pairs": 1})
        self.assertIn("unverified", report["interpretation"])

    def test_matching_model_cannot_mask_changed_or_unknown_effort(self):
        for left, right in (
            ({"reasoning_effort": "low"}, {"reasoning_effort": "high"}),
            ({"reasoning_effort": "none"}, {}),
            ({}, {"reasoning_effort": "none"}),
            ({"reasoning_effort": "high"}, {}),
        ):
            baseline, candidate = job(1, [0]), job(2, [1])
            baseline["cases"][0].update(left)
            candidate["cases"][0].update(right)
            with self.subTest(left=left, right=right), self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, baseline, candidate)
        for invalid in (None, "", "medium ", "HIGH", "private-effort", True, 1, [], {}):
            baseline, candidate = job(1, [0]), job(2, [1])
            for value in (baseline, candidate):
                value["cases"][0]["reasoning_effort"] = invalid
            with self.subTest(invalid=invalid), self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, baseline, candidate)

    def test_tool_replay_aggregates_preserve_zero_misses_and_grade(self):
        baseline, candidate = job(1, [0, 1]), job(2, [1, 1])
        baseline["cases"][0].update(error_code="tool_calls_mismatch", tool_calls_expected=2)
        candidate["cases"][0].update(tool_calls_expected=2, tool_calls_observed=2, tool_calls_matched=2)
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual([report["baseline"][k] for k in cli.REPLAY_COUNTERS], [2, 0, 0])
        self.assertEqual([report["candidate"][k] for k in cli.REPLAY_COUNTERS], [2, 2, 2])
        self.assertEqual(report["fixed"], 1)
        self.assertEqual(report["continuation_mode"], {"matched_pairs": 0, "unreported_pairs": 1})
        self.assertNotIn("no_tool_calls", report)
        self.assertNotIn("no_tool_calls_checked", report["baseline"])
        self.assertNotIn("staged_tool_calls", report)
        self.assertNotIn("tool_calls_premature", report["candidate"])
        self.assertIsNone(report["candidate"]["replayed_batches"])
        self.assertNotIn("private-", json.dumps(report))
        for fields in ({"tool_calls_expected": 1}, {"tool_calls_observed": 1}, {"tool_calls_matched": 1},
                       {"tool_calls_expected": True}, {"tool_calls_expected": 9}):
            changed = job(2, [1, 1])
            changed["cases"][0].update({**candidate["cases"][0], **fields})
            with self.subTest(fields=fields), self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, baseline, changed)
        with self.assertRaises(cli.Incomparable):
            cli.compare(AGENT, baseline, job(2, [1, 1]))

    def test_premature_proposals_are_paired_separately_from_whole_case_grades(self):
        baseline, candidate = job(1, [0, 0, 0, 1, 1, 1]), job(2, [0, 0, 0, 1, 1, 1])
        for value, counts in ((baseline, (3, 0, 2)), (candidate, (0, 1, 4))):
            for row, early in zip(value["cases"][:3], counts, strict=True):
                # An unmatched argument can fail a case with zero early proposals.
                row.update(tool_calls_expected=2, tool_calls_observed=5, tool_calls_matched=1,
                           tool_calls_premature=early, error_code="tool_calls_mismatch")
            value["cases"][3].update(tool_calls_expected=2, tool_calls_observed=2,
                                     tool_calls_matched=2, tool_calls_premature=0)
            value["cases"][4].update(tool_calls_expected=2, tool_calls_observed=2, tool_calls_matched=2)
            value["cases"][5].update(tool_calls_expected=0)
        candidate["cases"].reverse()
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["unchanged"], 6)
        self.assertEqual(report["staged_tool_calls"], {"total": 4, "fixed": 1, "regressed": 1, "unchanged": 2})
        self.assertEqual(report["no_tool_calls"]["total"], 1)
        self.assertEqual(report["baseline"]["tool_calls_premature"], 5)
        self.assertEqual(report["candidate"]["tool_calls_premature"], 5)
        self.assertNotIn("private-", json.dumps(report))

    def test_state_and_effects_can_change_in_opposite_directions_under_the_same_grade(self):
        baseline, candidate = job(1, [0, 0, 1]), job(2, [0, 0, 1])
        for value, state, effects in ((baseline, True, False), (candidate, False, True)):
            # The cancellation can notify twice or leave stock reserved.
            value["cases"][0].update(tool_calls_expected=2, tool_calls_observed=2, tool_calls_matched=2,
                                     tool_calls_premature=0, state_matched=state, effects_matched=effects,
                                     error_code="business_outcome_mismatch")
            # A failed tool check takes precedence but both verdicts still count.
            value["cases"][1].update(tool_calls_expected=2, tool_calls_observed=2, tool_calls_matched=1,
                                     tool_calls_premature=1, state_matched=False, effects_matched=False,
                                     error_code="tool_calls_mismatch")
            value["cases"][2].update(tool_calls_expected=1, tool_calls_observed=1, tool_calls_matched=1,
                                     tool_calls_premature=0)
        candidate["cases"].reverse()
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["unchanged"], 3)
        self.assertEqual(report["business_state"], {"total": 2, "fixed": 0, "regressed": 1, "unchanged": 1})
        self.assertEqual(report["business_effects"], {"total": 2, "fixed": 1, "regressed": 0, "unchanged": 1})
        self.assertEqual((report["baseline"]["state_matched"], report["candidate"]["state_matched"]), (1, 0))
        self.assertEqual((report["baseline"]["effects_matched"], report["candidate"]["effects_matched"]), (0, 1))
        self.assertNotIn("private-", json.dumps(report))

    def test_business_verdicts_require_the_same_measured_cases(self):
        baseline, candidate = paired_tool_jobs()
        for value in (baseline, candidate):
            for row in value["cases"][:2]:
                row["tool_calls_premature"] = 0
        report = cli.compare(AGENT, baseline, candidate)
        self.assertNotIn("business_state", report)
        self.assertNotIn("business_effects", report)
        self.assertNotIn("state_matched", report["baseline"])
        baseline["cases"][0].update(state_matched=False, effects_matched=False, error_code="business_outcome_mismatch")
        with self.assertRaisesRegex(cli.Incomparable, "Business outcome coverage"):
            cli.compare(AGENT, baseline, candidate)
        other = deepcopy(candidate)
        other["cases"][1].update(state_matched=True, effects_matched=True)
        with self.assertRaisesRegex(cli.Incomparable, "Business outcome coverage"):
            cli.compare(AGENT, baseline, other)
        candidate["cases"][0].update(state_matched=True, effects_matched=True)
        fixed = cli.compare(AGENT, baseline, candidate)
        for key in ("business_state", "business_effects"):
            self.assertEqual(fixed[key], {"total": 1, "fixed": 1, "regressed": 0, "unchanged": 0})
        del candidate["cases"][0]["tool_calls_premature"]
        with self.assertRaisesRegex(cli.Incomparable, "Inconsistent business"):
            cli.compare(AGENT, baseline, candidate)

    def test_inconsistent_business_verdicts_are_rejected_even_on_both_sides(self):
        for fields in ({"state_matched": True}, {"effects_matched": True},
                       {"state_matched": True, "effects_matched": 1},
                       {"state_matched": False, "effects_matched": True},
                       {"state_matched": True, "effects_matched": True, "error_code": "business_outcome_mismatch"}):
            pair = job(1, [0]), job(2, [0])
            for value in pair:
                value["cases"][0].update(tool_calls_expected=1, tool_calls_observed=1, tool_calls_matched=1,
                                         tool_calls_premature=0, **fields)
            with self.subTest(fields=fields), self.assertRaisesRegex(cli.Incomparable, "Inconsistent business"):
                cli.compare(AGENT, *pair)

    def test_explicit_zero_premature_requires_the_same_coverage_on_each_side(self):
        baseline, candidate = paired_tool_jobs()
        baseline["cases"][0].update(tool_calls_premature=0)
        for other in (None, 1):
            if other is not None:
                candidate["cases"][other].update(tool_calls_premature=0)
            for left, right in ((baseline, candidate), (candidate, baseline)):
                with self.assertRaisesRegex(cli.Incomparable, "Staged tool coverage"):
                    cli.compare(AGENT, left, right)
        del candidate["cases"][1]["tool_calls_premature"]
        candidate["cases"][0].update(tool_calls_premature=0)
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["baseline"]["tool_calls_premature"], 0)
        self.assertEqual(report["candidate"]["tool_calls_premature"], 0)
        self.assertEqual(report["staged_tool_calls"]["unchanged"], 1)

    def test_invalid_premature_counters_are_rejected_even_on_both_sides(self):
        valid = dict(tool_calls_expected=2, tool_calls_observed=3, tool_calls_matched=2,
                     tool_calls_premature=1, error_code="tool_calls_mismatch")
        for fields in (
            {"tool_calls_premature": 0}, {"event_decision": "publish", "tool_calls_premature": 0},
            {"tool_calls_expected": 0, "tool_calls_premature": 0},
            dict(valid, tool_calls_observed=2), dict(valid, error_code="answer_mismatch"),
            *(dict(valid, tool_calls_premature=n) for n in (2, -1, 0.0, True, False, None, "0", [])),
        ):
            baseline, candidate = job(1, [0]), job(2, [0])
            for value in (baseline, candidate):
                value["cases"][0].update(fields)
            with self.subTest(fields=fields), self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, baseline, candidate)

    def test_zero_expected_calls_are_measured_even_with_omitted_observations(self):
        baseline, candidate = job(1, [1, 1]), job(2, [0, 1])
        for value in (baseline, candidate):
            value["cases"][0].update(tool_calls_expected=0, checked_turns=[1],
                                     continuation_mode="disabled", replayed_batches=0)
        candidate["cases"][0].update(tool_calls_observed=2, error_code="tool_calls_mismatch")
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["no_tool_calls"], {"total": 1, "fixed": 0, "regressed": 1, "unchanged": 0})
        self.assertEqual([report["baseline"][k] for k in cli.REPLAY_COUNTERS], [0, 0, 0])
        self.assertEqual([report["candidate"][k] for k in cli.REPLAY_COUNTERS], [0, 2, 0])
        self.assertEqual(report["baseline"]["no_tool_calls_violated"], 0)
        self.assertEqual(report["candidate"]["no_tool_calls_violated"], 1)
        self.assertEqual(report["continuation_mode"], {"matched_pairs": 1, "unreported_pairs": 0})
        self.assertEqual(report["turn_checks"]["unchanged"], 1)
        self.assertEqual(report["regressed"], 1)
        self.assertNotIn("private-", json.dumps(report))

    def test_restraint_transitions_are_independent_of_answer_grades_and_positive_fixtures(self):
        baseline, candidate = job(1, [0, 0, 1]), job(2, [1, 0, 1])
        for value in (baseline, candidate):
            for row in value["cases"][:2]:
                row.update(tool_calls_expected=0, tool_calls_observed=0, tool_calls_matched=0)
            value["cases"][2].update(tool_calls_expected=1, tool_calls_observed=1, tool_calls_matched=1)
        baseline["cases"][0].update(tool_calls_observed=1, error_code="tool_and_answer_mismatch")
        baseline["cases"][1].update(error_code="answer_mismatch")
        candidate["cases"][1].update(tool_calls_observed=1, error_code="tool_and_answer_mismatch")
        candidate["cases"].reverse()
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual([report[k] for k in ("fixed", "regressed", "unchanged")], [1, 0, 2])
        self.assertEqual(report["no_tool_calls"], {"total": 2, "fixed": 1, "regressed": 1, "unchanged": 0})
        for side in ("baseline", "candidate"):
            self.assertEqual(report[side]["no_tool_calls_checked"], 2)
            self.assertEqual(report[side]["no_tool_calls_violated"], 1)
            self.assertEqual([report[side][k] for k in cli.REPLAY_COUNTERS], [1, 2, 1])

    def test_missing_expectation_cannot_stand_in_for_explicit_zero(self):
        for other in ({}, {"tool_calls_expected": 1}):
            baseline, candidate = job(1, [0]), job(2, [0])
            baseline["cases"][0].update(tool_calls_expected=0)
            candidate["cases"][0].update(other)
            for left, right in ((baseline, candidate), (candidate, baseline)):
                with self.subTest(other=other), self.assertRaisesRegex(cli.Incomparable, "expectations differ"):
                    cli.compare(AGENT, left, right)
        for fields in (
            {"tool_calls_observed": 0}, {"tool_calls_matched": 0}, {"tool_calls_expected": None},
            {"tool_calls_expected": False}, {"tool_calls_expected": 0.0}, {"tool_calls_expected": -1},
            {"tool_calls_expected": 0, "tool_calls_matched": 1, "tool_calls_observed": 1},
            {"tool_calls_expected": 0, "event_decision": "publish"},
            {"tool_calls_expected": 0, "error_code": "tool_calls_mismatch"},
            {"tool_calls_expected": 0, "error_code": "tool_and_answer_mismatch"},
            {"tool_calls_expected": 0, "tool_calls_observed": 1, "error_code": "answer_mismatch"},
            {"error_code": "tool_calls_mismatch"},
        ):
            baseline, candidate = job(1, [0]), job(2, [0])
            for value in (baseline, candidate):
                value["cases"][0].update(fields)
            with self.subTest(fields=fields), self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, baseline, candidate)
        passed = job(1, [1])
        passed["cases"][0].update(tool_calls_expected=0, tool_calls_observed=1)
        with self.assertRaises(cli.Incomparable):
            cli.index_cases(passed, AGENT)

    def test_batch_counts_measure_reconstruction_without_constraining_comparison(self):
        baseline, candidate = paired_tool_jobs()
        for value in (baseline, candidate):
            value["cases"][0].update(continuation_mode="checkpoint", replayed_batches=0)
            value["cases"][1].update(continuation_mode="disabled", replayed_batches=0)
        # Replaying the same batch on three requests can exceed the fixture count.
        candidate["cases"][0].update(replayed_batches=3, steps=4)
        candidate["cases"].reverse()
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["continuation_mode"], {"matched_pairs": 2, "unreported_pairs": 0})
        self.assertEqual(report["baseline"]["replayed_batches"], 0)
        self.assertEqual(report["candidate"]["replayed_batches"], 3)
        self.assertEqual(report["fixed"], 1)
        self.assertNotIn("private-", json.dumps(report))
        del candidate["cases"][1]["replayed_batches"]
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["baseline"]["replayed_batches"], 0)
        self.assertIsNone(report["candidate"]["replayed_batches"])

    def test_mixed_legacy_fixtures_leave_mode_and_totals_unverified(self):
        baseline, candidate = paired_tool_jobs()
        for value in (baseline, candidate):
            value["cases"][0].update(continuation_mode="checkpoint", replayed_batches=2)
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["continuation_mode"], {"matched_pairs": 1, "unreported_pairs": 1})
        self.assertIn("continuation modes remain unverified", report["interpretation"])
        self.assertIsNone(report["baseline"]["replayed_batches"])
        self.assertIsNone(report["candidate"]["replayed_batches"])

    def test_continuation_mismatch_or_missing_on_one_side_is_incomparable(self):
        baseline, candidate = paired_tool_jobs()
        baseline["cases"][0].update(continuation_mode="disabled", replayed_batches=0)
        for left, right in ((baseline, candidate), (candidate, baseline)):
            with self.assertRaisesRegex(cli.Incomparable, "Continuation mode differs"):
                cli.compare(AGENT, left, right)
        candidate["cases"][0].update(continuation_mode="checkpoint", replayed_batches=0)
        with self.assertRaisesRegex(cli.Incomparable, "Continuation mode differs"):
            cli.compare(AGENT, baseline, candidate)

    def test_inconsistent_continuation_receipts_are_rejected_even_when_identical(self):
        for fields in (
            {"continuation_mode": None}, {"continuation_mode": "private-invalid"}, {"continuation_mode": []},
            {"replayed_batches": 0}, {"continuation_mode": "disabled", "replayed_batches": 1},
            *({"continuation_mode": "checkpoint", "replayed_batches": n} for n in (-1, 1.5, True, "0", None)),
        ):
            baseline, candidate = paired_tool_jobs()
            for value in (baseline, candidate):
                value["cases"][0].update(fields)
            with self.subTest(fields=fields), self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, baseline, candidate)
        baseline, candidate = paired_tool_jobs()
        for value in (baseline, candidate):
            value["cases"][2].update(continuation_mode="disabled")
        with self.assertRaises(cli.Incomparable):
            cli.compare(AGENT, baseline, candidate)

    def test_turn_pairs_can_change_under_unchanged_case_grades(self):
        baseline, candidate = job(1, [0, 0, 1]), job(2, [0, 0, 1])
        for value in (baseline, candidate):
            value["cases"][0]["checked_turns"] = [1, 3]
            value["cases"][1]["checked_turns"] = [1]
        baseline["cases"][0].update(failed_turns=[1], error_code="turn_checks_mismatch")
        candidate["cases"][1].update(failed_turns=[1], error_code="turn_checks_mismatch")
        candidate["cases"].reverse()
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["unchanged"], 3)
        self.assertEqual(report["turn_checks"], {"total": 3, "fixed": 1, "regressed": 1, "unchanged": 1})
        for version in ("baseline", "candidate"):
            self.assertEqual(report[version]["checked_turn_count"], 3)
            self.assertEqual(report[version]["failed_turn_count"], 1)
        self.assertNotIn("private-", json.dumps(report))
        self.assertNotIn("failed_turns", json.dumps(report))

    def test_reject_inconsistent_or_malformed_turn_grades(self):
        baseline = job(1, [1])
        baseline["cases"][0]["checked_turns"] = [1, 3]
        candidate = job(2, [1])
        candidate["cases"][0].update(checked_turns=[1, 3], failed_turns=[1])
        with self.assertRaises(cli.Incomparable):
            cli.compare(AGENT, baseline, candidate)
        for fields in ({"checked_turns": [1]}, {"checked_turns": [3, 1]}, {"checked_turns": [True, 3]},
                       {"checked_turns": [1, 1]}, {"checked_turns": "1"}, {"checked_turns": [1, 4]},
                       {"checked_turns": [1, 3], "failed_turns": None}, {"failed_turns": [1]},
                       {"checked_turns": [1, 3], "failed_turns": [2]}, {"checked_turns": [1, 3], "failed_turns": [1, 1]},
                       {"checked_turns": [1, 3], "error_code": "turn_checks_mismatch"}):
            candidate = job(2, [0])
            candidate["cases"][0].update(fields)
            with self.subTest(fields=fields), self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, baseline, candidate)

    def test_nearest_rank_and_undefined_cost(self):
        baseline = job(1, [0] * 20)
        baseline["cases"][-1]["elapsed_ms"] = 8000
        candidate = job(2, [1] * 20)
        for row in candidate["cases"]:
            row["cost_micros"] = 0
        report = cli.compare(AGENT, baseline, candidate)
        self.assertEqual(report["baseline"]["p95_ms"], 19)
        self.assertIsNone(report["baseline"]["cost_per_success_micros"])
        self.assertEqual(report["candidate"]["cost_per_success_micros"], 0)
        self.assertEqual(report["fixed"], 20)

    def test_incomplete_meter_never_returns_a_partial_sum(self):
        candidate = job(2, [1, 1])
        for meter in cli.METERS:
            del candidate["cases"][0][meter]
        result = cli.compare(AGENT, job(1, [1, 1]), candidate)["candidate"]
        for field in (*cli.METERS, "cost_per_success_micros"):
            self.assertIsNone(result[field])

    def test_identity_suite_and_job_rejections(self):
        for fields in (
            {"agent_id": "private-other"}, {"agent_version": 1}, {"agent_version": 0},
            {"job_id": FIRST}, {"suite_version": 2}, {"suite_sha256": "a" * 64},
            {"suite_sha256": ""}, {"status": "RUNNING"}, {"status": "CANCELED"}, {"status": "FAILED"},
            {"errors": 1}, {"failure_code": "private-error"}, {"completed": 1}, {"total": 3},
            {"passed": 2, "failed": 0}, {"passed": True}, {"cases": []}, {"cases": [None, None]},
        ):
            with self.subTest(fields=fields), self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, job(1, [1, 0]), {**job(2, [1, 0]), **fields})

    def test_case_and_model_rejections(self):
        for fields in (
            {"id": "private-other"}, {"id": "private-case-1"}, {"id": ""}, {"status": "ERROR"},
            {"status": "NO_GRADE"}, {"error_code": "private-error"}, {"model": "private-other"},
            {"model": "  "}, {"model": "[redacted]"}, {"elapsed_ms": float("nan")}, {"elapsed_ms": -1},
            {"elapsed_ms": float("inf")}, {"steps": False}, {"steps": -1}, {"cached_tokens": 101},
            {"input_tokens": -1}, {"cost_micros": True}, {"output_tokens": "20"},
        ):
            candidate = job(2, [1, 0])
            candidate["cases"][0].update(fields)
            with self.subTest(fields=fields), self.assertRaises(cli.Incomparable):
                cli.compare(AGENT, job(1, [1, 0]), candidate)
        baseline, candidate = job(1, [0]), job(2, [1])
        del baseline["cases"][0]["model"], candidate["cases"][0]["model"]
        with self.assertRaises(cli.Incomparable):
            cli.compare(AGENT, baseline, candidate)

    def test_cli_only_uses_authorized_job_detail_reads_and_hides_raw_data(self):
        reads = []
        first, second = job(1, [1, 0]), job(2, [1, 1])
        for value in (first, second):
            value["cases"][0].update(tool_calls_expected=2, tool_calls_observed=2,
                                     tool_calls_matched=2, tool_calls_premature=0)
        first["cases"][1].update(tool_calls_expected=0, tool_calls_observed=1, error_code="tool_calls_mismatch")
        second["cases"][1].update(tool_calls_expected=0)
        prefix = f"/v1/agent-api/agents/{AGENT}/eval-jobs/"

        class Fixture(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                reads.append(self.path)
                value = {prefix + FIRST: first, prefix + SECOND: second}.get(self.path)
                if self.headers.get("Authorization") != "Bearer private-token" or value is None:
                    self.send_error(403)
                    return
                body = json.dumps(value).encode()
                self.send_response(403 if "error" in value else 200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        with HTTPServer(("127.0.0.1", 0), Fixture) as server, tempfile.TemporaryDirectory() as work:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .02})
            thread.start()
            try:
                env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "PYTHONPATH"))}
                env.update(LAMP_GATEWAY=f"http://127.0.0.1:{server.server_port}", LAMP_CREATOR_TOKEN="private-token",
                           NO_PROXY="localhost,127.0.0.1", no_proxy="localhost,127.0.0.1")
                command = [sys.executable, str(Path(cli.__file__).resolve()), AGENT, FIRST, SECOND]
                measured = deepcopy(second)
                unmatched = deepcopy(second)
                unmatched["cases"][0]["reasoning_effort"] = "high"
                unmeasured = deepcopy(second)
                del unmeasured["cases"][0]["tool_calls_premature"]
                for change, expected_code in (({}, 0), (unmatched, 2), (unmeasured, 2), (job(2, [1, 1]), 2),
                                              ({"suite_version": 7}, 2), ({"job_id": FIRST}, 2),
                                              ({"error": "private-upstream-error"}, 1)):
                    reads.clear()
                    second.clear()
                    second.update({**measured, **change})
                    result = subprocess.run(command, cwd=work, env=env, capture_output=True, text=True, timeout=15, check=False)
                    self.assertEqual(result.returncode, expected_code)
                    self.assertEqual(reads, [prefix + FIRST, prefix + SECOND])
                    self.assertNotIn("private-", result.stdout + result.stderr)
                    if expected_code:
                        self.assertEqual(result.stdout, "")
                        self.assertNotEqual(result.stderr, "")
                    else:
                        report = json.loads(result.stdout)
                        self.assertEqual(report["fixed"], 1)
                        self.assertEqual(report["no_tool_calls"]["fixed"], 1)
                        self.assertEqual(report["baseline"]["tool_calls_premature"], 0)
                        self.assertEqual(report["staged_tool_calls"]["unchanged"], 1)
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()
