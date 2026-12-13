import io
import json
import unittest
from pathlib import Path
from typing import get_args
from unittest.mock import patch

from lampos_sdk import EvalGrader, LamposClient, LamposError

FIXTURES = json.loads((Path(__file__).resolve().parents[2] / "contracts.json").read_text(encoding="utf8"))
REQUEST = FIXTURES["schemaAssessments"][0]["body"]
SUITE = FIXTURES["schemaSuite"]
JOB = FIXTURES["schemaGraded"]


def reply(value):
    return io.BytesIO(json.dumps(value).encode())


def closed(fields):
    return {"type": "object", "properties": fields, "required": [next(iter(fields))], "additionalProperties": False}


def text(fields):
    return json.dumps(closed(fields), ensure_ascii=False, separators=(",", ":"))


def names(count):
    return {f"v{i}": {"type": "boolean"} for i in range(count)}


def tree(count):
    # Root, two object nodes and 31 leaves under the first object.
    return text({"a": closed(names(31)), "b": closed(names(count - 34))})


def nested(depth):
    node = {"type": "integer"}
    for _ in range(depth - 2):
        node = {"type": "array", "maxItems": 64, "minItems": 0, "items": node}
    return text({"x": node})


def sample(answer):
    return {"id": "sample", "prompt": "Return an object.", "answer": answer, "grader": "json_schema"}


class SchemaGradingTests(unittest.TestCase):
    def setUp(self):
        self.api = LamposClient("https://example.test", access_token="fixture").creator

    def submit(self, cases):
        return self.api.publish_eval_suite("writer", cases, expected_version=0, operation_id=REQUEST["operation_id"])

    def test_raw_suite_and_independent_final_verdict(self):
        self.assertIn("json_schema", get_args(EvalGrader))
        with patch("urllib.request.urlopen", side_effect=[reply(SUITE), reply(JOB)]) as send:
            self.assertEqual(self.submit(REQUEST["cases"]), SUITE)
            self.assertEqual(json.loads(send.call_args.args[0].data), REQUEST)
            result = self.api.get_eval_job("writer", JOB["job_id"])
        self.assertEqual(result, JOB)
        rows = result["cases"]
        self.assertEqual([r.get("json_schema_matched") for r in rows], [True, False, False, None, True])
        self.assertEqual([r["error_code"] for r in rows[:3]],
                         ["turn_checks_mismatch", "json_schema_mismatch", "invalid_json_output"])

    def test_limits_and_unicode_are_preserved(self):
        base = text({"x": {"type": "string", "const": "🚚", "minLength": 1, "maxLength": 1}})
        allowed = [
            base, base.ljust(4096 - len(base.encode()) + len(base)), tree(64), nested(5), text(names(32)),
            text({"界" * 26 + "ab": {"type": "boolean", "const": False}}),
            text({"x": {"type": "integer", "minimum": -10**9, "maximum": 10**9},
                  "empty": {"type": "string", "const": "", "maxLength": 0}}),
            text({"x": {"type": "string", "enum": [str(i) for i in range(32)]}}),
            text({"x": {"type": "string", "const": 'a":[{}], "{key}":1e9'}}),
        ]
        for raw in allowed:
            with self.subTest(raw=raw[:70]), patch("urllib.request.urlopen", return_value=reply(SUITE)) as send:
                self.submit([{**sample(raw), "event_payload": "{}"}])
                self.assertEqual(json.loads(send.call_args.args[0].data)["cases"][0]["answer"], raw)

    def test_invalid_schema_rejected_before_transport_for_final_and_intermediate_answers(self):
        root = text({"v": {"type": "integer", "minimum": 1}})
        bad = [None, {}, "", "{}", "[]", '{"type":"boolean"}', root + "{}", root.ljust(4097),
               root.replace('"minimum":1', '"minimum":1.0'), root.replace('"minimum":1', '"minimum":1e0'),
               root.replace('"minimum":1', '"minimum":NaN'),
               root.replace('"type":"integer"', r'"type":"integer","\u0074ype":"integer"'),
               root.replace('"v"', r'"\ud800"'), tree(65), nested(6), text(names(33)),
               text({"界" * 27: {"type": "string"}}),
               text({"v": {"type": "string", "enum": [str(i) for i in range(33)]}})]
        bad.extend(text({"value": value}) for value in FIXTURES["invalidSchemaNodes"])
        with patch("urllib.request.urlopen") as send:
            for raw in bad:
                for case in (sample(raw), {"id": "first", "prompt": "Begin", "followups": ["Finish"], "answer": "OK",
                                            "turn_checks": [{"turn": 1, "answer": raw, "grader": "json_schema"}]}):
                    with self.subTest(answer=str(raw)[:80]), self.assertRaises(ValueError):
                        self.submit([case])
            with self.assertRaises(ValueError):
                self.submit([{**sample(""), "event_payload": "{}", "expect_suppressed": True}])
            send.assert_not_called()

    def test_exact_json_preflight_preserves_numeric_spelling(self):
        def cases(raw):
            reference = {"answer": raw, "grader": "json_equal"}
            return [
                {"id": "final", "prompt": "Finish", **reference},
                {"id": "event", "prompt": "Publish", "event_payload": "{}", **reference},
                {"id": "first", "prompt": "Begin", "followups": ["Finish"], "answer": "OK",
                 "turn_checks": [{"turn": 1, **reference}]},
            ]

        nested_json = "[" * 32 + "0" + "]" * 32
        largest = "1e" + "9" * 4094
        for raw in [*FIXTURES["validJSONReferences"], largest, nested_json]:
            with self.subTest(raw=raw[:40]), patch("urllib.request.urlopen", return_value=reply(SUITE)) as send:
                self.submit(cases(raw))
                self.assertEqual(json.loads(send.call_args.args[0].data)["cases"], cases(raw))
        with patch("urllib.request.urlopen") as send:
            for raw in [*FIXTURES["invalidJSONReferences"], largest + "9", "[" + nested_json + "]"]:
                for case in cases(raw):
                    with self.subTest(case=case["id"], raw=raw[:40]), self.assertRaises(ValueError):
                        self.submit([case])
            send.assert_not_called()

    def test_case_verdicts_on_detail_and_idempotent_submission(self):
        def start():
            return self.api.start_eval_job("writer", suite=SUITE, agent_version=2, operation_id=REQUEST["operation_id"])

        def detail():
            return self.api.get_eval_job("writer", JOB["job_id"])

        for valid, key in ((True, "validCaseVerdicts"), (False, "invalidCaseVerdicts")):
            for verdict in FIXTURES[key]:
                status = verdict["status"]
                job = dict(JOB, total=1, completed=1, passed=int(status == "PASSED"), failed=int(status == "FAILED"),
                           errors=int(status == "ERROR"), cases=[dict(id="test", elapsed_ms=100, steps=4, **verdict)])
                for read in (start, detail):
                    with self.subTest(verdict=verdict, read=read.__name__), patch("urllib.request.urlopen", return_value=reply(job)):
                        if valid:
                            self.assertEqual(read(), job)
                        else:
                            with self.assertRaises(LamposError) as invalid:
                                read()
                            self.assertEqual((invalid.exception.status, invalid.exception.code), (502, "invalid_response"))
        with patch("urllib.request.urlopen", return_value=reply({"items": [JOB]})), self.assertRaises(LamposError):
            self.api.list_eval_jobs("writer")
