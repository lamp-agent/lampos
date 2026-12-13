import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { LamposClient } from "../dist/index.js";

const fixtures = JSON.parse(readFileSync(new URL("../../contracts.json", import.meta.url), "utf8"));
const { schemaGraded: job, schemaSuite: suite } = fixtures;
const request = fixtures.schemaAssessments[0].body;
const client = fetchImpl => new LamposClient({ baseUrl: "https://example.test", fetchImpl, accessToken: "fixture" }).creator;
const submit = (api, cases) => api.publishEvalSuite("writer", cases, { expectedVersion: 0, operationId: request.operation_id });
const sample = answer => ({ id: "sample", prompt: "Return an object.", grader: "json_schema", answer });
const closed = properties => ({ type: "object", properties, required: [Object.keys(properties)[0]], additionalProperties: false });
const text = fields => JSON.stringify(closed(fields));
const names = n => Object.fromEntries(Array.from({ length: n }, (_, i) => ["v" + i, { type: "boolean" }]));
const tree = n => text({ a: closed(names(31)), b: closed(names(n - 34)) });

function nested(depth) {
  let node = { type: "integer" };
  for (let i = 2; i < depth; i++) node = { type: "array", maxItems: 64, minItems: 0, items: node };
  return text({ x: node });
}

test("raw schema suite retains exact bytes and independent final verdicts", async () => {
  const api = client(async (url, init) => {
    if (init.method === "POST") {
      assert.deepEqual(JSON.parse(init.body), request);
      return Response.json(suite, { status: 201 });
    }
    return Response.json(job);
  });
  assert.deepEqual(await submit(api, request.cases), suite);
  const result = await api.getEvalJob("writer", job.job_id);
  assert.deepEqual(result, job);
  assert.deepEqual(result.cases.map(row => row.json_schema_matched), [true, false, false, undefined, true]);
  assert.deepEqual(result.cases.slice(0, 3).map(row => row.error_code),
    ["turn_checks_mismatch", "json_schema_mismatch", "invalid_json_output"]);
});

test("bounded schema dialect preserves Unicode and exact integer bounds", async () => {
  const base = text({ x: { type: "string", const: "🚚", minLength: 1, maxLength: 1 } });
  for (const answer of [
    base, base + " ".repeat(4096 - Buffer.byteLength(base)), tree(64), nested(5), text(names(32)),
    text({ ["界".repeat(26) + "ab"]: { type: "boolean", const: false } }),
    text({ x: { type: "integer", minimum: -1e9, maximum: 1e9 }, empty: { type: "string", const: "", maxLength: 0 } }),
    text({ x: { type: "string", enum: Array.from({ length: 32 }, (_, i) => String(i)) } }),
    text({ x: { type: "string", const: 'a":[{}], "{key}":1e9' } }),
  ]) {
    const api = client(async (url, init) => {
      assert.equal(JSON.parse(init.body).cases[0].answer, answer);
      return Response.json(suite, { status: 201 });
    });
    await submit(api, [{ ...sample(answer), event_payload: "{}" }]);
  }
});

test("invalid final and intermediate schemas stay local", async () => {
  const api = client(() => assert.fail("Unexpected request"));
  const root = text({ v: { type: "integer", minimum: 1 } });
  for (const answer of [
    null, {}, "", "{}", "[]", '{"type":"boolean"}', root + "{}", root.padEnd(4097),
    root.replace('"minimum":1', '"minimum":1.0'), root.replace('"minimum":1', '"minimum":1e0'),
    root.replace('"minimum":1', '"minimum":NaN'),
    root.replace('"type":"integer"', '"type":"integer","\\u0074ype":"integer"'),
    root.replace('"v"', '"\\ud800"'), tree(65), nested(6), text(names(33)),
    text({ ["界".repeat(27)]: { type: "string" } }),
    text({ v: { type: "string", enum: Array.from({ length: 33 }, (_, i) => String(i)) } }),
    ...fixtures.invalidSchemaNodes.map(value => text({ value })),
  ]) {
    await assert.rejects(submit(api, [sample(answer)]), TypeError);
    const first = { id: "first", prompt: "Begin", followups: ["Finish"], answer: "OK",
      turn_checks: [{ turn: 1, answer, grader: "json_schema" }] };
    await assert.rejects(submit(api, [first]), TypeError);
  }
  await assert.rejects(submit(api, [{ ...sample(""), event_payload: "{}", expect_suppressed: true }]), TypeError);
});

test("exact JSON preflight preserves numeric spelling", async () => {
  function cases(answer) {
    const reference = { answer, grader: "json_equal" };
    return [
      { id: "final", prompt: "Finish", ...reference },
      { id: "event", prompt: "Publish", event_payload: "{}", ...reference },
      { id: "first", prompt: "Begin", followups: ["Finish"], answer: "OK", turn_checks: [{ turn: 1, ...reference }] },
    ];
  }
  const nestedJSON = "[".repeat(32) + "0" + "]".repeat(32);
  const largest = "1e" + "9".repeat(4094);
  for (const raw of [...fixtures.validJSONReferences, largest, nestedJSON]) {
    const api = client(async (_, init) => {
      assert.deepEqual(JSON.parse(init.body).cases, cases(raw));
      return Response.json(suite, { status: 201 });
    });
    await submit(api, cases(raw));
  }
  const api = client(() => assert.fail("Unexpected request"));
  for (const raw of [...fixtures.invalidJSONReferences, largest + "9", "[" + nestedJSON + "]"]) {
    for (const item of cases(raw)) await assert.rejects(submit(api, [item]), TypeError);
  }
});

test("validate case verdicts on detail and idempotent submission", async () => {
  const malformed = { status: 502, code: "invalid_response" };
  for (const [valid, rows] of [[true, fixtures.validCaseVerdicts], [false, fixtures.invalidCaseVerdicts]]) {
    for (const verdict of rows) {
      const { status } = verdict;
      const detail = { ...job, total: 1, completed: 1, passed: Number(status === "PASSED"),
        failed: Number(status === "FAILED"), errors: Number(status === "ERROR"),
        cases: [{ id: "test", elapsed_ms: 100, steps: 4, ...verdict }] };
      const api = client(async () => Response.json(detail));
      for (const read of [
        () => api.getEvalJob("writer", job.job_id),
        () => api.startEvalJob("writer", { suite, agentVersion: 2, operationId: request.operation_id }),
      ]) {
        if (valid) assert.deepEqual(await read(), detail);
        else await assert.rejects(read(), malformed, JSON.stringify(verdict));
      }
    }
  }
  await assert.rejects(client(async () => Response.json({ items: [job] })).listEvalJobs("writer"), malformed);
});
