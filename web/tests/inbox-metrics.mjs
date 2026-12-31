// Node 22.6+ · node --experimental-strip-types --test tests/inbox-metrics.mjs
import assert from "node:assert/strict";
import test from "node:test";
import { validInboxMetrics } from "../lib/inboxMetrics.ts";

const metrics = {
  window_start: "2026-12-01T00:00:00Z", as_of: "2026-12-31T00:00:00Z",
  proposed: 12, pending: 1, approved: 6, dismissed: 2, expired: 3, info_only: 4,
  calendar_approved: 5, queued: 2, verified: 1, stale: 1, conflicts: 1, uncertain: 1, failed: 0,
  adoption_rate: 0.75, verified_rate: 1 / 3,
};

test("Decision and calendar rates use distinct denominators", () => {
  assert(validInboxMetrics(metrics));
  for (const field of [{ adoption_rate: 6 / 12 }, { adoption_rate: null }, { verified_rate: 1 / 5 }, { verified_rate: 1 / 4 },
    { verified_rate: null }, { conflicts: 2 }, { conflicts: -1 }, { queued: 1.5, verified: 1.5 },
    { approved: 4, proposed: 10, adoption_rate: 4 / 6 }, { info_only: "4" }, { info_only: 2 ** 54 },
    { window_start: "2026-11-01T00:00:00Z" }, { as_of: "invalid" }]) {
    assert.equal(validInboxMetrics({ ...metrics, ...field }), false);
  }
  for (const key of Object.keys(metrics)) assert(!validInboxMetrics({ ...metrics, [key]: undefined }));
});

test("Unknown is distinct from a measured zero, including while all checks are queued", () => {
  const waiting = { ...metrics, queued: 5, verified: 0, stale: 0, conflicts: 0, uncertain: 0, verified_rate: null };
  assert(validInboxMetrics(waiting));
  assert(!validInboxMetrics({ ...waiting, verified_rate: 0 }));
  assert(validInboxMetrics({ ...waiting, queued: 4, failed: 1, verified_rate: 0 }));
  const empty = { ...waiting, proposed: 4, approved: 0, dismissed: 0, calendar_approved: 0, queued: 0, adoption_rate: null };
  assert(validInboxMetrics(empty));
  assert(!validInboxMetrics({ ...empty, adoption_rate: 0 }));
  assert(validInboxMetrics({ ...empty, dismissed: 1, proposed: 5, adoption_rate: 0 }));
});
