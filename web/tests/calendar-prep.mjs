// Node 22.6+ · node --experimental-strip-types --test tests/calendar-prep.mjs
import assert from "node:assert/strict";
import test from "node:test";
import { calendarChange, matchingApproval, matchingCalendarResult } from "../lib/calendarPrep.ts";
import { calendarAccess, missingCalendarAccess, eligibleAccounts, emptySnapshot, googleEvents, googleOwnedEvents, googleRead, prepAccounts } from "../lib/connectorSnapshots.ts";

test("Only the current installed agent's complete policy can prove an access gap", () => {
  const id = "lumi";
  const profile = {
    definition: { agent_id: id, latest_version: 3, status: "ACTIVE", owner_user_id: "another-member" },
    version: { agent_id: id, version: 3, system_prompt: "PRIVATE", tool_policy: {
      always_loaded_tools: ["gcal_list_events"], allowed_tools: ["gcal_create_event", "PRIVATE"],
      connector_scopes: { google: [googleRead.calendar, googleOwnedEvents, "PRIVATE"] },
    } },
  };
  const access = calendarAccess(id, profile);
  assert.deepEqual(access, { list: true, create: true, read: true, owned: true, editable: false });
  assert.deepEqual(missingCalendarAccess(access, { scopes: [googleRead.calendar, googleOwnedEvents] }), []);
  assert.deepEqual(missingCalendarAccess(access, { scopes: [googleEvents, googleRead.calendar] }), ["calendar.events"]);
  const inspect = policy => calendarAccess(id, { ...profile, version: { ...profile.version, tool_policy: policy } });
  assert.deepEqual(missingCalendarAccess(inspect({ ...profile.version.tool_policy, connector_scopes: { google: [googleEvents] } })),
    ["calendar.readonly"]);
  assert.deepEqual(missingCalendarAccess(inspect({ allowed_tools: null, always_loaded_tools: [] })),
    ["gcal_list_events", "gcal_create_event", "calendar.readonly", "calendar.events.owned"]);
  assert.deepEqual(missingCalendarAccess(inspect({ ...profile.version.tool_policy, allowed_tools: [] })), ["gcal_create_event"]);
  assert.equal(inspect({}), undefined);
  assert.equal(inspect({ allowed_tools: "gcal_list_events", always_loaded_tools: [] }), undefined);
  assert.equal(inspect({ ...profile.version.tool_policy, connector_scopes: { google: "PRIVATE" } }), undefined);
  for (const change of [{ definition: { ...profile.definition, agent_id: "someone-else" } },
    { version: { ...profile.version, agent_id: "other" } }, { version: { ...profile.version, version: 2 } },
    { definition: { ...profile.definition, status: "INACTIVE" } }, { version: undefined }]) {
    assert.equal(calendarAccess(id, { ...profile, ...change }), undefined);
  }
  assert.equal(calendarAccess(id, undefined), undefined);
  assert.deepEqual(missingCalendarAccess(undefined), []);
});

test("Separate, active, exact Google grants only", () => {
  const read = googleRead.calendar, kind = "google_calendar_prep";
  const account = (n, scopes, provider = "google", status = "ACTIVE") => ({
    id: "f12b0501-3cbb-4740-a600-1ffa0db0088" + n, provider, status, scopes,
  });
  const connections = [account(0, [read]), account(1, [read, googleOwnedEvents]), account(2, [googleEvents, read]),
    account(3, [googleRead.events]), account(4, [read, googleRead.mail]), account(5, [read, googleOwnedEvents, googleEvents]),
    account(6, [read, read]), account(7, [read, googleEvents], "google", "REVOKED"), account(8, [read], "github"),
    account(9, [googleOwnedEvents]), account(10, [read])];
  const catalog = { configured_providers: ["google"], connections };
  assert.deepEqual(eligibleAccounts(catalog, kind), connections.slice(0, 1));
  assert.deepEqual(prepAccounts(catalog, connections[0].id), connections.slice(1, 3));
  assert.deepEqual(prepAccounts(catalog, connections[1].id.toUpperCase()), [connections[2]]);
  assert.deepEqual(eligibleAccounts(catalog, "google_calendar_next_24h"), [connections[0], ...connections.slice(3, 5), connections[6], connections[10]]);
  assert.deepEqual(emptySnapshot(kind), {kind, connection_id: "", prep_connection_id: ""});
  assert.deepEqual(emptySnapshot("gmail_unread_counts"), {kind: "gmail_unread_counts", connection_id: ""});
  catalog.configured_providers = [];
  assert.deepEqual(eligibleAccounts(catalog, kind), []);
  assert.deepEqual(prepAccounts(catalog, connections[0].id), []);
});

const draft = { previous_start: "2027-04-19T16:00:00Z", start: "2027-04-19T15:40:00Z",
  prep_start: "2027-04-19T15:25:00Z", prep_end: "2027-04-19T15:40:00Z", shift_minutes: -20 };
const proposal = {
  item_id: "prep-" + "ab".repeat(32), action_hash: "12".repeat(32), session_id: "s", agent_id: "calendar-helper", agent_version: 1,
  source_run_id: "r", action_kind: "calendar_prep", target_connector: "gcal", expires_at: draft.prep_start,
  draft_payload: draft, status: "PENDING_APPROVAL", foreground_prompt: "Reserve a private preparation block.",
};
const queued = { ...proposal, status: "APPROVED", approval_run_id: "run", execution_status: "QUEUED" };
const success = { ...queued, execution_status: "VERIFIED" };
const receipt = { item: queued, session_id: "s", execution_run_id: "run" };

test("Preview is a fixed interval ending at the new start, with a real UTC timestamp and signed direction", () => {
  assert.equal(calendarChange(proposal).shift, -20);
  for (const field of [{ shift_minutes: 20 }, { shift_minutes: "-20" }, { shift_minutes: -20.1 }, { prep_end: draft.previous_start },
    { prep_start: draft.start }, { previous_start: "2027-04-19T15:50:00Z", shift_minutes: -10 },
    { previous_start: "2027-04-19T16:00:00" }, { previous_start: "2027-02-30T16:00:00Z" }, { guests: [] }]) {
    assert.equal(calendarChange({ ...proposal, draft_payload: { ...draft, ...field } }), undefined);
  }
  for (const field of [{ expires_at: draft.start }, { execution_status: "VERIFIED" }, { approval_run_id: "r" },
    { target_connector: "gmail" }, { item_id: "invalid" }, { action_hash: "" }, { action_kind: "foreground_task" }]) {
    assert.equal(calendarChange({ ...proposal, ...field }), undefined);
  }
});

test("Only the same approved execution can report a terminal result", () => {
  assert(matchingApproval(proposal, receipt));
  assert(matchingApproval(proposal, { ...receipt, item: success }));
  assert(!matchingApproval(proposal, { ...receipt, execution_run_id: "another" }));
  assert(!matchingApproval(proposal, { ...receipt, session_id: "another" }));
  for (const field of [{ agent_id: "other" }, { agent_version: 2 }, { target_account_label: "Other" }, { source_run_id: "other" },
    { approval_run_id: "another" }, { action_hash: "b".repeat(64) }, { item_id: "prep-" + "8".repeat(64) },
    { execution_status: "COMPLETED" }, { execution_status: undefined }, { execution_status: "toString" },
    { draft_payload: { ...draft, previous_start: "2027-04-19T15:10:00Z", shift_minutes: 30 } }]) {
    assert(!matchingApproval(proposal, { ...receipt, item: { ...queued, ...field } }));
    assert(!matchingCalendarResult(queued, { ...success, ...field }));
  }
  for (const status of ["VERIFIED", "STALE", "FAILED", "UNCERTAIN"]) {
    const terminal = { ...queued, execution_status: status };
    assert(matchingCalendarResult(queued, terminal));
    assert(!matchingCalendarResult(terminal, queued));
  }
});
