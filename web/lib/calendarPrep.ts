import type { InboxActionResponse, ProactiveInboxItem } from "./gateway";

export const calendarOutcomes = {
  QUEUED: ["Approved · Awaiting confirmation", "Google Calendar has not confirmed the block yet."],
  VERIFIED: ["Block verified", "Google Calendar confirmed the private block with no guests or reminders."],
  STALE: ["Skipped · Details changed", "No write attempted. Check the meeting, the time slot and the selected calendar."],
  FAILED: ["Stopped before writing", "Check both connections, the schedule and the agent’s permissions."],
  UNCERTAIN: ["Result uncertain", "The block may already exist. Check Google Calendar before taking any further action."],
} satisfies Record<NonNullable<ProactiveInboxItem["execution_status"]>, [string, string]>;

export function isCalendarItem(item: ProactiveInboxItem) {
  // A damaged calendar proposal must never fall through to generic approval.
  return item.action_kind === "calendar_prep" || /^prep-[0-9a-f]{64}$/.test(item.item_id);
}

function utc(value: unknown) {
  if (typeof value !== "string" || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/.test(value)) return NaN;
  const ms = Date.parse(value);
  return Number.isFinite(ms) && new Date(ms).toISOString().slice(0, 19) === value.slice(0, 19) ? ms : NaN;
}

// Only render the fixed five fields the calendar worker will use. A changed
// or incomplete preview cannot be approved through the generic task path.
export function calendarChange(item: ProactiveInboxItem) {
  const draft = item.draft_payload;
  if (item.action_kind !== "calendar_prep" || item.target_connector !== "gcal" ||
    typeof item.item_id !== "string" || !/^prep-[0-9a-f]{64}$/.test(item.item_id) ||
    typeof item.action_hash !== "string" || !/^[0-9a-f]{64}$/.test(item.action_hash) ||
    (item.target_account_label !== undefined && typeof item.target_account_label !== "string") ||
    !item.session_id || !item.agent_id || !item.source_run_id || typeof item.expires_at !== "string" ||
    !draft || Object.keys(draft).length !== 5) return;
  const from = utc(draft.previous_start), to = utc(draft.start);
  const start = utc(draft.prep_start), end = utc(draft.prep_end);
  const shift = draft.shift_minutes;
  if (typeof shift !== "number" || Math.abs(shift) < 15 || Math.trunc((to - from) / 60_000) !== shift ||
    to !== end || to - start !== 15 * 60_000 || Date.parse(item.expires_at) !== start) return;
  if (item.status === "PENDING_APPROVAL" && item.execution_status === undefined && item.approval_run_id === undefined) {
    return { from, to, start, end, shift, outcome: undefined };
  }
  if (item.status === "APPROVED" && typeof item.approval_run_id === "string" && item.approval_run_id &&
    typeof item.execution_status === "string" &&
    Object.hasOwn(calendarOutcomes, item.execution_status)) {
    return { from, to, start, end, shift, outcome: item.execution_status };
  }
}

// Check both the POST receipt and each subsequent readback against the
// proposal that was actually displayed. A terminal result never regresses.
export function matchingCalendarResult(before: ProactiveInboxItem, after: ProactiveInboxItem) {
  const previous = calendarChange(before), next = calendarChange(after);
  return !!previous && !!next?.outcome && (!previous.outcome || previous.outcome === "QUEUED") &&
    before.item_id === after.item_id && before.session_id === after.session_id &&
    before.agent_id === after.agent_id && before.agent_version === after.agent_version &&
    before.source_run_id === after.source_run_id && before.action_hash === after.action_hash &&
    before.target_account_label === after.target_account_label && before.foreground_prompt === after.foreground_prompt &&
    (!before.approval_run_id || before.approval_run_id === after.approval_run_id) &&
    previous.from === next.from && previous.to === next.to && previous.start === next.start;
}

export function matchingApproval(before: ProactiveInboxItem, result: InboxActionResponse) {
  const item = result?.item;
  return before.status === "PENDING_APPROVAL" && !!item && item.status === "APPROVED" && item.item_id === before.item_id &&
    item.session_id === before.session_id && result.session_id === before.session_id &&
    !!result.execution_run_id && result.execution_run_id === item.approval_run_id &&
    ((!isCalendarItem(before) && !isCalendarItem(item)) || matchingCalendarResult(before, item));
}
