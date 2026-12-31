const counters = [
  "proposed", "pending", "approved", "dismissed", "expired", "info_only",
  "calendar_approved", "queued", "verified", "stale", "conflicts", "uncertain", "failed",
] as const;

export type InboxMetrics = Record<typeof counters[number], number> & {
  window_start: string;
  as_of: string;
  adoption_rate: number | null;
  verified_rate: number | null;
};

function rateMatches(rate: number | null, part: number, total: number) {
  if (!total) return rate === null;
  return typeof rate === "number" && rate >= 0 && rate <= 1 && Math.abs(rate - part / total) < 1e-12;
}

// Totals come from the owner's complete authorized window, never from the
// paginated feed. Reject partial or inconsistent responses instead of
// presenting missing counts as zero or a queued run as a confirmed change.
export function validInboxMetrics(value: unknown): value is InboxMetrics {
  if (!value || typeof value !== "object") return false;
  const m = value as InboxMetrics;
  const utc = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/;
  if (typeof m.as_of !== "string" || !utc.test(m.as_of) || typeof m.window_start !== "string" || !utc.test(m.window_start) ||
    Date.parse(m.as_of) - Date.parse(m.window_start) !== 30 * 86_400_000 ||
    !counters.every(key => Number.isSafeInteger(m[key]) && m[key] >= 0)) return false;
  return m.proposed === m.pending + m.approved + m.dismissed + m.expired &&
    m.calendar_approved <= m.approved && m.conflicts <= m.stale &&
    m.calendar_approved === m.queued + m.verified + m.stale + m.uncertain + m.failed &&
    rateMatches(m.adoption_rate, m.approved, m.approved + m.dismissed) &&
    rateMatches(m.verified_rate, m.verified, m.calendar_approved - m.queued);
}
