import type { InboxMetrics } from "./types.js";

// Date alone discards sub-millisecond differences in the reviewed interval.
export function utcNs(value: unknown): bigint {
  if (typeof value !== "string" || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/.test(value)) {
    throw new TypeError("Expected a UTC timestamp");
  }
  const stamp = value.slice(0, 19) + ".000Z";
  const date = new Date(stamp);
  if (date.toISOString() !== stamp || date.getUTCFullYear() < 1) throw new TypeError("Invalid timestamp");
  return BigInt(date.getTime()) * 1000000n + BigInt(value.slice(20, -1).padEnd(9, "0"));
}

const counts = [
  "proposed", "pending", "approved", "dismissed", "expired", "info_only", "calendar_approved",
  "queued", "verified", "stale", "conflicts", "uncertain", "failed",
] as const;

export function validInboxMetrics(row: InboxMetrics): boolean {
  if (Object.keys(row).length !== counts.length + 4 ||
      counts.some(key => !Number.isSafeInteger(row[key]) || row[key] < 0)) return false;
  try {
    if (utcNs(row.as_of) - utcNs(row.window_start) !== 720n * 3600n * 1000000000n) return false;
  } catch {
    return false;
  }
  const decided = row.approved + row.dismissed;
  const finished = row.verified + row.stale + row.uncertain + row.failed;
  return row.proposed === row.pending + decided + row.expired &&
    row.calendar_approved === row.queued + finished &&
    row.calendar_approved <= row.approved && row.conflicts <= row.stale &&
    row.adoption_rate === (decided === 0 ? null : row.approved / decided) &&
    row.verified_rate === (finished === 0 ? null : row.verified / finished);
}
