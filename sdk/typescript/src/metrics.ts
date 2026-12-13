import type { EvalJob } from "./creator.js";

export interface EvalEventRates {
  recall: number | null;
  false_positive_rate: number | null;
  miss_rate: number | null;
}

export interface EvalEventMetrics extends EvalEventRates {
  total: number;
  pending: number;
  errors: number;
  unknown: number;
  true_positives: number;
  false_positives: number;
  true_negatives: number;
  false_negatives: number;
}

export interface EvalEventComparison {
  status: "complete" | "incomplete" | "unreported";
  baseline: EvalEventMetrics | null;
  candidate: EvalEventMetrics | null;
  delta: EvalEventRates | null;
}

const partitions = ["pending", "errors", "unknown", "true_positives", "false_positives",
  "true_negatives", "false_negatives"] as const;

function count(n: number) {
  return Number.isInteger(n) && n >= 0 && n <= 32;
}

function rate(value: number | null, numerator: number, denominator: number) {
  if (!denominator) return value === null;
  return typeof value === "number" && value >= 0 && value <= 1 && Math.abs(value - numerator / denominator) <= 1e-12;
}

export function eventMetrics(job: EvalJob): EvalEventMetrics | null {
  if (!Object.hasOwn(job, "event_metrics")) return null;
  const m = job.event_metrics;
  if (!m || typeof m !== "object" || Array.isArray(m) || !count(m.total) ||
      ![job.total, job.completed, job.errors].every(count) || m.total < 1 || m.total > job.total ||
      !partitions.every(k => count(m[k])) || partitions.reduce((n, k) => n + m[k], 0) !== m.total ||
      m.pending > job.total - job.completed || m.errors > job.errors ||
      m.total - m.pending - m.errors > job.completed - job.errors) {
    throw new TypeError("Inconsistent event metric partitions");
  }
  const { true_positives: tp, false_positives: fp, true_negatives: tn, false_negatives: fn } = m;
  if (!rate(m.recall, tp, tp + fn) || !rate(m.miss_rate, fn, tp + fn) || !rate(m.false_positive_rate, fp, fp + tn)) {
    throw new TypeError("Inconsistent event metric rates");
  }
  const rows = job.cases === undefined ? [] : job.cases;
  if (!Array.isArray(rows) || rows.length !== job.completed || rows.some(r => !r || typeof r !== "object" || Array.isArray(r))) {
    throw new TypeError("Expected the committed case prefix in an evaluation detail");
  }
  // A failed text check can still be a true positive. Unknown includes both
  // missing receipts and contradictory receipts that may still carry an action.
  const decisions = rows.filter(r => (r.status === "PASSED" || r.status === "FAILED") && Object.hasOwn(r, "event_decision"));
  if (decisions.some(r => r.event_decision !== "publish" && r.event_decision !== "suppress") ||
      decisions.length > tp + fp + tn + fn + m.unknown ||
      decisions.filter(r => r.event_decision === "publish").length < tp + fp ||
      decisions.filter(r => r.event_decision === "suppress").length < tn + fn) {
    throw new TypeError("Event decisions disagree with reported metrics");
  }
  // Do not copy any future private fields into an aggregate report.
  return {
    total: m.total, pending: m.pending, errors: m.errors, unknown: m.unknown,
    true_positives: tp, false_positives: fp, true_negatives: tn, false_negatives: fn,
    recall: m.recall, false_positive_rate: m.false_positive_rate, miss_rate: m.miss_rate,
  };
}

function difference(before: number | null, after: number | null) {
  return before === null || after === null ? null : after - before;
}

/** Compare event rates for two Agent revisions. Missing evidence yields no delta. */
export function compareEventMetrics(baseline: EvalJob, candidate: EvalJob): EvalEventComparison {
  if (!baseline.agent_id || !baseline.job_id || !candidate.job_id || baseline.job_id === candidate.job_id ||
      [baseline, candidate].some(job => [job.agent_version, job.suite_version, job.total].some(n => !Number.isSafeInteger(n) || n < 1)) ||
      baseline.agent_version === candidate.agent_version || typeof baseline.suite_sha256 !== "string" ||
      !/^[a-f0-9]{64}$/.test(baseline.suite_sha256) || baseline.agent_id !== candidate.agent_id ||
      baseline.suite_version !== candidate.suite_version || baseline.suite_sha256 !== candidate.suite_sha256 ||
      baseline.total !== candidate.total) {
    throw new TypeError("Expected two Agent revisions evaluated on the same suite");
  }
  const before = eventMetrics(baseline), after = eventMetrics(candidate);
  const result: EvalEventComparison = { status: "unreported", baseline: before, candidate: after, delta: null };
  if (!before || !after) return result;
  if (before.total !== after.total) throw new TypeError("Event case totals differ");
  if ([baseline, candidate].some(job => job.status !== "COMPLETED" || job.total !== job.completed) ||
      [before, after].some(m => m.pending || m.errors || m.unknown)) {
    result.status = "incomplete";
    return result;
  }
  if (before.true_positives + before.false_negatives !== after.true_positives + after.false_negatives) {
    throw new TypeError("Expected event classes differ");
  }
  result.status = "complete";
  result.delta = {
    recall: difference(before.recall, after.recall),
    miss_rate: difference(before.miss_rate, after.miss_rate),
    false_positive_rate: difference(before.false_positive_rate, after.false_positive_rate),
  };
  return result;
}
