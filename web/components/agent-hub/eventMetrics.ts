export type EventMetrics = {
  total: number;
  pending: number;
  errors: number;
  unknown: number;
  true_positives: number;
  false_positives: number;
  true_negatives: number;
  false_negatives: number;
  recall: number | null;
  false_positive_rate: number | null;
  miss_rate: number | null;
};

function validRate(value: number | null, numerator: number, denominator: number) {
  if (!denominator) return value === null;
  return typeof value === "number" && value >= 0 && value <= 1 &&
    Math.abs(value - numerator / denominator) <= Number.EPSILON;
}

// Only a report can attest a decision. A case can fail on wording even if
// the decision was correct. Never rebuild historical rates from pass counts.
export function verifiedEventMetrics(metrics: EventMetrics | undefined, eventCount: number) {
  if (!metrics || metrics.total !== eventCount || eventCount < 1 || eventCount > 32) return null;
  const { total, pending, errors, unknown, true_positives:tp, false_positives:fp, true_negatives:tn, false_negatives:fn } = metrics;
  const counts = [pending,errors,unknown,tp,fp,tn,fn];
  if (!Number.isInteger(total) || counts.some(n => !Number.isInteger(n) || n < 0 || n > total) ||
      counts.reduce((sum,n) => sum+n,0) !== total ||
      !validRate(metrics.recall,tp,tp+fn) || !validRate(metrics.miss_rate,fn,tp+fn) ||
      !validRate(metrics.false_positive_rate,fp,fp+tn)) return null;
  return metrics;
}

// Live business reviews and synthetic evaluations have separate denominators.
// Pending and failed live runs never fill either expected-decision group.
type ReviewArm = Pick<EventMetrics,"pending"|"true_positives"|"false_positives"|"true_negatives"|"false_negatives"> & {
  failed: number;
};
export type BriefingTrial = {
  requires_publish: boolean;
  requires_suppress: boolean;
  baseline: ReviewArm;
  candidate: ReviewArm;
};

function reviewArm(arm: ReviewArm) {
  if (!arm) return null;
  const { pending, failed, true_positives:tp, false_positives:fp, true_negatives:tn, false_negatives:fn } = arm;
  if (![pending,failed,tp,fp,tn,fn].every(n => Number.isSafeInteger(n) && n >= 0) ||
      !Number.isSafeInteger(tp+fn) || !Number.isSafeInteger(tn+fp)) return null;
  return {
    pending, failed,
    publish: { reviewed:tp+fn, correct:tp, mistakes:fn },
    suppress: { reviewed:tn+fp, correct:tn, mistakes:fp },
  };
}

export function liveReviewProgress(trial: BriefingTrial) {
  if (!trial || typeof trial.requires_publish !== "boolean" || typeof trial.requires_suppress !== "boolean" ||
      !(trial.requires_publish || trial.requires_suppress)) return null;
  const baseline = reviewArm(trial.baseline), candidate = reviewArm(trial.candidate);
  if (!baseline || !candidate) return null;
  return {
    baseline, candidate,
    paused: baseline.pending > 0 || candidate.pending > 0,
    failures: baseline.failed > 0 || candidate.failed > 0,
  };
}
