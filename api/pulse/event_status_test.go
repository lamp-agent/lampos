package pulse

import "testing"

func TestEventStatusReviewContract(t *testing.T) {
	const id = "93682098-a13b-4af2-9349-ee45bd6046bc"
	for _, status := range []string{"COMPLETED", "COMPLETED_SUPPRESSED", "CANCELED", "FAILED", "RUNNING", "QUEUED"} {
		for _, review := range []string{"", "OPEN", "REVIEWED", "CLOSED", "INELIGIBLE", "REJECTED", "publish"} {
			s := EventStatus{Status: status, RunID: id, BatchSize: 2, ReviewState: review}
			for _, include := range []bool{false, true} {
				need := include && (status == "COMPLETED" || status == "COMPLETED_SUPPRESSED")
				known := review == "OPEN" || review == "REVIEWED" || review == "CLOSED" || review == "INELIGIBLE"
				want := need && known || !need && review == ""
				if s.ValidFor(EventStatusQuery{IncludeReview: include}) != want {
					t.Errorf("include=%t, status=%+v want valid=%t", include, s, want)
				}
			}
		}
	}
	for _, status := range []string{"BUFFERED", "CANCELED"} {
		q := EventStatusQuery{IncludeReview: true}
		if !(EventStatus{Status: status}).ValidFor(q) || (EventStatus{Status: status, ReviewState: ReviewOpen}).ValidFor(q) {
			t.Errorf("undispatched %s cannot have a review", status)
		}
	}
}

func TestEventStatusContract(t *testing.T) {
	const id = "93682098-a13b-4af2-9349-ee45bd6046bc"
	for _, state := range []string{"BUFFERED", "CANCELED"} {
		if !(EventStatus{Status: state}).Valid() {
			t.Errorf("rejected undispatched state %s", state)
		}
	}
	for _, state := range []string{"QUEUED", "RUNNING", "WAITING_REMOTE_JOB", "WAITING_TIMER", "WAITING_SUBAGENTS",
		"WAITING_USER_INPUT", "WAITING_APPROVAL", "COMPLETED", "COMPLETED_SUPPRESSED", "FAILED", "CANCELED", "QUARANTINED_POISON_PILL"} {
		if !(EventStatus{Status: state, RunID: id, BatchSize: 32}).Valid() {
			t.Errorf("rejected run state %s", state)
		}
	}
	for _, bad := range []EventStatus{
		{}, {Status: "QUEUED"}, {Status: "CANCELED", RunID: id}, {Status: "BUFFERED", BatchSize: 1},
		{Status: "BUFFERED", RunID: id, BatchSize: 1}, {Status: "COMPLETED", RunID: "invalid", BatchSize: 1},
		{Status: "UNKNOWN", RunID: id, BatchSize: 1}, {Status: "COMPLETED", RunID: id, BatchSize: 33},
	} {
		if bad.Valid() {
			t.Errorf("invalid status accepted: %+v", bad)
		}
	}
}
