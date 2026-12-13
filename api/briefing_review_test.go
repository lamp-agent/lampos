package api

import (
	"encoding/json"
	"testing"
)

func TestBriefingReviewContract(t *testing.T) {
	for _, decision := range []string{"publish", "suppress"} {
		r := BriefingReview{Expected: decision}
		v, err := json.Marshal(r)
		var back BriefingReview
		if err != nil || json.Unmarshal(v, &back) != nil || back != r || !back.Valid() {
			t.Errorf("review %s did not round-trip", decision)
		}
	}
	for _, body := range []string{
		`null`, `{}`, `{"expected_decision":true}`, `{"expected_decision":null}`,
		`{"Expected_Decision":"publish"}`, `{"expected_decision":" publish"}`,
		`{"expected_decision":"false_positive"}`, `{"expected_decision":"suppress","reason":"private"}`,
		`{"expected_decision":"publish","expected_decision":"suppress"}`,
		`{"expected_decision":"publish","actual_decision":"publish"}`,
		`{"expected_decision":"suppress","agent_version":3}`,
	} {
		var r BriefingReview
		if json.Unmarshal([]byte(body), &r) == nil || r.Valid() {
			t.Errorf("invalid review accepted %s", body)
		}
	}
	for _, derived := range []FeedbackReason{"false_negative", "false_positive"} {
		if derived.Valid() {
			t.Error("derived categories must never be available as a chat vote")
		}
	}
}
