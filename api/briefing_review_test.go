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
		if err != nil || string(v) != `{"expected_decision":"`+decision+`"}` || json.Unmarshal(v, &back) != nil || back != r || !back.Valid() {
			t.Errorf("review %s did not round-trip", decision)
		}
	}
	for _, verdict := range []string{"correct", "incorrect"} {
		want := BriefingReview{Expected: "publish", ContentVerdict: verdict}
		v, err := json.Marshal(want)
		if err != nil || !want.Valid() {
			t.Fatal("invalid assessment", err)
		}
		for _, request := range []string{string(v), `{"content_verdict":"` + verdict + `","expected_decision":"publish"}`} {
			var got BriefingReview
			if err := json.Unmarshal([]byte(request), &got); err != nil || got != want {
				t.Fatalf("assessment did not round-trip: %+v %v", got, err)
			}
		}
	}
	for _, bad := range []BriefingReview{
		{Expected: "suppress", ContentVerdict: "correct"},
		{Expected: "publish", ContentVerdict: "other"},
		{ContentVerdict: "incorrect"},
	} {
		if bad.Valid() {
			t.Fatalf("invalid programmatic review accepted: %+v", bad)
		}
	}
	for _, body := range []string{
		`null`, `{}`, `{"expected_decision":true}`, `{"expected_decision":null}`,
		`{"Expected_Decision":"publish"}`, `{"expected_decision":" publish"}`,
		`{"expected_decision":"false_positive"}`, `{"expected_decision":"suppress","reason":"private"}`,
		`{"expected_decision":"publish","expected_decision":"suppress"}`,
		`{"expected_decision":"publish","actual_decision":"publish"}`,
		`{"expected_decision":"suppress","agent_version":3}`,
		`{"content_verdict":"incorrect"}`,
		`{"expected_decision":"suppress","content_verdict":"correct"}`,
		`{"expected_decision":"publish","content_verdict":null}`,
		`{"expected_decision":"publish","content_verdict":""}`,
		`{"expected_decision":"publish","content_verdict":false}`,
		`{"expected_decision":"publish","content_verdict":"correct "}`,
		`{"expected_decision":"publish","content_verdict":"other"}`,
		`{"expected_decision":"publish","Content_Verdict":"correct"}`,
		`{"expected_decision":"publish","content_verdict":"correct","content_verdict":"correct"}`,
		`{"expected_decision":"publish","content_verdict":"correct","content_\u0076erdict":"incorrect"}`,
		`{"expected_decision":"publish","content_verdict":"incorrect","reason":"free text"}`,
	} {
		var r BriefingReview
		if json.Unmarshal([]byte(body), &r) == nil || r.Valid() {
			t.Errorf("invalid review accepted %s", body)
		}
	}
	for _, derived := range []FeedbackReason{"false_negative", "false_positive", "correct", "incorrect"} {
		if derived.Valid() {
			t.Error("derived categories must never be available as a chat vote")
		}
	}
}
