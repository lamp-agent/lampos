package evolution

import (
	"encoding/json"
	"errors"
	"maps"
	"math"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestPinnedBusinessFeedbackRequirements(t *testing.T) {
	reasons := map[string]int{"false_negative": 2, "false_positive": 1, "slow_response": 4}
	want := RequireMissedAlert | RequireUnwantedAlert
	for _, row := range []struct {
		name string
		bit  FeedbackGate
	}{
		{"wrong_tool", RequireWrongTool}, {"incorrect_answer", RequireIncorrectAnswer},
		{"missed_context", RequireMissedContext}, {"incomplete_task", RequireIncompleteTask},
	} {
		reasons[row.name] = 1
		want |= row.bit
		if FeedbackRequirements(reasons) != want || ReviewedDecisions(reasons) != RequireMissedAlert|RequireUnwantedAlert {
			t.Fatalf("wrong feedback requirements after %s", row.name)
		}
	}
	if FeedbackRequirements(map[string]int{"slow_response": 3, "wrong_tool": 0}) != 0 {
		t.Fatal("unmeasured signal became an outcome check")
	}
	marked := Campaign{BusinessFeedbackCount: 11, BusinessFeedbackReasons: reasons, FeedbackGate: want}
	raw, err := json.Marshal(marked)
	marked.FeedbackGate = 0
	public, err2 := json.Marshal(marked)
	if err != nil || err2 != nil || string(raw) != string(public) {
		t.Fatal("private rollout gate crossed the campaign API")
	}
}

func TestBriefingContentFeedbackRequiresCompleteV4Gate(t *testing.T) {
	const content = RequireBriefingRepair | RequireIncorrectBriefing
	reasons := map[string]int{"incorrect_briefing": 2}
	if FeedbackContent(reasons) != content || !content.MatchesFeedback(reasons) || api.FeedbackReason("incorrect_briefing").Valid() {
		t.Fatal("a reviewed content failure became a chat complaint or a decision error")
	}
	for _, issue := range []string{"false_positive", "false_negative", "wrong_tool", "missed_context", "incomplete_task", "incorrect_answer", "slow_response"} {
		reasons[issue] = 1
	}
	want := content | RequireMissedAlert | RequireUnwantedAlert | RequireWrongTool | RequireMissedContext | RequireIncompleteTask | RequireIncorrectAnswer
	if FeedbackContent(reasons) != want || !want.MatchesFeedback(reasons) {
		t.Fatal("v4 lost a mixed-batch requirement")
	}
	for _, bad := range []FeedbackGate{0, ReviewedDecisions(reasons), FeedbackRequirements(reasons), FeedbackRepairs(reasons),
		RequireIncorrectBriefing, content, want &^ RequireBriefingRepair, want &^ RequireIncorrectAnswer} {
		if bad.MatchesFeedback(reasons) {
			t.Fatal("incomplete content gate accepted", bad)
		}
	}
	delete(reasons, "incorrect_briefing")
	if FeedbackContent(reasons) != 0 || want.MatchesFeedback(reasons) {
		t.Fatal("v4 without a content review")
	}
	for _, old := range []FeedbackGate{0, ReviewedDecisions(reasons), FeedbackRequirements(reasons), FeedbackRepairs(reasons)} {
		if !old.MatchesFeedback(reasons) {
			t.Fatal("reinterpreted legacy batch", old)
		}
	}
}

func TestBusinessFeedbackCounts(t *testing.T) {
	for _, tc := range []struct {
		total   int
		reasons map[string]int
		valid   bool
	}{
		{0, nil, true}, {0, map[string]int{}, true}, {1, nil, true}, {64, map[string]int{}, true},
		{64, map[string]int{"incorrect_answer": 64}, true},
		{2, map[string]int{"incorrect_briefing": 1, "incorrect_answer": 1}, true},
		{1, map[string]int{"incorrect_briefing": 1, "false_negative": 1}, false},
		{1, map[string]int{"Incorrect_Briefing": 1}, false},
		{4, map[string]int{"false_positive": 1, "false_negative": 2, "wrong_tool": 1}, true},
		{1, map[string]int{"false_positive": 1, "false_negative": 1}, false},
		{7, map[string]int{"incorrect_answer": 1, "wrong_tool": 2, "missed_context": 1, "incomplete_task": 1, "slow_response": 1}, true},
		{-1, nil, false}, {65, nil, false}, {0, map[string]int{"wrong_tool": 1}, false},
		{5, map[string]int{"wrong_tool": 1, "missed_context": 5}, false},
		{1, map[string]int{"wrong_tool": 0}, false}, {1, map[string]int{"incorrect_answer": -1}, false},
		{64, map[string]int{"wrong_tool": 65}, false},
		{64, map[string]int{"incomplete_task": math.MaxInt, "slow_response": math.MaxInt}, false},
		{1, map[string]int{"": 1}, false}, {1, map[string]int{"SLOW_RESPONSE": 1}, false},
		{1, map[string]int{"private text": 1}, false},
	} {
		if ValidBusinessFeedbackReasons(tc.total, tc.reasons) != tc.valid {
			t.Fatalf("wrong count validation: %v", tc)
		}
		row := Campaign{ID: "example", AgentID: "agent", BusinessFeedbackCount: tc.total, BusinessFeedbackReasons: tc.reasons, TrainingPartition: "internal"}
		raw, err := json.Marshal(row)
		if !tc.valid {
			if !errors.Is(err, api.ErrInvalid) || len(raw) != 0 {
				t.Fatal("invalid aggregate crossed the public wire")
			}
			continue
		}
		var response Campaign
		if err != nil || json.Unmarshal(raw, &response) != nil || response.ID != row.ID || response.AgentID != row.AgentID ||
			response.BusinessFeedbackCount != tc.total || !maps.Equal(response.BusinessFeedbackReasons, tc.reasons) ||
			strings.Contains(string(raw), "internal") || strings.Contains(string(raw), "business_feedback_reasons") != (len(tc.reasons) > 0) {
			t.Fatal("invalid aggregate round trip", err)
		}
	}
}

func TestCampaignFeedbackWireBoundary(t *testing.T) {
	for _, raw := range []string{
		`{"campaign_id":"old"}`, `{"campaign_id":"old","business_feedback_count":5}`,
		`{"campaign_id":"old","business_feedback_reasons":{},"business_feedback_count":5}`,
	} {
		row := Campaign{BusinessFeedbackCount: 7, BusinessFeedbackReasons: map[string]int{"wrong_tool": 5}}
		if json.Unmarshal([]byte(raw), &row) != nil || row.ID != "old" || len(row.BusinessFeedbackReasons) != 0 {
			t.Fatal("legacy row inherited stale feedback")
		}
	}
	for _, raw := range []string{
		`null`, `{"business_feedback_count":-1}`, `{"business_feedback_count":null}`,
		`{"business_feedback_count":1,"business_feedback_count":2}`,
		`{"business_feedback_count":1,"business_feedback_reasons":null}`,
		`{"business_feedback_count":1,"business_feedback_reasons":{"slow_response":1.0}}`,
		`{"business_feedback_count":1,"business_feedback_reasons":{"slow_response":null}}`,
		`{"business_feedback_count":1,"business_feedback_reasons":{"slow_response":"1"}}`,
		`{"business_feedback_count":1,"business_feedback_reasons":{},"business_feedback_reasons":{}}`,
		`{"business_feedback_count":2,"business_feedback_reasons":{"wrong_tool":1,"wrong\u005ftool":1}}`,
		`{"business_feedback_count":1,"business_feedback_reasons":{"wrong_tool":1,"missed_context":1}}`,
		`{"business_feedback_count":1,"business_feedback_reasons":{"private text":1}}`,
		`{"business_feedback_reasons":{"wrong_tool":1}}`,
	} {
		var row Campaign
		if json.Unmarshal([]byte(raw), &row) == nil {
			t.Fatal("accepted an invalid aggregate", raw)
		}
	}
	request := SynthesisRequest{BusinessFeedbackCount: 2, BusinessFeedbackReasons: map[string]int{"wrong_tool": 1}}
	if raw, err := json.Marshal(request); err != nil || strings.Contains(string(raw), "wrong_tool") || strings.Contains(string(raw), "BusinessFeedback") {
		t.Fatal("private synthesis inputs exposed")
	}
}
