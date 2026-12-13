package api

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
)

func TestFeedbackReasonNamesAreIndependent(t *testing.T) {
	want := []string{"incorrect_answer", "wrong_tool", "missed_context", "incomplete_task", "slow_response"}
	names := FeedbackReasonNames()
	if !slices.Equal(names, want) {
		t.Fatal("unexpected reason allowlist")
	}
	names[0] = "private text"
	if !slices.Equal(FeedbackReasonNames(), want) || !FeedbackIncorrectAnswer.Valid() || FeedbackReason(names[0]).Valid() {
		t.Fatal("a caller mutated the feedback vocabulary")
	}
}

func TestNegativeFeedbackProtocol(t *testing.T) {
	for _, item := range []struct {
		value FeedbackReason
		label string
	}{
		{FeedbackIncorrectAnswer, "incorrect_answer"},
		{FeedbackWrongTool, "wrong_tool"},
		{FeedbackMissedContext, "missed_context"},
		{FeedbackIncompleteTask, "incomplete_task"},
		{FeedbackSlowResponse, "slow_response"},
	} {
		if item.value != FeedbackReason(item.label) || !item.value.Valid() {
			t.Fatal("unexpected feedback vocabulary")
		}
		raw := `{"reason":"` + item.label + `","rating":"negative"}`
		var feedback NegativeFeedback
		if json.Unmarshal([]byte(raw), &feedback) != nil || feedback != (NegativeFeedback{Rating: "negative", Reason: item.value}) {
			t.Fatal("valid vote failed", item)
		}
		out, err := json.Marshal(feedback)
		if err != nil || string(out) != `{"rating":"negative","reason":"`+item.label+`"}` {
			t.Fatal("incorrect wire shape", err)
		}
	}
	// Reusing a destination must clear a previous reason on a legacy vote.
	feedback := NegativeFeedback{Rating: "negative", Reason: FeedbackWrongTool}
	const legacy = `{"rating":"negative"}`
	if json.Unmarshal([]byte(legacy), &feedback) != nil || feedback.Reason != "" {
		t.Fatal("old vote acquired a category")
	}
	if out, err := json.Marshal(feedback); err != nil || string(out) != legacy {
		t.Fatal("old vote representation changed")
	}
}

func TestNegativeFeedbackRejectsAmbiguousOrUnclassifiedText(t *testing.T) {
	for _, name := range []FeedbackReason{"", "wrong_tool ", " Wrong_tool", "WRONG_TOOL", "other", "free text", "slow_response\x00"} {
		if name.Valid() {
			t.Fatal("accepted an unknown reason")
		}
	}
	for _, raw := range []string{
		`null`, `{}`, `[]`, `{"reason":"incorrect_answer"}`,
		`{"rating":"positive"}`, `{"rating":"NEGATIVE"}`, `{"Rating":"negative"}`, `{"rating":null}`,
		`{"rating":"negative","rating":"negative"}`,
		`{"rating":"negative","reason":null}`, `{"rating":"negative","reason":""}`,
		`{"rating":"negative","Reason":"wrong_tool"}`,
		`{"rating":"negative","reason":"wrong_tool","reason":"wrong_tool"}`,
		`{"rating":"negative","reason":"wrong_tool","re\u0061son":"slow_response"}`,
		`{"rating":"negative","reason":"wrong tool"}`, `{"rating":"negative","reason":"wrong_tool "}`,
		`{"rating":"negative","reason":"my comments"}`, `{"rating":"negative","reason":["wrong_tool"]}`,
		`{"rating":"negative","reason":1}`, `{"rating":"negative","reason":true}`,
		`{"rating":"negative","reason":{}}`, `{"rating":"negative","comment":"private"}`,
		`{"rating":"negative","reason":"wrong_tool","comment":"private"}`,
		`{"rating":"negative"}{"rating":"negative"}`,
	} {
		original := NegativeFeedback{Rating: "negative", Reason: FeedbackMissedContext}
		dst := original
		if json.Unmarshal([]byte(raw), &dst) == nil || dst != original {
			t.Fatalf("ambiguous payload accepted or partially decoded: %s", raw)
		}
	}
	for _, invalid := range []NegativeFeedback{{}, {Rating: "positive"}, {Rating: "negative", Reason: "private text"}} {
		if _, err := json.Marshal(invalid); !errors.Is(err, ErrInvalid) {
			t.Fatal("marshaled an invalid vote")
		}
	}
}
