package plan

import (
	"strings"
	"testing"
)

func TestVerifyCompletionAndPostConditions(t *testing.T) {
	ledger := &Ledger{
		SessionID: "s1",
		RunID:     "r1",
		Revision:  1,
		Goal:      "Audit and publish report",
		Items: []Item{
			{ID: "inspect", Position: 1, Title: "Inspect config", Status: "completed", Required: true, RequiredTool: "read_file"},
			{ID: "publish", Position: 2, Title: "Publish artifact", Status: "completed", Required: true, Criteria: "tool:canvas_create, artifact:required"},
		},
	}

	report, nudge := NeedsVerificationNudge(ledger, nil)
	if !nudge || report.Status != StatusPartial {
		t.Fatalf("expected nudge and PARTIAL, got %#v nudge=%t", report, nudge)
	}
	if len(report.MissingReceipts) != 3 {
		t.Fatalf("expected 3 missing receipts, got %v", report.MissingReceipts)
	}
	msg := ledger.ReminderWithReport(true, &report)
	if !strings.Contains(msg, "Verify the unfinished items") || !strings.Contains(msg, "inspect:tool:read_file") {
		t.Fatalf("unexpected reminder message: %s", msg)
	}

	// Satisfy read_file + canvas_create + artifact:// receipt
	receipts := []ReceiptSummary{
		{ToolName: "read_file", Succeeded: true},
		{ToolName: "canvas_create", ArtifactURI: "artifact://s1/report", Succeeded: true},
	}
	report, nudge = NeedsVerificationNudge(ledger, receipts)
	if nudge || report.Status != StatusVerified || len(report.MissingReceipts) != 0 {
		t.Fatalf("expected VERIFIED with no nudge, got %#v nudge=%t", report, nudge)
	}

	// Blocked item classification
	blocked := &Ledger{
		SessionID: "s1",
		RunID:     "r1",
		Revision:  2,
		Goal:      "Blocked task",
		Items: []Item{
			{ID: "step1", Position: 1, Title: "External approval", Status: "blocked", Required: true, Note: "waiting for owner"},
		},
	}
	if got := VerifyCompletion(blocked, nil); got.Status != StatusBlocked {
		t.Fatalf("expected BLOCKED, got %#v", got)
	}
}
