package plan

import (
	"fmt"
	"slices"
	"strings"
)

// VerificationStatus classifies how a run's plan resolved against committed receipts.
type VerificationStatus string

const (
	StatusVerified   VerificationStatus = "VERIFIED"
	StatusPartial    VerificationStatus = "PARTIAL"
	StatusBlocked    VerificationStatus = "BLOCKED"
	StatusUnverified VerificationStatus = "UNVERIFIED"
)

// ReceiptSummary is a host projection of one committed invocation. ArtifactURI
// must come from the registration receipt, never from arbitrary returned text.
type ReceiptSummary struct {
	ToolName    string `json:"tool_name"`
	ArtifactURI string `json:"artifact_uri,omitempty"`
	Succeeded   bool   `json:"succeeded"`
}

// VerificationReport describes deterministic post-condition checks over a plan ledger.
type VerificationReport struct {
	Status          VerificationStatus `json:"status"`
	UnmetItems      []string           `json:"unmet_items,omitempty"`
	MissingReceipts []string           `json:"missing_receipts,omitempty"`
}

// VerifyCompletion evaluates whether every required plan item completed and
// any machine-checkable tool or artifact post-conditions have committed receipts.
func VerifyCompletion(ledger *Ledger, receipts []ReceiptSummary) VerificationReport {
	if ledger == nil {
		return VerificationReport{Status: StatusUnverified}
	}
	succeededTools := make(map[string]bool)
	producedArtifact := make(map[string]bool)
	hasArtifact := false
	for _, r := range receipts {
		if !r.Succeeded {
			continue
		}
		name := strings.TrimSpace(r.ToolName)
		if name != "" {
			succeededTools[name] = true
		}
		if strings.HasPrefix(strings.TrimSpace(r.ArtifactURI), "artifact://") {
			hasArtifact = true
			producedArtifact[name] = true
		}
	}

	var unmet []string
	var missing []string
	blockedCount := 0
	completedCount := 0

	for _, it := range ledger.Items {
		switch it.Status {
		case "completed":
			completedCount++
			reqTool, reqArtifact := itemPostConditions(it)
			if reqTool != "" && !succeededTools[reqTool] {
				missing = append(missing, fmt.Sprintf("%s:tool:%s", it.ID, reqTool))
			}
			if reqArtifact && (!hasArtifact || reqTool != "" && !producedArtifact[reqTool]) {
				missing = append(missing, fmt.Sprintf("%s:artifact", it.ID))
			}
		case "blocked":
			if it.Required {
				blockedCount++
			}
		case "in_progress":
			unmet = append(unmet, it.ID)
		case "pending":
			if it.Required {
				unmet = append(unmet, it.ID)
			}
		case "skipped":
			// Skipped items already carry an outcome_note validated by Ledger.Validate.
		}
	}

	status := StatusVerified
	switch {
	case len(unmet) > 0 || len(missing) > 0:
		if completedCount > 0 || blockedCount > 0 {
			status = StatusPartial
		} else {
			status = StatusUnverified
		}
	case blockedCount > 0:
		if completedCount > 0 {
			status = StatusPartial
		} else {
			status = StatusBlocked
		}
	}
	return VerificationReport{
		Status:          status,
		UnmetItems:      unmet,
		MissingReceipts: missing,
	}
}

// ReminderWithReport builds the model tail message, adding exact unmet items or
// missing tool/artifact receipts when deterministic verification nudges the run.
func (l Ledger) ReminderWithReport(verify bool, report *VerificationReport) string {
	base := l.Reminder(verify)
	if !verify || report == nil || (len(report.UnmetItems) == 0 && len(report.MissingReceipts) == 0) {
		return base
	}
	var extra []string
	if len(report.UnmetItems) > 0 {
		extra = append(extra, "Unfinished items: "+strings.Join(report.UnmetItems, ", ")+".")
	}
	if len(report.MissingReceipts) > 0 {
		extra = append(extra, "Missing verified receipts: "+strings.Join(report.MissingReceipts, ", ")+".")
		extra = append(extra, "If an item requires both a tool and an artifact, one successful call must produce that artifact. Do not repeat writes. If available, use plan_update only on unresolved items. Mark blocked with a reason when evidence is unavailable.")
	}
	return base + " " + strings.Join(extra, " ")
}

func itemPostConditions(it Item) (requiredTool string, requireArtifact bool) {
	requiredTool = strings.TrimSpace(it.RequiredTool)
	requireArtifact = it.RequireArtifact
	if it.Criteria == "" {
		return requiredTool, requireArtifact
	}
	for _, token := range strings.FieldsFunc(it.Criteria, func(r rune) bool {
		return r == ',' || r == ';' || r == ' ' || r == '\n' || r == '\t'
	}) {
		lower := strings.ToLower(strings.TrimSpace(token))
		if tool, ok := strings.CutPrefix(lower, "tool:"); ok && tool != "" && requiredTool == "" {
			// Preserve original case from token after prefix.
			requiredTool = strings.TrimSpace(token[len("tool:"):])
		} else if strings.HasPrefix(lower, "artifact:") || lower == "artifact" {
			requireArtifact = true
		}
	}
	return requiredTool, requireArtifact
}

// NeedsVerificationNudge reports whether a plan still has unresolved items or
// missing machine-checkable receipts that warrant a verification nudge.
func NeedsVerificationNudge(ledger *Ledger, receipts []ReceiptSummary) (VerificationReport, bool) {
	if ledger == nil {
		return VerificationReport{}, false
	}
	r := VerifyCompletion(ledger, receipts)
	if ledger.Open() || len(r.MissingReceipts) > 0 {
		return r, true
	}
	return r, false
}

// ExtractArtifactURIs is a text search only. Never use it as publication evidence.
func ExtractArtifactURIs(texts ...string) bool {
	return slices.ContainsFunc(texts, func(s string) bool {
		return strings.Contains(s, "artifact://")
	})
}
