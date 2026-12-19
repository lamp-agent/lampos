package contracts

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestMissionIFCWarningSurvivesArgumentOmission(t *testing.T) {
	args, _ := json.Marshal(map[string]string{"text": strings.Repeat("x", 16<<10)})
	for _, tc := range []struct {
		kind, id, call, reason string
		high                   bool
	}{
		{InteractionHITL, "i", "c", api.IFCEgressReason, true},
		{InteractionHITL, "i", "c", api.IFCIntentReason, true},
		{InteractionHITL, "i", "c", "uncertain_side_effect_recovery", false},
		{InteractionAsk, "i", "c", api.IFCEgressReason, false},
		{InteractionHITL, "i", "", api.IFCEgressReason, false},
		{InteractionHITL, "", "c", api.IFCIntentReason, false},
	} {
		i := &Interaction{Kind: tc.kind, InteractionID: tc.id, CallID: tc.call, RiskReason: tc.reason,
			ToolName: "publish", ProposedArgs: args, Severity: "LOW", SecurityWarning: "forged"}
		page := MissionPage(MissionQuery{}, []MissionRow{{MissionRun: MissionRun{ID: "r", Session: "s", Agent: "a", Status: RunWaitingApproval}, Interaction: i}})
		raw, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		var snapshot MissionSnapshot
		if json.Unmarshal(raw, &snapshot) != nil || len(snapshot.Inbox) != 1 || snapshot.Inbox[0].Interaction == nil {
			t.Fatal("missing mission approval")
		}
		item := snapshot.Inbox[0]
		p := item.Interaction
		if !item.Omitted || len(p.ProposedArgs) != 0 || len(i.ProposedArgs) == 0 || item.Run != "r" || item.Session != "s" ||
			item.Agent != "a" || p.InteractionID != tc.id || p.CallID != tc.call || p.RiskReason != tc.reason {
			t.Fatalf("compact inbox lost scope or returned private details for %+v", tc)
		}
		if tc.high && (p.Severity != "HIGH" || p.SecurityWarning != api.IFCWarning) ||
			!tc.high && (p.Severity != "" || p.SecurityWarning != "") {
			t.Fatalf("unexpected warning for %+v", tc)
		}
	}
}
