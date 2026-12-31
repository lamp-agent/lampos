package compaction

import (
	"reflect"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
)

func TestQueryReceiptSelection(t *testing.T) {
	const row = `{"report":{"section":3,"office":"星河港站","owner":"Jade Bay","reading":"preserved"}}`
	const query = `{"sections":[3]}`
	for _, tc := range []struct {
		name, query, other string
		keep               bool
	}{
		{"position", query, `{"step":3,"section":30}`, true},
		{"different type", query, `{"section":"3"}`, true},
		{"quoted entity", "请查「星河港站」", `{"city":"星河港站东"}`, true},
		{"quoted entity in instruction", `{"question":"Find “Jade Bay”"}`, `{"Jade Bay":42}`, true},
		{"ASCII quotes", `Inspect "Jade Bay"`, `{"description":"Jade Bay West"}`, true},
		{"numeric collision", `{"items":[3]}`, "", false},
		{"unquoted", "show section 3", "", false},
		{"field names", `Inspect "office"`, "", false},
		{"other topic", `{"questions":["Jade Bay"]}`, "", false},
		{"incidental token", "Show Jade Bay", "", false},
		{"substring", "读出“星河港”", "", false},
		{"ambiguous position", query, `{"section":3,"office":"unrelated"}`, false},
		{"ambiguous entity", "请查“星河港站”", `{"other":"星河港站"}`, false},
		{"too many", `{"sections":[1,2,3,4,5,6,7,8,9]}`, "", false},
		{"oversize", query, strings.Repeat("x", 8193), false},
		{"explicit ID first", "Read AB-1 and “Jade Bay”", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			turn := referencedTurn(tc.query, row, tc.other)
			prior, ok := CompactActiveTurn(t.Context(), turn, 1800, nil)
			if !ok {
				t.Fatal("recency projection")
			}
			current, ok := CompactActiveTurnWithReferences(t.Context(), turn, 1800, nil, func(name string) bool { return name == "inspect" })
			if !ok || EstimateMessages(current) > EstimateMessages(prior) || strings.Contains(JoinMessageText(current[1]), row) != tc.keep || !tc.keep && !reflect.DeepEqual(prior, current) {
				t.Fatalf("unexpected selection: %s", JoinMessageText(current[1]))
			}
		})
	}
}

func TestQueryReceiptsAuthorityAndUntrustedBoundaries(t *testing.T) {
	ctx, err := ifc.WithTracker(t.Context(), ifc.State{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	const row = `{"chapter":4,"title":"Lost Mountain"}`
	for _, tc := range []struct {
		name string
		keep bool
	}{
		{"verified", true}, {"spoofed", false}, {"revoked", false}, {"external request", false}, {"error", false}, {"in recent tail", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			turn := referencedTurn(`{"chapters":[4]}`, row)
			m := &turn[2]
			m.TrustLevel, m.UntrustedSource = api.UntrustedExternal, "web"
			m.Parts[0].Text = ifc.Wrap(ctx, "web", row)
			switch tc.name {
			case "spoofed":
				m.Parts[0].Text = ifc.Wrap(ctx, "other", row)
			case "external request":
				turn[0].TrustLevel = api.UntrustedExternal
			case "error":
				m.Parts[0].Text = ifc.Wrap(ctx, "web", `{"status":"ERROR","error":"failed","data":`+row+"}")
			case "in recent tail":
				turn[len(turn)-1].Parts[0].Text = `{"chapter":4,"value":"new"}`
			}
			prior, ok := CompactActiveTurn(ctx, turn, 1800, nil)
			if !ok {
				t.Fatal("recency projection")
			}
			current, ok := CompactActiveTurnWithReferences(ctx, turn, 1800, nil, func(string) bool { return tc.name != "revoked" })
			if !ok || EstimateMessages(current) > EstimateMessages(prior) {
				t.Fatal("budget exceeded")
			}
			ledger := current[1]
			text := JoinMessageText(ledger)
			if ledger.TrustLevel != api.UntrustedExternal || ledger.UntrustedSource != "web" || strings.Count(text, ifc.Snapshot(ctx).BoundaryNonce) != 2 || strings.Contains(text, row) != tc.keep {
				t.Fatalf("unexpected untrusted projection: %s", text)
			}
		})
	}
}
