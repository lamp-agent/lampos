package store

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestInnerJournalInvalidIdentity(t *testing.T) {
	for _, change := range []func(*InnerCall){
		func(c *InnerCall) { c.ModelStep = 0 },
		func(c *InnerCall) { c.OuterCallID = " " },
		func(c *InnerCall) { c.Index = 0 },
		func(c *InnerCall) { c.Index = contracts.MaxInnerCalls + 1 },
		func(c *InnerCall) { c.Name = "" },
		func(c *InnerCall) { c.Arguments = json.RawMessage("[]") },
		func(c *InnerCall) { c.Arguments = nil },
		func(c *InnerCall) { c.SideEffectClass = "UNKNOWN" },
		func(c *InnerCall) { c.IdempotencyKey = strings.Repeat("A", 64) },
	} {
		call := storetest.InnerFixtureCall(1)
		change(&call)
		if fp := InnerCallFingerprint(call); fp != "" {
			t.Fatal("invalid identity received an approval fingerprint")
		}
	}
}
