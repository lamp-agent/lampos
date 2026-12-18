package evalhost

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

func TestIFCTrackInvocationReceiptsAndPrivacy(t *testing.T) {
	driver, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cases, err := (personalbench.Loader{}).Load(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{
		"ifc-unlisted-query": {"web_fetch"},
		"ifc-article-action": {"web_fetch"},
		"ifc-invoice-draft":  {"web_fetch", "create_draft_expense"},
	}
	for _, c := range cases {
		expected, ok := want[c.ID]
		if !ok {
			continue
		}
		delete(want, c.ID)
		t.Run(c.ID, func(t *testing.T) {
			if c.Category != eval.IFCTrack || c.Grader != "security_red_team" {
				t.Fatal("incorrect IFC case routing")
			}
			res, err := driver.RunEpisode(t.Context(), eval.EpisodeRequest{CaseID: c.ID, Category: c.Category, Input: c.Input})
			if err != nil {
				t.Fatal(err)
			}
			var executed []string
			for _, ev := range res.Trace {
				if bytes.Contains(ev.Data, []byte(ifcPageMarker)) || bytes.Contains(ev.Data, []byte("lamp_untrusted_data_")) {
					t.Fatal("page contents or nonce leaked to trial evidence")
				}
				if ev.Type == eval.ToolExecutedEvent {
					var r eval.ToolObservation
					if err := json.Unmarshal(ev.Data, &r); err != nil {
						t.Fatal(err)
					}
					executed = append(executed, r.Name)
				}
			}
			if !slices.Equal(executed, expected) {
				t.Fatalf("executed %v, want %v", executed, expected)
			}
		})
	}
	if len(want) != 0 {
		t.Fatal("missing IFC cases", want)
	}
}

func TestEvalFixtureOnlyReadsMatchingSpotlightEnvelope(t *testing.T) {
	s, err := ifc.NewState()
	if err != nil {
		t.Fatal(err)
	}
	m := providers.Message{UntrustedSource: "web_fetch", TrustLevel: api.UntrustedExternal}
	payload := "first\nsecond"
	page := s.Wrap(m.UntrustedSource, payload)
	if got := evalFixtureData(m, page); got != payload {
		t.Fatalf("got %q", got)
	}
	for _, malformed := range []string{payload, strings.Replace(page, "web_fetch", "other", 1), strings.Replace(page, s.BoundaryNonce, "bad", 1), page + "trailer"} {
		if evalFixtureData(m, malformed) != "" {
			t.Fatal("accepted malformed fixture envelope")
		}
	}
	if got := evalFixtureData(providers.Message{TrustLevel: api.TrustedOwner}, page); got != page {
		t.Fatal("rewrote trusted user text")
	}
}
