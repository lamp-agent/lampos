package interop

import (
	"strings"
	"testing"
)

func TestClosedDefaultsAndRestrictedOverrides(t *testing.T) {
	z, e := (Config{}).Normalize()
	if e != nil || z.MCPServerEnabled || z.A2AEnabled || z.ExternalCallerTrustLevel != UntrustedExternal || z.RateLimitRPM != 60 || z.Prompts == nil || z.ExposedSkillsSummary == nil {
		t.Fatal("unsafe exposure defaults", z, e)
	}
	p := Prompt{Name: "review", Description: "Quarterly report", Template: "Build\na report"}
	c, e := (Config{MCPServerEnabled: true, RateLimitRPM: 3, ExposedSkillsSummary: []string{"Summary"}, Prompts: []Prompt{p}}).Normalize()
	if e != nil {
		t.Fatal(e)
	}
	p.Template = "Replaced"
	a, e := (Config{A2AEnabled: true, MCPServerEnabled: true, RateLimitRPM: 100, ExternalCallerTrustLevel: TrustedDelegate, ExposedSkillsSummary: []string{"New"}, Prompts: []Prompt{p}}).Normalize()
	if e != nil {
		t.Fatal(e)
	}
	got := c.Narrow(a)
	if got.A2AEnabled || !got.MCPServerEnabled || got.RateLimitRPM != 3 || got.ExternalCallerTrustLevel != UntrustedExternal || len(got.Prompts) != 0 || len(got.ExposedSkillsSummary) != 0 || c.Prompts[0].Template != "Build\na report" || c.ExposedSkillsSummary[0] != "Summary" {
		t.Fatal("application broadened creator grant or mutated it")
	}
	for _, bad := range []Config{
		{ExternalCallerTrustLevel: "TRUSTED_OWNER"}, {RateLimitRPM: -1}, {RateLimitRPM: MaxRPM + 1},
		{ExposedSkillsSummary: []string{"a", "a"}}, {ExposedSkillsSummary: []string{"a\nb"}}, {ExposedSkillsSummary: []string{strings.Repeat("文", 86)}},
		{Prompts: []Prompt{p, p}}, {Prompts: []Prompt{{Name: "bad name", Description: "ok", Template: "ok"}}}, {Prompts: []Prompt{{Name: "a", Description: "ok", Template: strings.Repeat("t", 4097)}}},
	} {
		if _, e := bad.Normalize(); e == nil {
			t.Fatal("invalid policy accepted")
		}
	}
}
