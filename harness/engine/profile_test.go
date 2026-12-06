package engine

import (
	"encoding/json"
	"slices"
	"testing"
)

func TestRunOverrideGrantsSurviveDispatchSerialization(t *testing.T) {
	base := DefaultWorkerProfile()
	base.ToolNames = []string{"read", "write"}
	base.SkillNames = []string{"calendar", "notes"}

	for _, tc := range []struct {
		name       string
		request    string
		wantTools  []string
		wantSkills []string
	}{
		{"inherit", `{}`, base.ToolNames, base.SkillNames},
		{"empty tools", `{"tool_names":[]}`, nil, base.SkillNames},
		{"empty skills", `{"skill_names":[]}`, base.ToolNames, nil},
		{"remove all", `{"tool_names":[],"skill_names":[]}`, nil, nil},
		{"subset", `{"tool_names":["read"],"skill_names":["notes"]}`, []string{"read"}, []string{"notes"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requested RunOverrides
			if err := json.Unmarshal([]byte(tc.request), &requested); err != nil {
				t.Fatal(err)
			}
			job, err := json.Marshal(requested)
			if err != nil {
				t.Fatal(err)
			}
			var restored RunOverrides
			if err := json.Unmarshal(job, &restored); err != nil {
				t.Fatal(err)
			}
			got, err := ResolveProfile(base, restored)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got.ToolNames, tc.wantTools) || !slices.Equal(got.SkillNames, tc.wantSkills) {
				t.Errorf("stored %s: got tools %v and skills %v, want %v and %v", job, got.ToolNames, got.SkillNames, tc.wantTools, tc.wantSkills)
			}
		})
	}
}
