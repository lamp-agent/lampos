// Package specialists defines the public, prompt-free specialist catalog.
package specialists

import (
	_ "embed"
	"encoding/json"
	"sync"
)

type Badge struct {
	Version                int     `json:"version"`
	Track                  string  `json:"track"`
	Cases                  int     `json:"cases"`
	Passed                 int     `json:"passed"`
	PassAt1                float64 `json:"pass_at_1"`
	ConstraintSatisfaction float64 `json:"constraint_satisfaction"`
	HallucinationRate      float64 `json:"hallucination_rate"`
	Precision              float64 `json:"precision"`
	Recall                 float64 `json:"recall"`
	MeetsBaseline          bool    `json:"meets_baseline"`
	Source                 string  `json:"source"`
}

func Track(agent string) string {
	switch agent {
	case "sys.deep-researcher":
		return "deep_research_gaia_slice"
	case "sys.cross-verifier":
		return "cross_verifier_halu_slice"
	case "sys.code-reviewer":
		return "code_reviewer_defect_slice"
	case "sys.travel-planner":
		return "travel_planner_constraint_slice"
	case "sys.data-analyst":
		return "data_analyst_dabench_slice"
	}
	return ""
}

//go:embed baseline.json
var reference []byte

var referenceBadges = sync.OnceValue(func() map[string]Badge {
	var badges map[string]Badge
	if json.Unmarshal(reference, &badges) != nil {
		return nil
	}
	return badges
})

// Reference never attributes an offline score to a different release.
func Reference(agent string, version int) *Badge {
	b, ok := referenceBadges()[agent]
	if !ok || b.Version != version || b.Track != Track(agent) || b.Source != "reference" {
		return nil
	}
	return &b
}
