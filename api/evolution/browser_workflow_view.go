package evolution

import (
	"context"

	"github.com/lamp-agent/lampos/api"
)

// BrowserWorkflowStats describes the latest candidate for one immutable skill.
// Counts cover the creator's committed invocations of that digest across versions.
// A nil FastPathHitRate distinguishes an untried workflow from one with only drift.
type BrowserWorkflowStats struct {
	AgentID         string   `json:"agent_id"`
	Version         int      `json:"candidate_version"`
	LifecycleState  string   `json:"lifecycle_state"`
	SkillName       string   `json:"skill_name"`
	SkillDigest     string   `json:"skill_digest"`
	TargetDomains   []string `json:"target_domains"`
	FastSuccess     int64    `json:"fast_success"`
	DriftFallback   int64    `json:"dom_drift_fallback"`
	FastPathHitRate *float64 `json:"fast_path_hit_rate"`
}

type BrowserWorkflowReader interface {
	ListBrowserWorkflows(context.Context, api.Scope, string) ([]BrowserWorkflowStats, error)
}
