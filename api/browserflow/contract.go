// Package browserflow contains the transport-independent browser workflow contract.
package browserflow

import "encoding/json"

const (
	Kind             = "crystallized_browser_workflow"
	FastSuccess      = "fast_success"
	DOMDriftFallback = "dom_drift_fallback"
	ExitDOMDrift     = 75
)

type SelectorBundle struct {
	Role      string     `json:"role,omitempty"`
	Name      string     `json:"name,omitempty"`
	TestID    string     `json:"test_id,omitempty"`
	QA        string     `json:"qa,omitempty"`
	ID        string     `json:"id,omitempty"`
	FieldName string     `json:"field_name,omitempty"`
	Label     string     `json:"label,omitempty"`
	Text      string     `json:"text,omitempty"`
	CSS       string     `json:"css,omitempty"`
	BBoxRatio [4]float64 `json:"bbox_ratio,omitzero"`
}

type NetworkCall struct {
	Method      string `json:"method"`
	URLTemplate string `json:"url_template"`
	ContentType string `json:"content_type,omitempty"`
	Status      int    `json:"status"`
}

type PostCondition struct {
	URLPattern string          `json:"url_pattern,omitempty"`
	Status     int             `json:"status,omitempty"`
	Landmark   *SelectorBundle `json:"landmark,omitempty"`
}

type BrowserActionTrace struct {
	TraceID      string         `json:"trace_id"`
	RunID        string         `json:"run_id"`
	SessionID    string         `json:"session_id"`
	OperationID  string         `json:"operation_id"`
	Step         int            `json:"step"`
	Action       string         `json:"action"`
	TargetDomain string         `json:"target_domain"`
	URL          string         `json:"url,omitempty"`
	Selector     SelectorBundle `json:"selector_bundle"`
	Ref          string         `json:"ref,omitempty"`
	Contextual   bool           `json:"contextual,omitempty"`
	// ValueHash binds non-sensitive text to a trusted prompt without retaining plaintext.
	ValueHash              string        `json:"value_hash,omitempty"`
	Key                    string        `json:"key,omitempty"`
	CorrelatedNetworkCalls []NetworkCall `json:"correlated_network_calls,omitempty"`
	PostCondition          PostCondition `json:"post_condition"`
	Success                bool          `json:"success"`
	DurationMS             int64         `json:"duration_ms,omitempty"`
}

type Step struct {
	Action        string         `json:"action"`
	URL           string         `json:"url,omitempty"`
	Selector      SelectorBundle `json:"selector_bundle"`
	Parameter     string         `json:"parameter,omitempty"`
	Key           string         `json:"key,omitempty"`
	PostCondition PostCondition  `json:"post_condition"`
}

type Manifest struct {
	Name             string          `json:"name"`
	SkillKind        string          `json:"skill_kind"`
	TargetDomains    []string        `json:"target_domains"`
	InputSchema      json.RawMessage `json:"input_schema"`
	SourceTraceIDs   []string        `json:"source_trace_ids"`
	FallbackOnDrift  bool            `json:"fallback_on_drift"`
	Steps            []Step          `json:"steps"`
	SourceTokens     int64           `json:"source_tokens,omitempty"`
	SourceDurationMS int64           `json:"source_duration_ms,omitempty"`
}

type Receipt struct {
	ActionUnconfirmed bool                 `json:"action_unconfirmed,omitempty"`
	OperationID       string               `json:"operation_id,omitempty"`
	Outcome           string               `json:"outcome"`
	Digest            string               `json:"digest"`
	CompletedSteps    int                  `json:"completed_steps"`
	FailedStep        int                  `json:"failed_step,omitempty"`
	CurrentURL        string               `json:"current_url,omitempty"`
	ScreenshotPath    string               `json:"screenshot_path,omitempty"`
	DOMHint           string               `json:"dom_hint,omitempty"`
	DurationMS        int64                `json:"duration_ms,omitempty"`
	Trace             []BrowserActionTrace `json:"trace,omitempty"`
}
