package hands

import (
	"context"
	"github.com/lamp-agent/lampos/api"
	"regexp"
	"strings"
	"unicode/utf8"
)

// SWERef selects one operator-provisioned, immutable benchmark environment.
type SWERef struct {
	InstanceID string `json:"instance_id"`
	Repo       string `json:"repo"`
	BaseCommit string `json:"base_commit"`
}

var sweRepo = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$`)
var sweInstance = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,199}$`)
var sweCommit = regexp.MustCompile(`^[0-9a-f]{40}$`)

func (r SWERef) Valid() bool {
	return sweRepo.MatchString(r.Repo) && sweInstance.MatchString(r.InstanceID) && sweCommit.MatchString(r.BaseCommit)
}

const MaxSWEPatch = 1 << 20

type SWEOracle struct {
	TestPatch  string   `json:"test_patch"`
	FailToPass []string `json:"fail_to_pass"`
	PassToPass []string `json:"pass_to_pass"`
	Version    string   `json:"version,omitempty"`
}

func (o SWEOracle) Valid() bool {
	if o.TestPatch == "" || len(o.TestPatch) > MaxSWEPatch || !utf8.ValidString(o.TestPatch) || len(o.FailToPass) == 0 || len(o.FailToPass)+len(o.PassToPass) > 8192 || len(o.Version) > 128 {
		return false
	}
	seen := map[string]bool{}
	for _, group := range [][]string{o.FailToPass, o.PassToPass} {
		for _, id := range group {
			if id == "" || len(id) > 2048 || !utf8.ValidString(id) || strings.ContainsAny(id, "\x00\r\n") || seen[id] {
				return false
			}
			seen[id] = true
		}
	}
	return true
}

type SWERequest struct {
	EvalCloseRequest
	SWERef
	Operation string     `json:"operation"`
	Path      string     `json:"path,omitempty"`
	Patch     string     `json:"patch,omitempty"`
	Oracle    *SWEOracle `json:"oracle,omitempty"`
}
type SWEResult struct {
	Text         string            `json:"text,omitempty"`
	InvalidPatch bool              `json:"invalid_patch,omitempty"`
	Tests        map[string]string `json:"tests,omitempty"` // PASSED, FAILED, or MISSING for every requested ID
}

func (q SWERequest) Validate() error {
	if !q.SWERef.Valid() || !utf8.ValidString(q.Patch) || len(q.Patch) > MaxSWEPatch {
		return api.ErrInvalid
	}
	switch q.Operation {
	case "read":
		if q.Oracle == nil && q.Patch == "" && ValidEvalPath(q.Path) {
			return nil
		}
	case "diff":
		if q.Oracle == nil && q.Path == "" {
			return nil
		}
	case "verify":
		if q.Oracle != nil && q.Oracle.Valid() && q.Path == "" {
			return nil
		}
	}
	return api.ErrInvalid
}
func (q SWERequest) Scope() string {
	if q.Operation == "read" {
		return EvalToolScope("computer_terminal")
	}
	return ScopeEvalProbe
}
func (c *Client) SWE(ctx context.Context, owner api.Scope, q SWERequest) (SWEResult, error) {
	var out SWEResult
	if err := q.Validate(); err != nil {
		return out, err
	}
	ctx = withEvalIntent(ctx, q.Scope(), q.RunID, q.AgentID, q.AgentVersion)
	err := c.callScoped(ctx, owner, q.SessionID, "v1/hands/eval/swe", q, &out)
	return out, err
}
