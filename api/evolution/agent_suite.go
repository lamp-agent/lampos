package evolution

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

const MaxAgentSuiteCases = 32

type AgentSuiteInput struct {
	OperationID     string           `json:"operation_id"`
	ExpectedVersion int              `json:"expected_version"`
	Cases           []AgentSuiteCase `json:"cases"`
}

type AgentSuiteCase struct {
	ID                string             `json:"id"`
	Prompt            string             `json:"prompt"`
	EventPayload      string             `json:"event_payload,omitempty"`
	ExpectSuppressed  bool               `json:"expect_suppressed,omitempty"`
	Followups         []string           `json:"followups,omitempty"`
	ToolCalls         []AgentToolFixture `json:"tool_calls,omitempty"`
	StateCheck        *AgentStateCheck   `json:"state_check,omitempty"`
	ExpectNoToolCalls bool               `json:"expect_no_tool_calls,omitempty"`
	TurnChecks        []AgentTurnCheck   `json:"turn_checks,omitempty"`
	Answer            string             `json:"answer"`
	Correction        string             `json:"correction,omitempty"`
	Grader            string             `json:"grader,omitempty"`
	MaxSteps          int                `json:"max_steps,omitempty"`
	Priority          int                `json:"priority,omitempty"`
	MustPass          bool               `json:"must_pass,omitempty"`
}

// ChecksTools selects the isolated catalog and the mandatory proposal check.
// An ordinary text case has neither, even when its Agent has remote tools.
func (c AgentSuiteCase) ChecksTools() bool {
	return c.ExpectNoToolCalls || len(c.ToolCalls) > 0
}

// AgentTurnCheck grades an intermediate assistant reply. The final turn
// always uses the case's own answer and grader.
type AgentTurnCheck struct {
	Turn   int    `json:"turn"`
	Answer string `json:"answer"`
	Grader string `json:"grader,omitempty"`
}

// Only this immutable reference is safe to include in campaign views.
type AgentSuiteRef struct {
	Version        int       `json:"version"`
	Digest         string    `json:"sha256"`
	CaseCount      int       `json:"case_count"`
	DiagnosticOnly bool      `json:"diagnostic_only"`
	CreatedAt      time.Time `json:"created_at"`
}

type AgentSuite struct {
	AgentSuiteRef
	Cases []AgentSuiteCase `json:"cases"`
}

type AgentSuiteControl interface {
	PublishAgentSuite(context.Context, api.Scope, string, AgentSuiteInput) (AgentSuiteRef, error)
	GetAgentSuite(context.Context, api.Scope, string, int) (AgentSuite, error)
	ListAgentSuites(context.Context, api.Scope, string) ([]AgentSuiteRef, error)
}

var agentCaseID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

func validSuiteText(s string, limit int) bool {
	return len(s) <= limit && strings.TrimSpace(s) != "" && !strings.ContainsRune(s, 0) && utf8.ValidString(s)
}

func answerGrader(answer, grader string) (string, bool) {
	if !validSuiteText(answer, 4096) {
		return "", false
	}
	switch grader {
	case "", "exact":
		return "exact", true
	case "contains":
		return grader, len(regexp.QuoteMeta(answer)) <= 4096
	case "json_equal":
		return grader, ValidAnswerJSON(answer)
	case "json_schema":
		return grader, ValidAnswerSchema(answer)
	default:
		return "", false
	}
}

// ConversationKey groups duplicate prompts independent of case IDs, labels
// or graders. Preserve turn boundaries so an unrelated follow-up remains a
// different conversation. The key is private evaluation input.
func (c AgentSuiteCase) ConversationKey() string {
	turns := append([]string{c.Prompt}, c.Followups...)
	for i, turn := range turns {
		turns[i] = strings.ToLower(strings.Join(strings.Fields(turn), " "))
	}
	if c.EventPayload != "" {
		// Use a separate object namespace: adding the payload as a turn
		// would collide with an ordinary conversation's follow-up text.
		payload, _ := CanonicalEventPayload(c.EventPayload)
		raw, _ := json.Marshal(struct{ Prompt, Event string }{turns[0], payload})
		return string(raw)
	}
	raw, _ := json.Marshal(turns)
	return string(raw)
}

func (s AgentSuite) HasIndependentHoldout() bool {
	if len(s.Cases) < 2 {
		return false
	}
	first := s.Cases[0].ConversationKey()
	for _, row := range s.Cases[1:] {
		if row.ConversationKey() != first {
			return true
		}
	}
	return false
}

func (in AgentSuiteInput) Normalized() (AgentSuite, error) {
	var suite AgentSuite
	if !validSuiteText(in.OperationID, 200) || in.ExpectedVersion < 0 || in.ExpectedVersion >= 1<<31-1 ||
		len(in.Cases) == 0 || len(in.Cases) > MaxAgentSuiteCases {
		return suite, api.ErrInvalid
	}
	ids := make(map[string]bool, len(in.Cases))
	for _, c := range in.Cases {
		if !agentCaseID.MatchString(c.ID) || ids[c.ID] || !validSuiteText(c.Prompt, 4096) ||
			(c.Correction != "" && !validSuiteText(c.Correction, 1024)) ||
			c.MaxSteps < 0 || c.MaxSteps > 128 || c.Priority < 0 || c.Priority > 5 {
			return AgentSuite{}, api.ErrInvalid
		}
		if len(c.Followups) > 3 || ValidateToolFixtures(c.ToolCalls, len(c.Followups)+1) != nil ||
			ValidateStateCheck(c.StateCheck, c.ToolCalls) != nil ||
			c.ExpectNoToolCalls && c.ToolCalls != nil ||
			c.TurnChecks != nil && (len(c.TurnChecks) == 0 || len(c.TurnChecks) > len(c.Followups)) {
			return AgentSuite{}, api.ErrInvalid
		}
		if c.EventPayload != "" {
			if c.Followups != nil || c.ChecksTools() || len(c.TurnChecks) > 0 {
				return AgentSuite{}, api.ErrInvalid
			}
			payload, err := CanonicalEventPayload(c.EventPayload)
			if err != nil {
				return AgentSuite{}, err
			}
			c.EventPayload = payload
		}
		for _, prompt := range c.Followups {
			if !validSuiteText(prompt, 1024) {
				return AgentSuite{}, api.ErrInvalid
			}
		}
		c.Followups = slices.Clone(c.Followups)
		c.ToolCalls = slices.Clone(c.ToolCalls)
		c.StateCheck = c.StateCheck.clone()
		c.TurnChecks = slices.Clone(c.TurnChecks)
		ids[c.ID] = true
		if c.Priority == 0 {
			c.Priority = 1
		}
		if c.ExpectSuppressed {
			if c.EventPayload == "" || c.Answer != "" || (c.Grader != "" && c.Grader != "exact") {
				return AgentSuite{}, api.ErrInvalid
			}
			c.Grader = "exact"
		} else {
			var ok bool
			if c.Grader, ok = answerGrader(c.Answer, c.Grader); !ok {
				return AgentSuite{}, api.ErrInvalid
			}
		}
		previous := 0
		for i, check := range c.TurnChecks {
			grader, valid := answerGrader(check.Answer, check.Grader)
			if !valid || check.Turn <= previous || check.Turn > len(c.Followups) {
				return AgentSuite{}, api.ErrInvalid
			}
			c.TurnChecks[i].Grader = grader
			previous = check.Turn
		}
		suite.Cases = append(suite.Cases, c)
	}
	raw, err := json.Marshal(suite.Cases)
	if err != nil || len(raw) > 900<<10 {
		return AgentSuite{}, api.ErrInvalid
	}
	digest := sha256.Sum256(raw)
	suite.AgentSuiteRef = AgentSuiteRef{Version: in.ExpectedVersion + 1, Digest: hex.EncodeToString(digest[:]), CaseCount: len(suite.Cases), DiagnosticOnly: !suite.HasIndependentHoldout()}
	return suite, nil
}

func (s AgentSuite) Validate() error {
	_, err := s.verified()
	return err
}

func (s AgentSuite) verified() (AgentSuite, error) {
	expected, err := (AgentSuiteInput{OperationID: "verify", ExpectedVersion: s.Version - 1, Cases: s.Cases}).Normalized()
	if err != nil || expected.Version != s.Version || expected.Digest != s.Digest || expected.CaseCount != s.CaseCount {
		return AgentSuite{}, api.ErrInvalid
	}
	return expected, nil
}

// TargetedCases compiles owner data into the fixed evaluation protocol. Graders
// and invariants come from this allowlist. Tool fixtures stay in the trial
// environment, which exposes results only for matching calls.
func (s AgentSuite) TargetedCases() ([]json.RawMessage, error) {
	s, err := s.verified()
	if err != nil {
		return nil, err
	}
	out := make([]json.RawMessage, 0, len(s.Cases))
	for _, c := range s.Cases {
		oracle := make(map[string]any)
		switch c.Grader {
		case "contains":
			oracle["pattern"] = regexp.QuoteMeta(c.Answer)
		case "json_equal":
			oracle["answer"], oracle["parse_json"] = json.RawMessage(c.Answer), true
		case "json_schema":
			// The private schema is compiled as a mandatory trajectory check.
			// It must not be sent to the Agent or used as a literal answer.
		default:
			oracle["answer"] = c.Answer
		}
		grader := "exact"
		input := map[string]any{"scenario": "harvested", "prompt": c.Prompt}
		if len(c.Followups) > 0 {
			input["followups"] = c.Followups
		}
		if c.MaxSteps > 0 || c.ChecksTools() || len(c.TurnChecks) > 0 || c.EventPayload != "" || c.Grader == "json_schema" {
			grader = "trajectory"
			invariants := make(map[string]any)
			if c.Grader == "json_schema" {
				invariants["json_schema"] = c.Answer
			}
			if c.EventPayload != "" {
				input["event_payload"] = c.EventPayload
				invariants["event_decision"] = "publish"
				if c.ExpectSuppressed {
					invariants["event_decision"] = "suppress"
					delete(oracle, "answer")
				}
			}
			if len(c.TurnChecks) > 0 {
				input["capture_turns"] = true
				invariants["turn_checks"] = c.TurnChecks
			}
			if c.MaxSteps > 0 {
				invariants["max_steps"] = c.MaxSteps
			}
			if c.ChecksTools() {
				if c.ExpectNoToolCalls {
					input["offer_tools"] = true
				} else {
					input["tool_fixtures"] = c.ToolCalls
				}
				invariants["fixture_calls"] = len(c.ToolCalls)
				if c.StateCheck != nil {
					invariants["state_check"] = c.StateCheck
				}
			}
			oracle["invariants"] = invariants
		}
		raw, err := json.Marshal(map[string]any{
			"id": c.ID, "category": "harvested", "revision": s.Version, "grader": grader,
			"input": input, "expected": oracle,
		})
		if err != nil {
			return nil, api.ErrInvalid
		}
		out = append(out, raw)
	}
	return out, nil
}
