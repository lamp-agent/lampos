package agenteval

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

// Only the isolated trial store receives this coordinator. Creating the
// source event and delegated session goes through the ordinary store fences.
func openTrialSpecialist(ctx context.Context, repo store.Repository, owner api.Scope, target eval.AgentTarget) (harness.Session, error) {
	var zero harness.Session
	var catalog registry.Store
	switch r := repo.(type) {
	case *store.Memory:
		catalog = r.AgentRegistry()
	case *store.Postgres:
		catalog = r.AgentRegistry()
	default:
		return zero, api.ErrForbidden
	}
	coordinator := "eval-coordinator-" + contracts.NewID()
	_, err := catalog.Create(ctx, owner, registry.Definition{ID: coordinator, Visibility: registry.Private, Archetype: registry.Companion}, registry.Version{SystemPrompt: "Coordinate this isolated evaluation.", HandoffAgentIDs: []string{target.AgentID}, SandboxPolicy: registry.NoSandbox, MemoryPolicy: registry.NoMemory})
	if err != nil {
		return zero, err
	}
	parent, err := repo.OpenAgentSession(ctx, owner, coordinator, "")
	if err != nil {
		return zero, err
	}
	event, err := repo.AppendEvent(ctx, harness.SessionEvent{ID: contracts.NewID(), Owner: owner, DotID: parent.DotID, SessionID: parent.ID, Role: api.User, Modality: api.Text, Seq: 1, Text: "Delegate the isolated evaluation case."}, 0)
	if err != nil {
		return zero, err
	}
	parent.LastSeq = event.Seq
	child, err := harness.Spawn(parent, event, contracts.NewID())
	if err != nil {
		return zero, err
	}
	child.AgentID, child.AgentVersion = target.AgentID, target.AgentVersion
	// No external destinations or computer handles are available in these trials.
	child.DelegationCeiling = `{"tool_names":["search_memory","read_artifact","load_skills"],"computer_access":false}`
	if err = repo.CreateTask(ctx, child); err != nil {
		return zero, err
	}
	if _, err = store.AuthorizeSystemDelegation(ctx, repo, catalog, child); err != nil {
		return zero, err
	}
	return repo.Get(ctx, owner, child.ID)
}

var specialistOutputSchemas tools.SchemaCache

// An invalid or missing envelope scores as a failed case. A model's answer
// cannot change the reference data, rubric or artifact namespace.
func trialSpecialistDetail(v registry.Version, raw string) string {
	if v.DelegationContract == nil || len(raw) > 128<<10 || specialistOutputSchemas.Validate(providers.ToolDefinition{Name: "specialist_result", Parameters: v.DelegationContract.OutputSchema}, []byte(raw)) != nil {
		return ""
	}
	// Reject duplicate top-level fields before projecting the model's detail.
	d := json.NewDecoder(strings.NewReader(raw))
	if _, err := d.Token(); err != nil {
		return ""
	}
	seen := map[string]bool{}
	var detail string
	for d.More() {
		key, err := d.Token()
		field, ok := key.(string)
		if err != nil || !ok || seen[field] {
			return ""
		}
		seen[field] = true
		if field == "detail" {
			if d.Decode(&detail) != nil {
				return ""
			}
		} else {
			var ignored json.RawMessage
			if d.Decode(&ignored) != nil {
				return ""
			}
		}
	}
	return detail
}
