package engine

import (
	"context"
	"encoding/json"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/redaction"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
)

var correctionName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
var privateArgument = regexp.MustCompile(`(?i)auth|cookie|credential|password|passwd|secret|token|key|command|script|uri|url|path|body|header`)

func (s *runStep) reflexionAllowed(ctx context.Context) bool {
	if s.run.Origin != store.OriginUserTurn || s.c.OriginSeq == 0 ||
		s.session.Topology != "DIRECT" || s.session.ParentSessionID != "" ||
		!canReadMemory(s.profile) || s.delegatedInput() || s.in.UntrustedInterop ||
		!s.session.OwnerAuthored(s.in.Participant, s.in.BotHopCount) ||
		s.run.TaintState.IsTainted || ifc.Snapshot(ctx).IsTainted || ifc.Err(ctx) != nil {
		return false
	}
	comp, err := toolCompartment(ctx, s.session)
	return err == nil && comp.Class == traffic.Live
}

// Capture the actual approved delta only after it has passed dispatch checks.
// The checkpoint preserves the compact evidence across leases and waits.
func (s *runStep) rememberArgumentEdit(ctx context.Context) {
	i, d := s.c.Interaction, s.c.Decision
	if i == nil || d == nil || d.Decision != store.ModifyAndApprove || !s.reflexionAllowed(ctx) {
		return
	}
	if edit := argumentEdit(i.ToolName, i.ProposedArgs, d.ModifiedArgs); edit != "" {
		s.c.ArgumentCorrection = edit
	}
}

func argumentEdit(tool string, proposed, modified json.RawMessage) string {
	if !correctionName.MatchString(tool) || store.SameToolArguments(proposed, modified) {
		return ""
	}
	var before, after map[string]json.RawMessage
	if json.Unmarshal(proposed, &before) != nil || json.Unmarshal(modified, &after) != nil {
		return ""
	}
	var changes []string
	for _, key := range slices.Sorted(maps.Keys(after)) {
		value := after[key]
		pair := key + "=" + string(value)
		if !correctionName.MatchString(key) || privateArgument.MatchString(key) ||
			sameArgumentValue(before[key], value) || len(value) > 96 {
			continue
		}
		// Pass only a small changed scalar. Structured payloads can include
		// opaque credentials or operational inputs unrelated to preferences.
		if len(value) == 0 || value[0] == '{' || value[0] == '[' {
			continue
		}
		var scalar string
		if value[0] == '"' && (json.Unmarshal(value, &scalar) != nil || strings.ContainsAny(scalar, "\r\n\x00") ||
			redaction.RedactSecretsAndPII(scalar) != strings.TrimSpace(scalar)) ||
			redaction.RedactSecretsAndPII(pair) != pair {
			continue
		}
		changes = append(changes, pair)
		if len(changes) == 3 {
			break
		}
	}
	if len(changes) == 0 {
		return "Owner edited arguments to " + tool + " for this turn."
	}
	return "Approved edit to " + tool + ": " + strings.Join(changes, ", ")
}

func sameArgumentValue(a, b json.RawMessage) bool {
	if len(a) == 0 {
		return false
	}
	wrap := func(value json.RawMessage) json.RawMessage {
		return json.RawMessage(`{"v":` + string(value) + `}`)
	}
	return store.SameToolArguments(wrap(a), wrap(b))
}

// Attach evidence to the final assistant event so the lease, head, and
// lineage fences commit it atomically with successful completion.
func (s *runStep) reflexion(ctx context.Context, events []harness.SessionEvent) string {
	if !s.reflexionAllowed(ctx) {
		return ""
	}
	var notes []string
	for i := len(events) - 1; i >= 0; i-- {
		e := events[i]
		if e.Seq <= s.c.OriginSeq || e.Owner != s.run.Owner || e.SessionID != s.session.ID ||
			e.SourceSessionID != "" || e.Role != api.User || e.Subtype != "STEER" {
			continue
		}
		if source, trust := e.Provenance(s.session); source != "" || trust != api.TrustedOwner {
			continue
		}
		text := []rune(strings.Join(strings.Fields(redaction.RedactSecretsAndPII(e.Text)), " "))
		if len(text) > 0 {
			notes = append(notes, "Owner steering: "+string(text[:min(len(text), 384)]))
			break
		}
	}
	if s.c.ArgumentCorrection != "" {
		notes = append(notes, s.c.ArgumentCorrection)
	}
	return strings.Join(notes, "\n")
}
