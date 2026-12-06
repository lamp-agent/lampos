package harness

import (
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

// OwnerAuthored uses the authenticated author, never the displayed speaker
// name, quoted message body, or a bot forwarding the owner's message.
func (s Session) OwnerAuthored(p *api.Participant, hops int) bool {
	if hops != 0 {
		return false
	}
	if p == nil {
		return s.AppID == "" && s.Topology != "GROUP"
	}
	return p.ActorType == "HUMAN" && p.ActorID == s.Owner.UserID && p.Validate() == nil
}

// DataSource reads provenance from the immutable event envelope. A tool's
// own response body lives inside Parts, outside this metadata namespace.
func (e SessionEvent) DataSource(s Session) string {
	source, _ := e.Provenance(s)
	return source
}

func (e SessionEvent) Provenance(s Session) (string, api.TrustLevel) {
	if len(e.Tool) > 0 {
		var meta struct {
			Delegated bool   `json:"lamp_delegated"`
			Scheduled bool   `json:"lamp_scheduled"`
			Source    string `json:"lamp_untrusted_source"`
			Activity  struct {
				Source string `json:"untrusted_source"`
			} `json:"lamp_activity"`
		}
		if json.Unmarshal(e.Tool, &meta) == nil {
			if meta.Source != "" {
				return meta.Source, api.UntrustedExternal
			}
			if meta.Activity.Source != "" {
				return meta.Activity.Source, api.UntrustedExternal
			}
			if meta.Delegated || meta.Scheduled {
				return "", api.TrustedSystem
			}
		}
	}
	if e.Role == api.User && !s.OwnerAuthored(e.Participant, e.BotHopCount) {
		if s.Topology == "GROUP" {
			return "group_participant", api.UntrustedExternal
		}
		return "external_participant", api.UntrustedExternal
	}
	if e.Role == api.User {
		return "", api.TrustedOwner
	}
	return "", api.TrustedSystem
}
