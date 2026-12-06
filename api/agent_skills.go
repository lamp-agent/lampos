package api

import "fmt"

const (
	AgentSandboxNone       = "NONE"
	AgentSandboxEphemeral  = "EPHEMERAL_ONLY"
	AgentSandboxPersonal   = "PERSONAL_COMPUTER"
	AgentSandboxClientEdge = "CLIENT_EDGE"
	AgentSandboxHybridEdge = "HYBRID_EDGE_CLOUD"
)

// MountedSkill is a trusted blueprint grant for one immutable skill archive.
type MountedSkill struct {
	SkillName            string `json:"skill_name"`
	BundleDigest         string `json:"bundle_digest"`
	AutoExposeReferences bool   `json:"auto_expose_references"`
}

var ErrUnauthorizedForAgent = fmt.Errorf("%w: unauthorized for agent", ErrForbidden)
