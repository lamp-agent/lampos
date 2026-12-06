// Package security exposes the host sandbox policy to the computer service.
package security

import "github.com/lamp-agent/lampos/pkg/admission"

const (
	EgressNone     = admission.EgressNone
	EgressFiltered = admission.EgressFiltered
)

type SandboxSecuritySpec = admission.SandboxEnvelope
type EgressRules = admission.EgressRules

func Default() SandboxSecuritySpec { return admission.DefaultSandboxEnvelope() }
