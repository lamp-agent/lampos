// Package allinone hosts the combined development process and lampd utilities.
package allinone

import (
	"io"

	"github.com/lamp-agent/lampos/gateway"
)

type DevHandsStarter = gateway.DevHandsStarter
type DevAppMount = gateway.DevAppMount
type DevEvolutionStarter = gateway.DevEvolutionStarter

// The embedded Hands fixture receives these inputs from the combined host.
type ServiceAuthority = gateway.ServiceAuthority
type LeaseChecker = gateway.LeaseChecker
type BundleSource = gateway.BundleSource

func RunDev(args []string, start DevHandsStarter, app DevAppMount, evolution ...DevEvolutionStarter) int {
	return gateway.DevMain(args, start, app, evolution...)
}

func ImportSkillFile(source, destination string, overwrite bool) (string, error) {
	return gateway.ImportSkillFile(source, destination, overwrite)
}

// LoadProfile checks a lampd configuration for all three roles.
func LoadProfile(r io.Reader, getenv func(string) string) (gateway.Config, error) {
	cfg, err := gateway.Load(r, getenv)
	if err != nil {
		return cfg, err
	}
	roles, err := gateway.ParseRoles("all")
	if err != nil {
		return cfg, err
	}
	return cfg, cfg.ValidateStart(roles, getenv)
}
