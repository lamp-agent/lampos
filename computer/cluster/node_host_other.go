//go:build !windows && !darwin && !linux

package cluster

import "errors"

func measureHost(string) (hostCapacity, error) {
	return hostCapacity{}, errors.New("node capacity telemetry unsupported on this platform")
}
