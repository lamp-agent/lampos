// Package admission defines resource ceilings for admitted work.
package admission

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/netpolicy"
)

const (
	EgressNone     = "none"
	EgressFiltered = "filtered"
)

// PortSet is an immutable, comparable set. Independent nodes can compare the
// complete envelope when adopting an existing carrier. Its wire form is an array.
type PortSet struct{ packed string }

func NewPortSet(ports ...uint16) (PortSet, error) {
	if len(ports) > 65535 {
		return PortSet{}, fmt.Errorf("%w: too many egress ports", api.ErrInvalid)
	}
	sorted := slices.Clone(ports)
	slices.Sort(sorted)
	if len(sorted) > 0 && sorted[0] == 0 {
		return PortSet{}, fmt.Errorf("%w: invalid egress port", api.ErrInvalid)
	}
	b := make([]byte, 0, len(sorted)*2)
	for _, port := range slices.Compact(sorted) {
		b = binary.BigEndian.AppendUint16(b, port)
	}
	return PortSet{string(b)}, nil
}

func (s PortSet) Ports() []uint16 {
	out := make([]uint16, len(s.packed)/2)
	for i := range out {
		out[i] = uint16(s.packed[2*i])<<8 | uint16(s.packed[2*i+1])
	}
	return out
}

func (s PortSet) Contains(port uint16) bool {
	lo, hi := 0, len(s.packed)/2
	for lo < hi {
		mid := lo + (hi-lo)/2
		at := uint16(s.packed[2*mid])<<8 | uint16(s.packed[2*mid+1])
		if at == port {
			return true
		}
		if at < port {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return false
}

func (s PortSet) MarshalJSON() ([]byte, error) { return json.Marshal(s.Ports()) }
func (s *PortSet) UnmarshalJSON(raw []byte) error {
	var ports []uint16
	if err := json.Unmarshal(raw, &ports); err != nil {
		return err
	}
	return s.set(ports)
}
func (s PortSet) MarshalYAML() (any, error) { return s.Ports(), nil }
func (s *PortSet) UnmarshalYAML(decode func(any) error) error {
	var ports []uint16
	if err := decode(&ports); err != nil {
		return err
	}
	return s.set(ports)
}
func (s *PortSet) set(ports []uint16) error {
	v, err := NewPortSet(ports...)
	if err == nil {
		*s = v
	}
	return err
}

// Memory and disk are measured in MiB. MaxEgressBps is bits per second across
// all outbound connections belonging to the sandbox. The none profile has no
// outbound interface regardless of the configured ceiling.
type SandboxEnvelope struct {
	CPUMilli           int     `json:"cpu_quota_millicores" yaml:"cpu_quota_millicores"`
	MemoryMB           int     `json:"memory_limit_mb" yaml:"memory_limit_mb"`
	DisableSwap        bool    `json:"disable_swap" yaml:"disable_swap"`
	PIDsMax            int     `json:"max_pids" yaml:"max_pids"`
	DiskQuotaMB        int     `json:"workspace_quota_mb" yaml:"workspace_quota_mb"`
	MaxEgressBps       int64   `json:"max_egress_bps" yaml:"max_egress_bps"`
	BlockedEgressPorts PortSet `json:"blocked_egress_ports" yaml:"blocked_egress_ports"`
	EgressMode         string  `json:"egress_mode" yaml:"egress_mode"`
}

var mandatoryPorts, _ = NewPortSet(25, 465, 587)

const DefaultEgressBps int64 = 8_000_000

func DefaultSandboxEnvelope() SandboxEnvelope {
	return SandboxEnvelope{CPUMilli: 1000, MemoryMB: 1024, DisableSwap: true, PIDsMax: 256, DiskQuotaMB: 1024,
		BlockedEgressPorts: mandatoryPorts, EgressMode: EgressNone, MaxEgressBps: DefaultEgressBps}
}

func (s SandboxEnvelope) Normalize() (SandboxEnvelope, error) {
	d := DefaultSandboxEnvelope()
	if s.CPUMilli == 0 {
		s.CPUMilli = d.CPUMilli
	}
	if s.MemoryMB == 0 {
		s.MemoryMB = d.MemoryMB
	}
	if s.PIDsMax == 0 {
		s.PIDsMax = d.PIDsMax
	}
	if s.DiskQuotaMB == 0 {
		s.DiskQuotaMB = d.DiskQuotaMB
	}
	if s.EgressMode == "" {
		s.EgressMode = d.EgressMode
	}
	if s.MaxEgressBps == 0 {
		s.MaxEgressBps = d.MaxEgressBps
	}
	s.DisableSwap = true
	if !s.BlockedEgressPorts.containsMandatory() {
		ports := s.BlockedEgressPorts.Ports()
		for _, port := range mandatoryPorts.Ports() {
			if !s.BlockedEgressPorts.Contains(port) {
				ports = append(ports, port)
			}
		}
		combined, err := NewPortSet(ports...)
		if err != nil {
			return SandboxEnvelope{}, err
		}
		s.BlockedEgressPorts = combined
	}
	if err := s.Validate(); err != nil {
		return SandboxEnvelope{}, err
	}
	return s, nil
}

func (s PortSet) containsMandatory() bool {
	return s.Contains(25) && s.Contains(465) && s.Contains(587)
}

func (s SandboxEnvelope) Validate() error {
	switch {
	case s.PIDsMax < 8 || s.PIDsMax > 8192:
		return fmt.Errorf("%w: max_pids must be 8..8192", api.ErrInvalid)
	case s.CPUMilli < 10 || s.CPUMilli > 64000:
		return fmt.Errorf("%w: cpu_quota_millicores must be 10..64000", api.ErrInvalid)
	case s.MemoryMB < 64 || s.MemoryMB > 65536:
		return fmt.Errorf("%w: memory_limit_mb must be 64..65536", api.ErrInvalid)
	case s.DiskQuotaMB < 1 || s.DiskQuotaMB > 1048576:
		return fmt.Errorf("%w: workspace_quota_mb must be 1..1048576", api.ErrInvalid)
	case !s.DisableSwap:
		return fmt.Errorf("%w: sandbox swap must be disabled", api.ErrInvalid)
	case s.EgressMode != EgressNone && s.EgressMode != EgressFiltered:
		return fmt.Errorf("%w: unsupported sandbox egress mode", api.ErrInvalid)
	case s.MaxEgressBps < 8_000 || s.MaxEgressBps > 100_000_000_000:
		return fmt.Errorf("%w: max_egress_bps must be 8000..100000000000", api.ErrInvalid)
	case !s.BlockedEgressPorts.containsMandatory():
		return fmt.Errorf("%w: mandatory egress ports missing", api.ErrInvalid)
	}
	return nil
}

// EgressRules binds the destination decision to the immutable envelope.
// The slices describe the policy to callers and can be modified independently.
type EgressRules struct {
	DenyAll        bool
	DeniedCIDRs    []netip.Prefix
	DeniedTCPPorts []uint16
	filtered       bool
	blocked        PortSet
}

func (s SandboxEnvelope) EgressRules() (EgressRules, error) {
	s, err := s.Normalize()
	if err != nil {
		return EgressRules{DenyAll: true}, err
	}
	return EgressRules{DenyAll: s.EgressMode == EgressNone, DeniedCIDRs: netpolicy.NonPublicPrefixes(),
		DeniedTCPPorts: s.BlockedEgressPorts.Ports(), filtered: s.EgressMode == EgressFiltered, blocked: s.BlockedEgressPorts}, nil
}

func (r EgressRules) AllowsTCP(to netip.AddrPort) bool {
	return r.filtered && !r.DenyAll && to.Port() != 0 && !r.blocked.Contains(to.Port()) && netpolicy.PublicAddress(to.Addr().Unmap()) && to.Addr().Zone() == ""
}
