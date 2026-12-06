package security

import (
	"errors"
	"net/netip"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestCeilingsFillOnlyOmittedValues(t *testing.T) {
	var blank SandboxSecuritySpec
	d, err := blank.Normalize()
	if err != nil || d != Default() || d.PIDsMax != 256 {
		t.Fatal(d, err)
	}
	s := SandboxSecuritySpec{MemoryMB: 128, DiskQuotaMB: 8, PIDsMax: 32, CPUMilli: 200}
	got, err := s.Normalize()
	s.EgressMode = EgressNone
	s.DisableSwap, s.MaxEgressBps, s.BlockedEgressPorts = d.DisableSwap, d.MaxEgressBps, d.BlockedEgressPorts
	if err != nil || got != s {
		t.Fatal(got, err)
	}
	for _, bad := range []SandboxSecuritySpec{{PIDsMax: -1}, {PIDsMax: 8193}, {CPUMilli: -1}, {CPUMilli: 64001}, {MemoryMB: -1}, {MemoryMB: 65537}, {DiskQuotaMB: -1}, {EgressMode: "host"}} {
		if _, err := bad.Normalize(); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(bad, err)
		}
	}
}
func TestTenantEgressDefaultsAndFilteredPolicy(t *testing.T) {
	public := netip.MustParseAddrPort("93.184.216.34:443")
	r, err := Default().EgressRules()
	if err != nil || !r.DenyAll || r.AllowsTCP(public) || (EgressRules{}).AllowsTCP(public) {
		t.Fatal(r, err)
	}
	s := Default()
	s.EgressMode = EgressFiltered
	r, err = s.EgressRules()
	if err != nil || r.DenyAll || !r.AllowsTCP(public) || !r.AllowsTCP(netip.MustParseAddrPort("[2606:4700:4700::1111]:443")) {
		t.Fatal(r, err)
	}
	for _, prefix := range []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16", "8000::/1"} {
		if !slices.Contains(r.DeniedCIDRs, netip.MustParsePrefix(prefix)) {
			t.Fatal(prefix)
		}
	}
	for _, dest := range []string{"10.1.0.1:5432", "172.31.255.255:6379", "192.168.0.1:80", "169.254.169.254:80", "[::ffff:169.254.169.254]:80", "[fd00:ec2::254]:80", "[64:ff9b::a00:1]:80", "[fe80::1%eth0]:80", "[::1]:80", "93.184.216.34:25", "93.184.216.34:465", "93.184.216.34:587"} {
		if r.AllowsTCP(netip.MustParseAddrPort(dest)) {
			t.Fatalf("allowed %s", dest)
		}
	}
	r.DeniedCIDRs[0] = netip.Prefix{}
	r.DeniedTCPPorts[0] = 0
	later, _ := s.EgressRules()
	if !later.DeniedCIDRs[0].IsValid() || later.DeniedTCPPorts[0] != 25 {
		t.Fatal("shared mutable policy slices")
	}
}
