package admission

import (
	"encoding/json"
	"net/netip"
	"testing"
)

func TestSandboxEnvelopeRoundTripAndMandatoryCeilings(t *testing.T) {
	var s SandboxEnvelope
	if err := json.Unmarshal([]byte(`{"blocked_egress_ports":[443,25,443],"egress_mode":"filtered","max_egress_bps":64000}`), &s); err != nil {
		t.Fatal(err)
	}
	s, err := s.Normalize()
	if err != nil || !s.DisableSwap || s.MaxEgressBps != 64000 || s.DiskQuotaMB != 1024 {
		t.Fatal(s, err)
	}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	var decoded SandboxEnvelope
	if err = json.Unmarshal(raw, &decoded); err != nil || decoded != s {
		t.Fatal(decoded, err)
	}
	rules, err := decoded.EgressRules()
	if err != nil {
		t.Fatal(err)
	}
	rules.DeniedTCPPorts[0] = 80
	for _, dest := range []string{"93.184.216.34:443", "93.184.216.34:25", "93.184.216.34:465", "93.184.216.34:587", "169.254.169.254:80", "[fd00:ec2::254]:80"} {
		if rules.AllowsTCP(netip.MustParseAddrPort(dest)) {
			t.Errorf("allowed %s", dest)
		}
	}
	if !rules.AllowsTCP(netip.MustParseAddrPort("93.184.216.34:80")) {
		t.Fatal("allowed address blocked")
	}
	for _, rate := range []int64{-1, 7999, 100000000001} {
		s.MaxEgressBps = rate
		if _, err := s.Normalize(); err == nil {
			t.Fatal("invalid bandwidth accepted", rate)
		}
	}
	if err = json.Unmarshal([]byte(`[0]`), &s.BlockedEgressPorts); err == nil {
		t.Fatal("zero port accepted")
	}
}
