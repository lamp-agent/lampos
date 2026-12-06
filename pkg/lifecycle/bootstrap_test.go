package lifecycle

import (
	"strings"
	"testing"
	"time"
)

func TestTypedBootConfiguration(t *testing.T) {
	type settings struct {
		Timeout time.Duration `yaml:"timeout"`
		Count   int           `yaml:"count" json:"count"`
	}
	for _, src := range []string{"", "null", "# comment only", "unknown: hidden-value", "count: hidden-value", "count: 1\n---\ncount: 2", strings.Repeat("a", MaxConfigBytes+1)} {
		out := settings{Count: 11}
		err := DecodeYAML(strings.NewReader(src), &out)
		if err == nil || strings.Contains(err.Error(), "hidden-value") || out.Count != 11 {
			t.Fatalf("invalid YAML admitted, leaked, or published partial config")
		}
	}
	for _, src := range []string{"null", `{"unknown":"hidden-value"}`, `{"count":"hidden-value"}`, "{} {}", strings.Repeat(" ", 65)} {
		var out settings
		if err := DecodeJSON(strings.NewReader(src), &out, 64); err == nil || strings.Contains(err.Error(), "hidden-value") {
			t.Fatal("invalid JSON profile accepted or leaked")
		}
	}
	out := settings{Count: 3}
	if err := DecodeYAML(strings.NewReader("timeout: 1s"), &out); err != nil || out.Count != 3 || out.Timeout != time.Second {
		t.Fatal(out, err)
	}
}

func TestTimeoutBudget(t *testing.T) {
	for _, bad := range []TimeoutBudget{{}, {Turn: -1}, {Connect: 1, FirstToken: 1, Turn: 2}, {FirstToken: 2, Turn: 2}, {Connect: 2, Turn: 1}} {
		if bad.Validate() == nil {
			t.Fatal("invalid budget accepted", bad)
		}
	}
	if err := (TimeoutBudget{Connect: 1, FirstToken: 2, Turn: 3}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestTCPListen(t *testing.T) {
	for _, addr := range []string{"localhost", "127.0.0.1:http", ":-1", "[::1]:65536"} {
		if err := TCPListen(addr, true); err == nil {
			t.Errorf("accepted invalid address %s", addr)
		}
	}
	if TCPListen("[::1]:443", false) != nil || TCPListen(":0", true) != nil || TCPListen(":0", false) == nil {
		t.Fatal("unexpected port validation")
	}
}
