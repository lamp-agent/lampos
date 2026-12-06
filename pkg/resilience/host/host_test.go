package host

import (
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.uber.org/goleak"
)

func TestSamplerStartsObservesAndJoins(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_AUDIT_DIR", dir)
	t.Setenv("LAMP_DEFCON_INTERVAL", "50ms")
	t.Setenv("LAMP_DEFCON_ESCALATE_AFTER", "1")
	t.Setenv("LAMP_DEFCON_VALKEY_URL", "")
	stop, err := Start(t.Context(), "lampd", telemetry.Config{Exporter: "none"}, defcon.Config{Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	defcon.Report(t.Context(), defcon.Sample{Brownout: true})
	deadline := time.Now().Add(3 * time.Second)
	for defcon.Current() != defcon.CoreSurvival {
		if time.Now().After(deadline) {
			t.Fatal("host did not publish the sampled signal")
		}
		time.Sleep(5 * time.Millisecond)
	}
	stop()
	if defcon.Process() != nil {
		t.Fatal("stopped host still has an installed controller")
	}
}
