package hands

import (
	"testing"
	"time"

	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestDefconShedsSpeculationAndNewSandboxAllocations(t *testing.T) {
	src, newJob := jobFixture(t)
	s := fixture(t, NewMock(), Config{BundleSource: src, ReapInterval: time.Hour, IdleTimeout: time.Hour})
	c, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)
	if err = c.Override(t.Context(), defcon.ShedLuxury); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.WakeSpeculatively(t.Context(), alice, "alice-room", 0); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err = c.Override(t.Context(), defcon.SafeReadonly); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AttachOrStartJob(t.Context(), alice, newJob); err == nil || fault.Classify(err).HTTPStatus() != 429 {
		t.Fatal("new sandbox job escaped", err)
	}
	if lease, err := s.Acquire(t.Context()); lease != nil || fault.Classify(err).HTTPStatus() != 429 {
		t.Fatal(lease, err)
	}
	if _, err := s.Desktop(t.Context(), alice, wire.DesktopRequest{Action: "start"}); err == nil || fault.Classify(err).HTTPStatus() != 429 {
		t.Fatalf("sandbox admitted: %v", err)
	}
	if d, err := s.Desktop(t.Context(), alice, wire.DesktopRequest{Action: "status"}); err != nil || d.State != Stopped {
		t.Fatal(d.State, err)
	}
}
