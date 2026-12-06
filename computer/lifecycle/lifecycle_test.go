package lifecycle

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type testNode struct {
	archive                        *snapshot.Archive
	files                          map[string]string
	failBackup, failResume, active bool
	failRestore                    bool
	launches, resumes              int
	backups                        int
}

func (n *testNode) Boot(ctx context.Context, s drivers.Spec, r *snapshot.Ref) error {
	id := s.InstanceID()
	if _, ok := n.files[id]; ok {
		return nil
	}
	content := ""
	if r != nil {
		if n.failRestore {
			return errors.New("injected snapshot read failure")
		}
		var stream bytes.Buffer
		if err := n.archive.Restore(ctx, s.Owner, s.ArchiveID(), *r, &stream); err != nil {
			return err
		}
		tarball := tar.NewReader(&stream)
		h, err := tarball.Next()
		if err != nil || h.Name != "state.txt" {
			return errors.New("missing trial file")
		}
		data, err := io.ReadAll(tarball)
		if err != nil {
			return err
		}
		content = string(data)
	}
	n.files[id] = content
	n.launches++
	return nil
}
func (n *testNode) Pause(context.Context, drivers.Spec) error { return nil }
func (n *testNode) Resume(_ context.Context, s drivers.Spec) error {
	if n.failResume {
		return io.ErrUnexpectedEOF
	}
	if _, ok := n.files[s.InstanceID()]; !ok {
		return ErrNotFound
	}
	n.resumes++
	return nil
}

func TestHealthyWarmReuseAndRestartAfterUncommittedBoot(t *testing.T) {
	ctx := t.Context()
	inner := NewMemory()
	repo := &failPublish{Repository: inner, once: true}
	m, fleet, nodes, _ := testController(t, repo)
	if _, err := m.Wake(ctx, testOwner); err == nil {
		t.Fatal("injected lost publish was acknowledged")
	}
	pending, err := m.Get(ctx, testOwner)
	if err != nil || pending.Phase != waking || pending.Target.NodeID == "" || nodes.launches != 1 {
		t.Fatal(pending, err)
	}
	// A new coordinator retries the same reservation and immutable boot.
	next := *m
	next.cfg.Repository = inner
	first, err := next.Wake(ctx, testOwner)
	if err != nil || first.Generation != pending.Target.Generation || nodes.launches != 1 {
		t.Fatal(first, err)
	}
	before := mustFleet(t, fleet)
	if err = next.Pause(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	warm, err := next.Get(ctx, testOwner)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := next.Wake(ctx, testOwner)
	if err != nil || resumed.InstanceID() != first.InstanceID() || resumed.Fence <= first.Fence || nodes.resumes != 1 || nodes.launches != 1 {
		t.Fatal(resumed, err)
	}
	hot, err := next.Get(ctx, testOwner)
	if err != nil || hot.Current.Reservation != warm.Current.Reservation {
		t.Fatal(hot, err)
	}
	after := mustFleet(t, fleet)
	for i := range before {
		if before[i].Reserved != after[i].Reserved {
			t.Fatal("local wake double-reserved capacity")
		}
	}
}

type failPublish struct {
	Repository
	once bool
}

func (f *failPublish) WithSandbox(ctx context.Context, o api.Scope, a Access, fn func(context.Context, Session) error) error {
	return f.Repository.WithSandbox(ctx, o, a, func(ctx context.Context, s Session) error { return fn(ctx, interceptPublish{s, f}) })
}

type interceptPublish struct {
	Session
	failure *failPublish
}

func (s interceptPublish) Save(ctx context.Context, r Record) error {
	if s.failure.once && r.Tier == Hot && r.Phase == "" {
		s.failure.once = false
		return io.ErrUnexpectedEOF
	}
	return s.Session.Save(ctx, r)
}
func (n *testNode) Destroy(_ context.Context, s drivers.Spec) error {
	delete(n.files, s.InstanceID())
	return nil
}
func (n *testNode) Activity(context.Context, drivers.Spec) (drivers.Activity, error) {
	return drivers.Activity{Active: n.active}, nil
}
func (n *testNode) Backup(ctx context.Context, s drivers.Spec) (snapshot.Ref, error) {
	if n.failBackup {
		return snapshot.Ref{}, io.ErrUnexpectedEOF
	}
	n.backups++
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	data := []byte(n.files[s.InstanceID()])
	if err := w.WriteHeader(&tar.Header{Name: "state.txt", Mode: 0600, Typeflag: tar.TypeReg, Size: int64(len(data))}); err != nil {
		return snapshot.Ref{}, err
	}
	if _, err := w.Write(data); err != nil {
		return snapshot.Ref{}, err
	}
	if err := w.Close(); err != nil {
		return snapshot.Ref{}, err
	}
	return n.archive.Save(ctx, s.Owner, s.ArchiveID(), &b)
}
func testController(t *testing.T, repo Repository) (*Manager, *scheduler.Memory, *testNode, *time.Time) {
	t.Helper()
	cache, err := snapshot.New(snapshot.NewMemory(), "eval-bucket", snapshot.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	nodes := &testNode{archive: cache, files: map[string]string{}}
	fleet, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b"} {
		if err = fleet.Heartbeat(t.Context(), scheduler.Node{ID: id, Capacity: scheduler.Resources{CPUMillis: 5000, MemoryBytes: 4 << 30, DiskBytes: 10 << 30}}); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	m, err := New(Config{Repository: repo, Allocator: fleet, Nodes: nodes, Now: func() time.Time { return now }, WarmIdleTimeout: time.Minute, ColdIdleTimeout: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	return m, fleet, nodes, &now
}

var testOwner = api.Scope{TenantID: "tenant-a", UserID: "member"}

func TestWakeMeasuresOriginalTierOnce(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	ctx := t.Context()
	p, err := telemetry.Init(ctx, "control-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	m, _, _, _ := testController(t, NewMemory())
	m.cfg.DriverForNode = func(id string) string {
		if id != "a" {
			t.Fatalf("unknown destination %q", id)
		}
		return "firecracker"
	}
	for _, tier := range []Tier{Cold, Hot, Warm} {
		if tier == Warm {
			if err = m.Pause(ctx, testOwner); err != nil {
				t.Fatal(err)
			}
		}
		if _, err = m.Wake(ctx, testOwner); err != nil {
			t.Fatal(err)
		}
	}
	var measurements metricdata.ResourceMetrics
	if err = p.Reader.Collect(ctx, &measurements); err != nil {
		t.Fatal(err)
	}
	got := map[string]uint64{}
	for _, scope := range measurements.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "lamp_sandbox_wake_duration_ms" {
				continue
			}
			for _, point := range metric.Data.(metricdata.Histogram[float64]).DataPoints {
				tier, _ := point.Attributes.Value("from_tier")
				driver, _ := point.Attributes.Value("driver")
				if driver.AsString() != "firecracker" || point.Sum < 0 {
					t.Fatalf("incorrect driver or duration: %v", point)
				}
				got[tier.AsString()] += point.Count
			}
		}
	}
	if len(got) != 3 || got["COLD"] != 1 || got["HOT"] != 1 || got["WARM"] != 1 {
		t.Fatalf("wrong wake counters: %v", got)
	}
}

func TestTiersPreserveWorkspaceAcrossNodes(t *testing.T) {
	ctx := t.Context()
	m, fleet, nodes, now := testController(t, NewMemory())
	first, err := m.Wake(ctx, testOwner)
	if err != nil || first.NodeID != "a" {
		t.Fatal(first, err)
	}
	nodes.files[first.InstanceID()] = "saved before migration"
	*now = now.Add(2 * time.Minute)
	if err = m.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	warm, err := m.Get(ctx, testOwner)
	if err != nil || warm.Tier != Warm || warm.Snapshot == nil {
		t.Fatal(warm, err)
	}
	for _, node := range mustFleet(t, fleet) {
		if node.ID == first.NodeID && node.Reserved.MemoryBytes != 1<<30 {
			t.Fatal("warm cache lost its physical capacity reservation")
		}
	}
	*now = now.Add(2 * time.Hour)
	if err = m.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	cold, err := m.Get(ctx, testOwner)
	if err != nil || cold.Tier != Cold || len(nodes.files) != 0 {
		t.Fatal(cold, err)
	}
	for _, node := range mustFleet(t, fleet) {
		if node.Reserved != (scheduler.Resources{}) {
			t.Fatal("cold node retained capacity", node)
		}
	}
	if err = fleet.SetDraining(ctx, "a", true); err != nil {
		t.Fatal(err)
	}
	second, err := m.Wake(ctx, testOwner)
	if err != nil || second.NodeID != "b" || second.Generation <= first.Generation || nodes.files[second.InstanceID()] != "saved before migration" {
		t.Fatal(second, err)
	}
	other := api.Scope{TenantID: "tenant-b", UserID: testOwner.UserID}
	if _, err = m.Get(ctx, other); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign sandbox visible", err)
	}
	if err = nodes.archive.Restore(ctx, other, cold.SandboxID, *cold.Snapshot, io.Discard); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross-tenant archive read", err)
	}
}
func mustFleet(t *testing.T, s *scheduler.Memory) []scheduler.NodeStatus {
	t.Helper()
	n, e := s.Nodes(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	return n
}

func TestFailedRemoteRestoreCannotDiscardRecoverableWarmSource(t *testing.T) {
	m, fleet, nodes, _ := testController(t, NewMemory())
	ctx := t.Context()
	first, err := m.Wake(ctx, testOwner)
	if err != nil {
		t.Fatal(err)
	}
	nodes.files[first.InstanceID()] = "latest work"
	if err = m.Pause(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	if err = fleet.SetDraining(ctx, first.NodeID, true); err != nil {
		t.Fatal(err)
	}
	nodes.failRestore = true
	if _, err = m.Wake(ctx, testOwner); err == nil {
		t.Fatal("failed restoration published HOT")
	}
	kept, err := m.Get(ctx, testOwner)
	if err != nil || kept.Tier != Warm || kept.Current.Generation != first.Generation || nodes.files[first.InstanceID()] != "latest work" {
		t.Fatal(kept, err)
	}
	nodes.failBackup = true
	if err = m.Evict(ctx, testOwner); err == nil {
		t.Fatal("lost remote receipt and destroyed warm source")
	}
	if nodes.files[first.InstanceID()] != "latest work" {
		t.Fatal("warm source lost")
	}
	nodes.failRestore = false
	next, err := m.Wake(ctx, testOwner)
	if err != nil || next.NodeID == first.NodeID || nodes.files[next.InstanceID()] != "latest work" || len(nodes.files) != 1 {
		t.Fatal(next, err)
	}
}

func TestFailedBackupKeepsOnlyCopyAndMissingWarmCacheRecovers(t *testing.T) {
	ctx := t.Context()
	m, _, nodes, _ := testController(t, NewMemory())
	first, err := m.Wake(ctx, testOwner)
	if err != nil {
		t.Fatal(err)
	}
	nodes.files[first.InstanceID()] = "only copy"
	nodes.failBackup = true
	if err = m.Evict(ctx, testOwner); err == nil {
		t.Fatal("failed backup acknowledged")
	}
	pending, err := m.Get(ctx, testOwner)
	if err != nil || pending.Phase != pausing || pending.Snapshot != nil || nodes.files[first.InstanceID()] != "only copy" {
		t.Fatal(pending, err)
	}
	nodes.failBackup = false
	if err = m.Pause(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	nodes.failResume = true
	replacement, err := m.Wake(ctx, testOwner)
	if err != nil || replacement.Generation == first.Generation || nodes.files[replacement.InstanceID()] != "only copy" {
		t.Fatal(replacement, err)
	}
	if len(nodes.files) != 1 {
		t.Fatal("retired warm cache was left behind")
	}
}

func TestLiveActivityExcludesManualAndIdleHibernation(t *testing.T) {
	ctx := t.Context()
	m, _, nodes, now := testController(t, NewMemory())
	started, done := make(chan struct{}), make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		finished <- m.WithActive(ctx, testOwner, func(context.Context, drivers.Spec) error { close(started); <-done; return nil })
	}()
	<-started
	*now = now.Add(3 * time.Hour)
	if err := m.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Evict(ctx, testOwner); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	close(done)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	nodes.active = true
	if err := m.Pause(ctx, testOwner); !errors.Is(err, ErrBusy) {
		t.Fatal("detached guest operation missed", err)
	}
	r, err := m.Get(ctx, testOwner)
	if err != nil || r.Tier != Hot || r.LastActivity.Before(*now) {
		t.Fatal(r, err)
	}
}

func TestDiskPressureOnlyEvictsWarmOnReportingNode(t *testing.T) {
	m, fleet, nodes, _ := testController(t, NewMemory())
	ctx := t.Context()
	a, err := m.Wake(ctx, testOwner)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Pause(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	if err = fleet.SetDraining(ctx, a.NodeID, true); err != nil {
		t.Fatal(err)
	}
	other := api.Scope{TenantID: "isolated", UserID: testOwner.UserID}
	b, err := m.Wake(ctx, other)
	if err != nil || b.NodeID == a.NodeID {
		t.Fatal(b, err)
	}
	if err = m.Pause(ctx, other); err != nil {
		t.Fatal(err)
	}
	n, err := m.EvictNode(ctx, a.NodeID, 1)
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
	out, err := m.Get(ctx, other)
	if err != nil || out.Tier != Warm || len(nodes.files) != 1 {
		t.Fatal(out, err)
	}
	if n, err = m.EvictNode(ctx, a.NodeID, 1); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}
