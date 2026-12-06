package gateway

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/computer/cluster"
	"github.com/lamp-agent/lampos/computer/drivers/mock"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/node"
	placement "github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/pkg/compliance"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
	"github.com/redis/go-redis/v9"
)

// Use a real controller, HTTP node and local workspace. Only the VM driver is
// simulated. Seeding a warm workspace exercises the retained disk path.
func erasureNode(t *testing.T, owner api.Scope, keys map[string]*identity.Authority) (*httptest.Server, func()) {
	t.Helper()
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	key := bytes.Repeat([]byte{47}, 32)
	root, inventory := t.TempDir(), t.TempDir()
	driver, err := mock.New(root, key)
	check(err)
	t.Cleanup(func() { driver.Close() })
	archive, err := snapshot.New(snapshot.NewMemory(), "sandbox-test", snapshot.Limits{})
	check(err)
	a, err := node.New(node.Config{ID: "node", StateDir: inventory, GuestKey: key, Personal: driver, Workers: driver, Archive: archive})
	check(err)
	t.Cleanup(func() { a.Close() })
	ns := httptest.NewServer(node.Handler(a, "fixture-key"))
	t.Cleanup(ns.Close)
	nodes, err := node.NewRemote(map[string]string{"node": ns.URL}, nil, "fixture-key")
	check(err)
	t.Cleanup(func() { nodes.Close() })
	fleet, err := placement.NewMemory(placement.Config{})
	check(err)
	check(fleet.Heartbeat(ctx, placement.Node{ID: "node", Capacity: placement.Resources{CPUMillis: 5000, MemoryBytes: 8 << 30, DiskBytes: 20 << 30}}))
	m, err := lifecycle.New(lifecycle.Config{Repository: lifecycle.NewMemory(), Allocator: fleet, Nodes: nodes})
	check(err)
	h, err := hands.New(ctx, hands.Config{HostID: "ctrl", JobDir: t.TempDir(), Cluster: &cluster.Hands{Manager: m, Nodes: nodes}}, nil)
	check(err)
	t.Cleanup(func() { h.Close() })
	spec, err := m.Wake(ctx, owner)
	check(err)
	guest, err := nodes.Guest(ctx, spec)
	check(err)
	err = guest.WriteFile(ctx, "erasure-private.txt", strings.NewReader("private workspace"))
	guest.Close()
	check(err)
	check(m.Pause(ctx, owner))
	handler, err := h.SignedHandler(keys[identity.Computerd], func(context.Context, api.Scope, identity.Actor) error { return nil })
	check(err)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server, func() {
		after, err := m.Get(ctx, owner)
		check(err)
		if after.Tier != lifecycle.Cold || after.Snapshot != nil || len(after.Retired) > 0 || after.ArchiveEpoch != 1 {
			t.Fatal("missing or repeated node teardown")
		}
		for _, dir := range []string{root, inventory} {
			check(filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
				if err == nil && d.Name() == "erasure-private.txt" {
					return errors.New("workspace file remains")
				}
				return err
			}))
		}
	}
}

func TestErasureFivePlanes(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("LAMP_ERASURE_ENABLED", "false")
	target, token := newUUID(), newUUID()
	t.Setenv("LAMP_ERASURE_TARGET_TOKEN", token)
	var owner api.Scope
	var adminID string
	replica := &splitReplicaFixture{addPrincipals: func(admin, _ Principal) []Principal {
		adminID = admin.UserID
		owner = api.Scope{TenantID: admin.TenantID, UserID: target}
		return []Principal{{TenantID: admin.TenantID, UserID: target, TokenEnv: "LAMP_ERASURE_TARGET_TOKEN"}}
	}}
	base, bearer, _, _ := splitAgentReplicaServers(t, "", false, nil, replica)
	admin := splitAgentClient{t, base, bearer}
	user := splitAgentClient{t, replica.secondURL, token}
	user.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	db, err := sql.Open("postgres", os.Getenv("LAMP_POSTGRES_DSN"))
	check(err)
	defer db.Close()
	exec := func(q string, args ...any) { t.Helper(); _, err := db.ExecContext(ctx, q, args...); check(err) }
	bff, err := app.Open(ctx, app.Config{GatewayURL: base, PostgresDSN: os.Getenv("LAMP_POSTGRES_DSN")})
	check(err)
	defer bff.Close()
	viewKey := ownerkeys.Digest(owner) + ":" + strings.Repeat("b", 64)
	exec(`INSERT INTO lamp_app.views(scope_key,checkpoint) VALUES($1,'{}')`, viewKey)
	exec(`INSERT INTO lamp_app.events(scope_key,seq,event) VALUES($1,1,'{}')`, viewKey)
	var uid, dot, sid string
	check(db.QueryRowContext(ctx, `SELECT u.id,d.id,s.id FROM users u JOIN dots d ON d.user_id=u.id JOIN sessions s ON s.dot_id=d.id WHERE u.subject=$1`, target).Scan(&uid, &dot, &sid))
	exec(`INSERT INTO session_events(id,session_id,seq_no,modality,role,text_content) VALUES(gen_random_uuid(),$1,1,'TEXT','user','private turn')`, sid)
	exec(`INSERT INTO memories(id,dot_id,content) VALUES(gen_random_uuid(),$1,'private memory')`, dot)
	exec(`INSERT INTO canvas_documents(id,user_id,dot_id,agent_id,session_id,title,kind,language,content,updated_by,created_at,updated_at) VALUES(gen_random_uuid(),$1,$2,'dot-default',$3,'private','markdown','','draft','USER',now(),now())`, uid, dot, sid)
	ring, err := envelope.NewLocal("test", map[string][]byte{"test": bytes.Repeat([]byte{36}, 32)})
	check(err)
	creds := envelope.Credentials{DB: db, Keys: ring}
	ref := envelope.CredentialRef{TenantID: owner.TenantID, UserID: target, Kind: "mcp", Provider: "test"}
	check(creds.Put(ctx, ref, []byte("private credential")))
	opts, err := redis.ParseURL(os.Getenv("LAMP_VALKEY_URL"))
	check(err)
	cache := redis.NewClient(opts)
	defer cache.Close()
	rooms := realtime.NewRooms(cache)
	room := realtime.Room{Owner: owner, ID: newUUID(), PrimarySessionID: sid, DotID: dot, Mode: providers.Voice}
	check(rooms.Create(ctx, room, "websocket"))
	_, err = rooms.Join(ctx, room)
	check(err)
	hot := ownerkeys.Window(owner, sid)
	check(cache.Set(ctx, hot, "private window", time.Hour).Err())
	bucket, err := s3.New(s3.Config{Endpoint: os.Getenv("LAMP_TEST_S3_ENDPOINT"), Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"), Region: os.Getenv("LAMP_TEST_S3_REGION"), AccessKey: os.Getenv("LAMP_TEST_S3_ACCESS_KEY"), SecretKey: os.Getenv("LAMP_TEST_S3_SECRET_KEY"), SessionToken: os.Getenv("LAMP_TEST_S3_SESSION_TOKEN")})
	check(err)
	blobs := []string{ownerkeys.Artifacts(owner) + sid + "/blob", ownerkeys.Media(owner) + "attachment", ownerkeys.Sandboxes(owner) + "disk/cold"}
	for _, key := range blobs {
		check(bucket.Put(ctx, key, "application/octet-stream", []byte("private data")))
	}
	keys, err := identity.NewDevelopmentAuthorities()
	check(err)
	server, verifyNode := erasureNode(t, owner, keys)
	t.Setenv("LAMP_ERASURE_ADMINS", fmt.Sprintf(`[{"tenant_id":%q,"user_id":%q}]`, owner.TenantID, adminID))
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	path := "/v1/agent-api/users/" + target + "/erase"
	var job compliance.Status
	admin.request("POST", path, "", nil, &job, 202)
	status := func(phase string) compliance.Status {
		t.Helper()
		var out compliance.Status
		admin.request("GET", path, "", nil, &out, 200)
		if out.JobID != job.JobID || out.Phase != phase || (out.Receipt != "") != (phase == "COMPLETED") {
			t.Fatalf("unexpected state %s, receipt=%v", out.Phase, out.Receipt != "")
		}
		return out
	}
	status("SANDBOX")
	user.request("POST", "/v1/me/bootstrap", "", nil, nil, 403)
	lost := true
	c := compliance.ErasureCoordinator{DB: db, Signer: keys[identity.Scheduler],
		Destroy: func(ctx context.Context, o api.Scope, id string) error {
			w, err := keys[identity.Scheduler].MintWorkload(identity.Computerd)
			if err != nil {
				return err
			}
			if err = wire.EraseOwner(ctx, server.Client(), server.URL, w, o, id); err != nil {
				return err
			}
			if lost {
				lost = false
				return errors.New("lost controller acknowledgement")
			}
			return nil
		},
		Objects: func(ctx context.Context, o api.Scope) error { return compliance.EraseObjects(ctx, db, bucket, o) },
		Cache:   func(ctx context.Context, o api.Scope) error { return compliance.EraseCache(ctx, db, cache, o) },
		Views:   func(ctx context.Context, o api.Scope) error { return compliance.EraseViews(ctx, db, o) }}
	run := func() {
		t.Helper()
		claimed, err := c.ProcessOne(ctx)
		check(err)
		if !claimed {
			t.Fatal("expected runnable plane")
		}
	}
	if ok, err := c.ProcessOne(ctx); !ok || err == nil || lost {
		t.Fatalf("expected lost acknowledgement, got %v %v", ok, err)
	}
	status("SANDBOX")
	expedite := func() { exec(`UPDATE erasure_jobs SET available_at=clock_timestamp() WHERE id=$1`, job.JobID) }
	expedite()
	run()
	verifyNode()
	status("OBJECTS")
	if ok, err := c.ProcessOne(ctx); ok || err != nil {
		t.Fatal("object drain skipped", err)
	}
	expedite()
	// Suspend the first worker between an external acknowledgement and
	// checkpoint. A peer must not enter until expiry, and only its epoch wins.
	var stale = c
	entered, release := make(chan struct{}), make(chan struct{})
	stale.Objects = func(ctx context.Context, o api.Scope) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	done := make(chan error, 1)
	go func() { _, err := stale.ProcessOne(ctx); done <- err }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("unclaimed: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("claim timed out")
	}
	if ok, err := c.ProcessOne(ctx); ok || err != nil {
		t.Fatal("duplicate live claim", err)
	}
	exec(`UPDATE erasure_jobs SET claim_until=clock_timestamp()-interval '1 second' WHERE id=$1`, job.JobID)
	run()
	close(release)
	if err := <-done; !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("stale completion: %v", err)
	}
	status("CACHE")
	for _, key := range blobs {
		if _, err := bucket.Get(ctx, key, 64); !errors.Is(err, fs.ErrNotExist) {
			t.Fatal("object deletion unconfirmed", err)
		}
	}
	run()
	status("SQL")
	if n, err := cache.Exists(ctx, hot, ownerkeys.CallRoom(owner, room.ID)).Result(); err != nil || n != 0 {
		t.Fatal("window or call room remains", err)
	}
	room.ID = newUUID()
	if err := rooms.Create(ctx, room, "websocket"); !errors.Is(err, realtime.ErrRoomNotFound) {
		t.Fatal("late call re-created", err)
	}
	run()
	status("RECEIPT")
	var empty bool
	check(db.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT FROM users WHERE id=$1)
  AND NOT EXISTS(SELECT FROM sessions WHERE id=$2) AND NOT EXISTS(SELECT FROM session_events WHERE session_id=$2)
  AND NOT EXISTS(SELECT FROM memories WHERE dot_id=$3) AND NOT EXISTS(SELECT FROM canvas_documents WHERE user_id=$1)
  AND NOT EXISTS(SELECT FROM user_credentials WHERE user_id=$1)
  AND NOT EXISTS(SELECT FROM lamp_app.views WHERE scope_key=$5)
  AND NOT EXISTS(SELECT FROM lamp_app.events WHERE scope_key=$5)
  AND EXISTS(SELECT FROM erasure_jobs WHERE id=$4 AND tenant_id IS NULL AND subject IS NULL AND receipt IS NULL)`, uid, sid, dot, job.JobID, viewKey).Scan(&empty))
	if !empty {
		t.Fatal("residual SQL state or premature receipt")
	}
	c.Signer = keys[identity.Gateway]
	if ok, err := c.ProcessOne(ctx); !ok || !errors.Is(err, api.ErrForbidden) {
		t.Fatal("wrong signer accepted", err)
	}
	status("RECEIPT")
	c.Signer = keys[identity.Scheduler]
	expedite()
	run()
	final := status("COMPLETED")
	receipt, err := keys[identity.Gateway].VerifyErasureReceipt(final.Receipt)
	check(err)
	if receipt.JobID != job.JobID {
		t.Fatal("signature bound to wrong job")
	}
	var retry compliance.Status
	admin.request("POST", path, "", nil, &retry, 202)
	if retry != final {
		t.Fatal("retry changed the signed receipt")
	}
	if ok, err := c.ProcessOne(ctx); ok || err != nil {
		t.Fatal("completed request was re-dispatched", err)
	}
	user.request("POST", "/v1/me/bootstrap", "", nil, nil, 403)
}
