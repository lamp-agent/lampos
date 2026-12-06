package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func TestLocallyConfirmedSnapshotRewind(t *testing.T) {
	auditDir := filepath.Join(t.TempDir(), "audit")
	t.Setenv("LAMP_AUDIT_DIR", auditDir)
	stopAudit, err := telemetry.StartAudit("lamp-edge")
	if err != nil {
		t.Fatal(err)
	}
	defer stopAudit()
	pub, private, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	const sid = "01bc1d7b-b941-476d-82fc-62f8b012ba7f"
	const device = "34bc1d7b-b941-476d-82fc-62f8b012ba7f"
	owner := api.Scope{TenantID: "org", UserID: "user"}
	mount := edge.MountID(device, "src")
	var mu sync.Mutex
	var target, safety *edge.SnapshotCheckpoint
	var deny, changed, done, loseCompletion bool
	var authorized int
	valid := map[string]bool{}
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == edgePrefix+"/challenge" {
			var b [32]byte
			rand.Read(b[:])
			n := base64.RawURLEncoding.EncodeToString(b[:])
			valid[n] = true
			json.NewEncoder(w).Encode(edge.Challenge{Nonce: n, ExpiresAt: time.Now().Add(30 * time.Second)})
			return
		}
		var p edge.SnapshotProof
		if r.URL.Path != edgePrefix+"/local-snapshots" || json.NewDecoder(r.Body).Decode(&p) != nil || !p.Verify(pub, time.Now()) || !valid[p.Statement.Nonce] || deny || p.Statement.Owner != owner || p.Statement.DeviceID != device || p.Statement.SessionID != sid || p.Statement.MountID != mount {
			w.WriteHeader(403)
			return
		}
		delete(valid, p.Statement.Nonce)
		reply := edge.SnapshotReply{SeqNo: 4, ValidUntil: p.Statement.ExpiresAt, SafetyID: "fdeca631-e431-4c02-9811-769a83f6b2bf"}
		switch p.Statement.Action {
		case edge.SnapshotSave:
			target = p.Statement.Receipt
		case edge.RestorePlan, edge.RestoreAuthorize:
			if p.Statement.Action == edge.RestoreAuthorize {
				want, err := p.Statement.RestoreApproval(target, safety)
				if err != nil || p.Statement.Approval == nil || want != *p.Statement.Approval {
					w.WriteHeader(403)
					return
				}
				authorized++
			}
			copy := *target
			if changed {
				copy.ManifestDigest = strings.Repeat("0", 64)
			}
			reply.Target, reply.Safety, reply.Complete = &copy, safety, done
		case edge.RestoreSafety:
			safety = p.Statement.Receipt
		case edge.RestoreComplete:
			want, err := p.Statement.RestoreApproval(target, safety)
			if err != nil || p.Statement.Approval == nil || want != *p.Statement.Approval {
				w.WriteHeader(403)
				return
			}
			if loseCompletion {
				w.WriteHeader(503)
				return
			}
			done = safety != nil && p.Statement.Receipt.ManifestDigest == target.ManifestDigest
		}
		json.NewEncoder(w).Encode(reply)
	}))
	defer web.Close()
	parent := t.TempDir()
	dir, work := filepath.Join(parent, "profile"), filepath.Join(parent, "work")
	if e = prepareDirectory(dir); e != nil {
		t.Fatal(e)
	}
	if e = os.MkdirAll(filepath.Join(work, ".git"), 0700); e != nil {
		t.Fatal(e)
	}
	if e = savePrivate(dir, credentialFile, pairing{Gateway: web.URL, DeviceID: device, TenantID: owner.TenantID, UserID: owner.UserID, Seed: private.Seed(), ServerJWKS: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	write := func(name, value string) {
		t.Helper()
		if e := os.WriteFile(filepath.Join(work, name), []byte(value), 0600); e != nil {
			t.Fatal(e)
		}
	}
	check := func(name, value string) {
		t.Helper()
		b, e := os.ReadFile(filepath.Join(work, name))
		if e != nil || string(b) != value {
			t.Fatal(name, string(b), e)
		}
	}
	var hash string
	var output bytes.Buffer
	run := func(cmd string) error {
		output.Reset()
		return localSnapshot(t.Context(), dir, cmd, work, "src", sid, "time-travel", hash, true, web.Client(), &output)
	}
	write("file.txt", "one")
	write(".git/config", "old")
	if e = run("checkpoint"); e == nil {
		t.Fatal("unregistered workspace accepted")
	}
	resolved, e := resolveRoot(dir, work)
	if e != nil {
		t.Fatal(e)
	}
	if e = bindPath(dir, device, "src", resolved); e != nil {
		t.Fatal(e)
	}
	if e = run("checkpoint"); e != nil {
		t.Fatal(e)
	}
	write("file.txt", "two")
	write(".git/config", "current")
	mu.Lock()
	changed = true
	mu.Unlock()
	if e = run("restore"); e == nil {
		t.Fatal("altered remote digest accepted")
	}
	check("file.txt", "two")
	mu.Lock()
	changed = false
	deny = true
	mu.Unlock()
	if e = run("restore"); e == nil {
		t.Fatal("revoked device permitted to restore")
	}
	check("file.txt", "two")
	mu.Lock()
	deny = false
	mu.Unlock()
	if e = run("restore"); e != nil {
		t.Fatal(e)
	}
	check("file.txt", "two")
	fields := strings.Fields(output.String())
	if len(fields) < 2 || fields[len(fields)-2] != "--approve-sha256" || !edge.ValidCommandHash(fields[len(fields)-1]) {
		t.Fatal("missing local review", output.String())
	}
	want := fields[len(fields)-1]
	hash = strings.Repeat("0", 64)
	if e = run("restore"); e == nil {
		t.Fatal("unrelated approval accepted")
	}
	check("file.txt", "two")
	mu.Lock()
	if authorized != 0 {
		t.Fatal("authorized without local confirmation")
	}
	loseCompletion = true
	mu.Unlock()
	hash = want
	if e = run("restore"); e == nil {
		t.Fatal("missing completion failure")
	}
	check("file.txt", "one")
	write("file.txt", "edited after apply")
	mu.Lock()
	loseCompletion = false
	mu.Unlock()
	check(".git/config", "current")
	if e = run("restore"); e != nil {
		t.Fatal(e)
	}
	mu.Lock()
	defer mu.Unlock()
	check("file.txt", "edited after apply")
	if authorized != 2 || !done || safety == nil || safety.ManifestDigest == target.ManifestDigest {
		t.Fatal("missing completed safety receipt", done)
	}
	stopAudit()
	files, err := filepath.Glob(filepath.Join(auditDir, "*.jsonl"))
	if err != nil || len(files) != 1 {
		t.Fatal("missing audit segment", err)
	}
	audit, err := os.ReadFile(files[0])
	if err != nil || bytes.Count(audit, []byte("edge_hitl_receipt")) != 1 || bytes.Contains(audit, []byte(sid)) || bytes.Contains(audit, []byte(want)) {
		t.Fatal("approval retry leaked or duplicated the local receipt", err)
	}
}
