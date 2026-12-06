package artifacts

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

func TestArtifactIdentityOwnershipAndBytes(t *testing.T) {
	ctx := context.Background()
	s := NewMemory()
	o := api.Scope{TenantID: "tenant", UserID: "one"}
	raw := []byte("secret instructions\nsecond line\n")
	ref, err := s.Put(ctx, o, "session", "text/plain", raw)
	if err != nil {
		t.Fatal(err)
	}
	id, valid := api.ParseArtifactURI(ref.URI)
	if ref.URI != URI(ref.ID) || !valid || id != ref.ID || ref.Size != int64(len(raw)) || ref.LineCount != 2 {
		t.Fatal(ref)
	}
	again, err := s.Put(ctx, o, "session", "text/plain", raw)
	if err != nil || again != ref {
		t.Fatal("unstable identity", again, err)
	}
	meta, err := json.Marshal(ref)
	if err != nil || bytes.Contains(meta, []byte("secret instructions")) {
		t.Fatal("tool content leaked into identity metadata", err)
	}
	raw[0] = 'X'
	head, err := s.Read(ctx, o, "session", ReadRequest{URI: ref.URI, Mode: "head", Limit: 6})
	if err != nil || head.Content != "secret" || !head.More || head.NextOffset != 6 {
		t.Fatal(head, err)
	}
	tail, err := s.Read(ctx, o, "session", ReadRequest{URI: ref.URI, Mode: "tail", Limit: 5})
	if err != nil || tail.Content != "line\n" || tail.More || tail.NextOffset != ref.Size {
		t.Fatal(tail, err)
	}
	for _, bad := range []struct {
		o       api.Scope
		session string
	}{{api.Scope{TenantID: "other", UserID: o.UserID}, "session"}, {api.Scope{TenantID: o.TenantID, UserID: "other"}, "session"}, {o, "other-session"}} {
		_, err := s.Read(ctx, bad.o, bad.session, ReadRequest{URI: ref.URI})
		if !errors.Is(err, ErrNotFound) {
			t.Fatal("out-of-scope lookup", err)
		}
		other, err := s.Put(ctx, bad.o, bad.session, "text/plain", []byte("secret instructions\nsecond line\n"))
		if err != nil || other.URI == ref.URI {
			t.Fatal("references should not correlate across scopes", err)
		}
	}
}

func TestGrepResumesAcrossByteWindowsAndBinaryPagesAreLossless(t *testing.T) {
	ctx := context.Background()
	o := api.Scope{TenantID: "t", UserID: "u"}
	s := NewMemory()
	data := strings.Repeat("x", grepScanBytes-2) + "find this in one long JSON string find"
	ref, err := s.Put(ctx, o, "s", "text/plain", []byte(data))
	if err != nil {
		t.Fatal(err)
	}
	q := ReadRequest{URI: ref.URI, GrepPattern: "find", Limit: 4}
	first, err := s.Read(ctx, o, "s", q)
	if err != nil || len(first.Matches) != 1 || first.Matches[0].Content != "find" ||
		first.Matches[0].Offset != grepScanBytes-2 || first.NextOffset != grepScanBytes+2 || !first.More {
		t.Fatal(first, err)
	}
	q.Offset = first.NextOffset
	last, err := s.Read(ctx, o, "s", q)
	if err != nil || len(last.Matches) != 1 || last.Matches[0].Offset != int64(len(data)-4) || last.More {
		t.Fatal(last, err)
	}
	ref, err = s.Put(ctx, o, "s", "application/octet-stream", []byte{1, 0xff, 0x80, 4})
	if err != nil {
		t.Fatal(err)
	}
	p, err := s.Read(ctx, o, "s", ReadRequest{URI: ref.URI, Offset: 1, Limit: 2})
	if err != nil || p.Encoding != "base64" || p.Content != base64.StdEncoding.EncodeToString([]byte{0xff, 0x80}) {
		t.Fatal(p, err)
	}
	for _, invalid := range []ReadRequest{{URI: ref.URI, Limit: maxPageBytes + 1}, {URI: ref.URI, Offset: 6},
		{URI: ref.URI, Mode: "grep"}, {URI: "artifact://../../private"}} {
		if _, err := s.Read(ctx, o, "s", invalid); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("invalid request", invalid, err)
		}
	}
}

type testCatalog struct {
	*memory
	owner          api.Scope
	refuseRegister bool
}

func (c *testCatalog) Get(ctx context.Context, owner api.Scope, id string) (harness.Session, error) {
	if owner != c.owner || id != "s" {
		return harness.Session{}, api.ErrForbidden
	}
	return harness.Session{Owner: owner, ID: id}, ctx.Err()
}

func (c *testCatalog) Register(ctx context.Context, o api.Scope, s string, rec Record) error {
	if c.refuseRegister {
		return errors.New("catalog temporarily unavailable")
	}
	return c.memory.Register(ctx, o, s, rec)
}

func TestPersistentRetriesAndAuthorizesBeforeBlobIO(t *testing.T) {
	ctx := context.Background()
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	blobs := &memory{objects: map[string][]byte{}, refs: map[scopedID]Record{}}
	catalog := &testCatalog{memory: blobs, owner: owner, refuseRegister: true}
	repo, err := NewPersistent(blobs, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Put(ctx, owner, "other", "text/plain", []byte("x")); !errors.Is(err, api.ErrForbidden) || len(blobs.objects) != 0 {
		t.Fatal("unauthorized blob write", err)
	}
	if _, err := repo.Put(ctx, owner, "s", "text/plain", []byte("x")); err == nil || len(blobs.objects) != 1 || len(blobs.refs) != 0 {
		t.Fatal("failed registration published a reference")
	}
	catalog.refuseRegister = false
	ref, err := repo.Put(ctx, owner, "s", "text/plain", []byte("x"))
	if err != nil || len(blobs.objects) != 1 || len(blobs.refs) != 1 {
		t.Fatal("retry was not idempotent", err)
	}
	reopened, err := NewPersistent(blobs, catalog)
	if err != nil {
		t.Fatal(err)
	}
	p, err := reopened.Read(ctx, owner, "s", ReadRequest{URI: ref.URI})
	if err != nil || p.Content != "x" {
		t.Fatal(p, err)
	}
	key := scopedID{owner, "s", ref.ID}
	row := blobs.refs[key]
	row.ObjectKey = "other/tenant/key"
	blobs.refs[key] = row
	if _, err = reopened.Read(ctx, owner, "s", ReadRequest{URI: ref.URI}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted a metadata substitution", err)
	}
}
