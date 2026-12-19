package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/providers"
)

func TestDrillObjectQuarantine(t *testing.T) {
	var calls atomic.Int32
	owner := api.Scope{TenantID: "app.drill_storage", UserID: "drill_alice"}
	live := api.Scope{TenantID: "consumer", UserID: "alice"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "PUT" || !strings.HasPrefix(r.URL.Path, "/media/"+ownerkeys.Media(owner)) || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256") {
			t.Errorf("unexpected S3 operation %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(200)
	}))
	defer srv.Close()
	obj, err := s3.New(s3.Config{Endpoint: srv.URL, Bucket: "media", AccessKey: "test", SecretKey: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	host := service{objects: obj, config: Config{Objects: ObjectConfig{Bucket: "media"}}}
	var src bytes.Buffer
	if err := png.Encode(&src, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	verified, err := inspectAttachment(&src)
	if err != nil {
		t.Fatal(err)
	}
	comp, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), comp)
	if err != nil {
		t.Fatal(err)
	}
	ref, id, err := host.saveMedia(ctx, owner, verified)
	if err != nil || id == "" || !strings.HasPrefix(ref.URI, "s3://media/quarantine-drill/drill_storage/") {
		t.Fatal(ref, id, err)
	}
	if _, _, err = host.saveMedia(ctx, live, verified); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if _, _, err = host.readMedia(ctx, live, id); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if _, err = host.resolveMedia(ctx, owner, api.Attachment{URI: "s3://media/" + ownerkeys.Media(live) + id}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	host.shadowOnly = true
	if _, _, err = host.readMedia(ctx, owner, id); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("unexpected S3 access count: %d", calls.Load())
	}
}

func TestDrillSandboxPublicIsolation(t *testing.T) {
	f := newDrillIngressFixture(t, time.Minute)
	owner := api.Scope{TenantID: "drill_sandbox", UserID: "drill_one"}
	_, headers := f.credentials(t, owner)
	status, b, err := f.call("POST", "/v1/me/bootstrap", "{}", headers)
	var boot struct {
		Primary sessionInfo `json:"primary_session"`
	}
	if status != 200 || err != nil || json.Unmarshal([]byte(b), &boot) != nil || boot.Primary.ID == "" {
		t.Fatal(status, b, err)
	}
	path := agentAPIPrefix + "/sessions/" + boot.Primary.ID + "/drill-sandbox/jobs"
	call := func(body string, h http.Header) (int, string) {
		t.Helper()
		status, out, err := f.call("POST", path, body, h)
		if err != nil {
			t.Fatal(err)
		}
		return status, out
	}
	const read = `{"operations":[{"op":"read","file":"file.txt"}]}`
	if n, out := call(`{"operations":[{"op":"write","file":"file.txt","text":"fixture"},{"op":"list"},{"op":"read","file":"file.txt"}]}`, headers); n != 200 || !strings.Contains(out, `"text":"fixture"`) || !strings.Contains(out, `"files":["file.txt"]`) {
		t.Fatal(n, out)
	}
	if n, out := call(read, headers); n != 404 {
		t.Fatal("workspace leaked between jobs", n, out)
	}
	for _, bad := range []string{`{"operations":[{"op":"read","file":"../live"}]}`, `{"operations":[{"op":"exec","text":"pwd"}]}`, `{"operations":[]}`} {
		if n, out := call(bad, headers); n != 400 && n != 422 {
			t.Fatal(n, out)
		}
	}
	_, other := f.credentials(t, api.Scope{TenantID: "drill_other", UserID: owner.UserID})
	if n, out := call(read, other); n != 403 && n != 404 {
		t.Fatal("foreign drill session opened", n, out)
	}
	_, live := f.credentials(t, api.Scope{TenantID: "consumer", UserID: "alice"})
	if n, out := call(read, live); n != 403 && n != 404 {
		t.Fatal("live session used drill worker", n, out)
	}
	_, crash := f.credentials(t, owner, "sandbox.wake_fail")
	if n, out := call(read, crash); n != 503 {
		t.Fatal("sandbox fault not applied before read", n, out)
	}
}

func TestDrillPrewarmAndWebCannotReachLiveAdapters(t *testing.T) {
	owner := api.Scope{TenantID: "drill_prewarm", UserID: "drill_owner"}
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	var s service
	var web *connectors.WebTools
	for _, target := range []api.Scope{owner, {TenantID: "live", UserID: "user"}} {
		q := prewarmRequest{Owner: target, SessionID: "session"}
		if err := s.forwardPrewarm(ctx, q); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if err := s.localPrewarm(ctx, q); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if _, err := web.Invoke(ctx, target, providers.ToolCall{Name: "web_search"}); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
	}
}
