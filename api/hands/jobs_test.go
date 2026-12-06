package hands

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestBundleScriptFingerprint(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	const expected = "7ff457928d2cfc38a3a9d6e4bfeb1a8463b20ee006854c01196f4354eb296b59"
	if got := BundleScriptFingerprint(digest, "scripts/report.py"); got != expected {
		t.Fatalf("bundle script fingerprint changed: %s", got)
	}
}

func TestAttachOrStartJobSendsOneScopedRequest(t *testing.T) {
	const session = "task"
	script := RunRequest{AgentID: "reporter", AgentVersion: 2, Skill: "report", Path: "scripts/report.py", BundleDigest: "sha256:" + strings.Repeat("a", 64), Lane: WorkerLane, SessionID: session}
	desktop := &DesktopRequest{AgentID: "operator", AgentVersion: 1, Action: "exec", Command: "pwd", SessionID: session}
	for _, tc := range []struct {
		name    string
		status  int
		run     RunRequest
		desktop *DesktopRequest
	}{
		{"running", 200, script, nil},
		{"missing endpoint", 404, script, nil},
		{"method unavailable", 405, RunRequest{}, desktop},
		{"expired lease", 403, RunRequest{}, desktop},
		{"ambiguous result", 503, script, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := StartJobRequest{SessionID: session, OperationID: "same-operation", Run: tc.run, Desktop: tc.desktop}
			var count atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				count.Add(1)
				if r.Method != http.MethodPost || r.URL.Path != "/v1/hands/jobs/attach-or-start" || r.Header.Get(SessionHeader) != session {
					t.Error("wrong job endpoint or session", r.Method, r.URL.Path)
				}
				var got StartJobRequest
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, q) {
					t.Error("request differs from submitted operation", err)
				}
				w.WriteHeader(tc.status)
				if tc.status == http.StatusOK {
					_ = json.NewEncoder(w).Encode(JobReceipt{ID: "job", Status: JobRunning})
				}
			}))
			defer srv.Close()
			owner := api.Scope{TenantID: "t", UserID: "u"}
			client, err := NewSignedClient(srv.URL, func(_ context.Context, o api.Scope, id string, h http.Header) error {
				if o != owner || id != session {
					return api.ErrForbidden
				}
				h.Set(SessionHeader, id)
				return nil
			}, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			job, err := client.AttachOrStartJob(t.Context(), owner, q)
			if tc.status == http.StatusOK {
				if err != nil || job.ID != "job" || job.Status != JobRunning {
					t.Fatal(job, err)
				}
			} else {
				var status StatusError
				if !errors.As(err, &status) || status.Code != tc.status {
					t.Fatalf("wanted HTTP %d, got %v", tc.status, err)
				}
			}
			if count.Load() != 1 {
				t.Fatalf("submitted one operation %d times", count.Load())
			}
		})
	}
}
