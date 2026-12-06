package scheduler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestMediaPollUsesOnlySchedulerIdentityAndPinnedRuntime(t *testing.T) {
	signers, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	var polls int
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/lamp/runtime/v1/PollMedia" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if _, err := signers[identity.Runtime].VerifyWorkload(token, identity.Scheduler); err != nil {
			w.WriteHeader(401)
			return
		}
		polls++
		_ = json.NewEncoder(w).Encode(map[string]bool{"claimed": true})
	}))
	defer host.Close()
	for _, role := range []string{identity.Gateway, identity.Runtime, identity.Scheduler} {
		poll, err := mediaRuntimePoll(host.URL, signers[role])
		if err != nil {
			t.Fatal(err)
		}
		claimed, err := poll(context.Background())
		if role == identity.Scheduler {
			if err != nil || !claimed {
				t.Fatal("standalone scheduler failed", err)
			}
		} else if err == nil || claimed {
			t.Fatalf("%s permitted", role)
		}
	}
	if polls != 1 {
		t.Fatalf("received %d authenticated polls", polls)
	}
	redirect := httptest.NewServer(http.RedirectHandler(host.URL, 307))
	defer redirect.Close()
	poll, err := mediaRuntimePoll(redirect.URL, signers[identity.Scheduler])
	if err != nil {
		t.Fatal(err)
	}
	if _, err = poll(context.Background()); err == nil || polls != 1 {
		t.Fatal("followed service credential redirect")
	}
}
