package guestd

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"

	"strings"
	"sync"
	"testing"
)

func TestBrowserTabClaimAndPurge(t *testing.T) {
	var mu sync.Mutex
	live := map[string]bool{"initial": true}
	allocations := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		target := func(id string) browserTarget {
			return browserTarget{"page", id, "ws://" + r.Host + "/devtools/page/" + id}
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/json/list":
			list := []browserTarget{}
			for id := range live {
				list = append(list, target(id))
			}
			json.NewEncoder(w).Encode(list)
		case r.Method == http.MethodPut && r.URL.RequestURI() == "/json/new?about:blank":
			allocations++
			id := fmt.Sprint(allocations)
			live[id] = true
			json.NewEncoder(w).Encode(target(id))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/json/close/"):
			delete(live, strings.TrimPrefix(r.URL.Path, "/json/close/"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	base, err := browserOrigin(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	var tabs browserTabs
	if _, err := tabs.resolve(t.Context(), base, "", ""); err == nil {
		t.Fatal("empty session acquired a browser tab")
	}
	claim := func(session string) string {
		p, err := tabs.resolve(t.Context(), base, session, "")
		if err != nil {
			t.Error(err)
			return ""
		}
		return p.ID
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if id := claim("ses_A"); id != "1" {
				t.Error("concurrent allocation", id)
			}
		}()
	}
	wg.Wait()
	if claim("ses_B") != "2" {
		t.Fatal("shared target")
	}
	tabs.closeSession(t.Context(), server.URL, "ses_A")
	if claim("ses_A") != "3" || claim("ses_B") != "2" {
		t.Fatal("wrong target closed")
	}
	mu.Lock()
	delete(live, "2")
	mu.Unlock()
	if p, err := tabs.resolve(t.Context(), base, "ses_B", "2"); err != nil || p.ID != "4" {
		t.Fatal("lost page was not replaced")
	}
}
