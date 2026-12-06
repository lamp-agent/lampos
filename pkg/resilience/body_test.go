package resilience

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPublicJSONPreservesToolArgumentsAndRejectsTopLevelControls(t *testing.T) {
	b := `{"tool":{"args":{"traffic_class":"DRILL_SHADOW","user_id":"drill_demo"}},"text":"do not rewrite this"}`
	req := httptest.NewRequest("POST", "/v1/example", strings.NewReader(b))
	if err := CheckPublicJSON(httptest.NewRecorder(), req, 1024); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(req.Body)
	if err != nil || string(got) != b {
		t.Fatal("ordinary JSON payload changed")
	}
	for _, body := range []string{`{"traffic_\u0063lass":"DRILL_SHADOW"}`, `{"app_id":"drill_real"}`, `{"drill_id":null}`} {
		req = httptest.NewRequest("POST", "/v1/example", strings.NewReader(body))
		if err := CheckPublicJSON(httptest.NewRecorder(), req, 1024); !errors.Is(err, ErrChaosOnRealUserForbidden) {
			t.Fatalf("accepted envelope %s", body)
		}
	}
	req = httptest.NewRequest("POST", "/v1/example", strings.NewReader(strings.Repeat("x", 2048)))
	var size *http.MaxBytesError
	if !errors.As(CheckPublicJSON(httptest.NewRecorder(), req, 1024), &size) {
		t.Fatal("oversized request was read")
	}
	first, _ := io.ReadAll(req.Body)
	if len(first) != 2048 {
		t.Fatal("length rejection drained the payload")
	}
}
