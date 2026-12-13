package gateway

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/harness/store"
)

func TestSessionWriteCapacityResponse(t *testing.T) {
	err := fmt.Errorf("private detail: %w", store.ErrSessionWriteCapacity)
	for _, cause := range []error{err, runtimeFailure(err)} {
		if !errors.Is(cause, store.ErrSessionWriteCapacity) {
			t.Fatal("runtime lost capacity error")
		}
		w := httptest.NewRecorder()
		fail(w, cause)
		if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" ||
			!strings.Contains(w.Body.String(), `"code":"session_write_limited"`) || strings.Contains(w.Body.String(), "private detail") {
			t.Fatalf("unexpected response: %d %v %s", w.Code, w.Header(), w.Body.String())
		}
	}
}
