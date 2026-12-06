package admission

import (
	"errors"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
)

// AdmitHTTP reserves capacity before a caller starts a stream or a side effect.
// A nil lease means that this method sent the typed error response.
func (g *StreamGate) AdmitHTTP(w http.ResponseWriter, owner api.Scope, class StreamClass) *StreamLease {
	lease, err := g.Acquire(owner, class)
	if err != nil {
		WriteStreamError(w, err)
	}
	return lease
}

// WriteStreamError also handles a refused relay in a reverse proxy's error handler.
func WriteStreamError(w http.ResponseWriter, err error) {
	f := fault.Classify(err)
	if errors.Is(err, api.ErrQuotaExceeded) {
		f = fault.Limit(2*time.Second, err)
	}
	fault.WriteHTTP(w, f)
}
