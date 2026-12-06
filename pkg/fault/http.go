package fault

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"runtime"
	"sync/atomic"

	"github.com/felixge/httpsnoop"
	"github.com/lamp-agent/lampos/api/faultwire"
)

type requestTraceKey struct{}

func RequestTraceID(ctx context.Context) string {
	if id, ok := ctx.Value(requestTraceKey{}).(string); ok {
		return id
	}
	return faultwire.NewTraceID()
}

// AtGateway preserves the recovery decision when relaying a failed service
// HTTP response. An unavailable peer can be retried under a safe operation ID.
// A peer invariant (for example a corrupt durable receipt) requires repair.
func AtGateway(err error) *Fault {
	f := Classify(Transport(err))
	var peer interface{ UpstreamStatus() int }
	if f == nil || !errors.As(err, &peer) {
		return f
	}
	status := peer.UpstreamStatus()
	if status < 500 || status > 599 || (f.Category() != InternalInvariant && f.Category() != TransientUpstream) {
		return f
	}
	if status == http.StatusGatewayTimeout {
		return f.RelayStatus(http.StatusGatewayTimeout)
	}
	return f.RelayStatus(http.StatusBadGateway)
}

// RelayStatus preserves a failed upstream's category across a gateway hop.
func (f *Fault) RelayStatus(status int) *Fault {
	if f == nil || (status != http.StatusBadGateway && status != http.StatusGatewayTimeout) || (f.Category() != InternalInvariant && f.Category() != TransientUpstream) {
		return f
	}
	relayed := *f
	relayed.rule.status = status
	return &relayed
}

func WriteHTTP(w http.ResponseWriter, f *Fault) {
	faultwire.WriteHTTP(w, f.HTTPStatus(), f.Envelope(""))
}

// Reporter receives authenticated service context, a request diagnostic ID
// and stack frames without panic values, arguments, HTTP headers or request data.
type Reporter func(context.Context, string, []runtime.Frame)

type reporterKey struct{}

type reporters struct {
	incident Reporter
	policy   func(context.Context, string)
}

// ReportInvariant captures the origin of an unexpected error and returns a
// request-specific copy referencing that record. Other categories pass through.
func ReportInvariant(ctx context.Context, f *Fault, id string, report Reporter) *Fault {
	if f == nil || f.Category() != InternalInvariant || f.incidentID != "" || report == nil {
		return f
	}
	if faultwire.CleanTraceID(id) == "" {
		id = RequestTraceID(ctx)
	}
	report(ctx, id, stack())
	return f.LinkedIncident(id)
}

// ReportInRequest records terminal stream faults after headers were committed.
func ReportInRequest(ctx context.Context, f *Fault) *Fault {
	hooks, _ := ctx.Value(reporterKey{}).(reporters)
	id := RequestTraceID(ctx)
	if f != nil && f.Category() == PolicyViolation && hooks.policy != nil {
		hooks.policy(ctx, id)
	}
	return ReportInvariant(ctx, f, id, hooks.incident)
}

// Recover converts a worker or tool goroutine panic to a private incident and
// a typed terminal error. Defer this function directly with a named error return.
func Recover(ctx context.Context, id string, report Reporter, result *error) {
	if recover() == nil {
		return
	}
	*result = ReportInvariant(ctx, New(InternalInvariant, nil), id, report)
}

func stack() []runtime.Frame {
	for size := 32; ; size *= 2 {
		pcs := make([]uintptr, size)
		n := runtime.Callers(2, pcs)
		if n == size {
			continue
		}
		frames := runtime.CallersFrames(pcs[:n])
		var out []runtime.Frame
		for {
			frame, more := frames.Next()
			out = append(out, frame)
			if !more {
				return out
			}
		}
	}
}

// Guard catches handler panics before the HTTP server can log private panic
// values. Once a response has started it aborts the stream at the transport.
func Guard(next http.Handler, activeTrace func(context.Context) string, report Reporter, policy func(context.Context, string)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := ""
		if activeTrace != nil {
			id = faultwire.CleanTraceID(activeTrace(r.Context()))
		}
		if id == "" {
			id = faultwire.NewTraceID()
		}
		ctx := context.WithValue(r.Context(), requestTraceKey{}, id)
		r = r.WithContext(context.WithValue(ctx, reporterKey{}, reporters{report, policy}))
		w.Header().Set(faultwire.TraceHeader, id)
		var committed atomic.Bool
		var hijacked net.Conn
		wrapped := httpsnoop.Wrap(w, httpsnoop.Hooks{
			WriteHeader: func(next httpsnoop.WriteHeaderFunc) httpsnoop.WriteHeaderFunc {
				return func(code int) {
					if code == http.StatusSwitchingProtocols || code >= 200 {
						first := !committed.Swap(true)
						if first && policy != nil && (code == 401 || code == 403) {
							policy(r.Context(), id)
						}
						if first && code == http.StatusInternalServerError && report != nil && faultwire.TraceID(w) == id {
							report(r.Context(), faultwire.TraceID(w), stack())
						}
					}
					next(code)
				}
			},
			Write: func(next httpsnoop.WriteFunc) httpsnoop.WriteFunc {
				return func(p []byte) (int, error) { committed.Store(true); return next(p) }
			},
			ReadFrom: func(next httpsnoop.ReadFromFunc) httpsnoop.ReadFromFunc {
				return func(src io.Reader) (int64, error) { committed.Store(true); return next(src) }
			},
			Flush: func(next httpsnoop.FlushFunc) httpsnoop.FlushFunc { return func() { committed.Store(true); next() } },
			Hijack: func(next httpsnoop.HijackFunc) httpsnoop.HijackFunc {
				return func() (net.Conn, *bufio.ReadWriter, error) {
					conn, buf, err := next()
					if err == nil {
						committed.Store(true)
						hijacked = conn
					}
					return conn, buf, err
				}
			},
		})
		defer func() {
			p := recover()
			if p == nil {
				return
			}
			if p == http.ErrAbortHandler {
				panic(http.ErrAbortHandler)
			}
			if report != nil {
				report(r.Context(), id, stack())
			}
			if committed.Load() || r.Context().Err() != nil {
				if hijacked != nil {
					_ = hijacked.Close()
				}
				panic(http.ErrAbortHandler)
			}
			// Discard handler-specific headers that might refer to a different body or
			// private redirect. Start the diagnostic response with its own metadata.
			for key := range w.Header() {
				w.Header().Del(key)
			}
			w.Header().Set(faultwire.TraceHeader, id)
			WriteHTTP(w, New(InternalInvariant, nil))
		}()
		next.ServeHTTP(wrapped, r)
	})
}
