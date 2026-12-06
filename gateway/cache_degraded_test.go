package gateway

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func TestJournalFailureRetainsWorkerIncidentAndCapacityHint(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	for _, f := range []*fault.Fault{fault.New(fault.InternalInvariant, nil).LinkedIncident(id), fault.Limit(7*time.Second, nil)} {
		e := f.Envelope(id)
		fromJournal := journalFailure(e.Code, &e)
		fromRPC := publicFault(*runtimeFailure(fromJournal)).Envelope("")
		if fromRPC.Category != e.Category || fromRPC.RetryAfterSeconds != e.RetryAfterSeconds || (e.Category == fault.InternalInvariant && fromRPC.TraceID != id) {
			t.Fatal(fromRPC)
		}
	}
	forged := fault.New(fault.InternalInvariant, nil).LinkedIncident(id).Envelope("")
	if got := publicFault(journalFailure("quota_exceeded", &forged)); got.Category() != fault.CapacityExhausted {
		t.Fatal("journal metadata changed the committed terminal outcome")
	}
}

func TestFallbackOverloadSurvivesRPCAndRunReceipt(t *testing.T) {
	const code = "cache_fallback_limited"
	for _, err := range []error{store.ErrFallbackLimited, brainFailure{Code: code}, completedRunError(code)} {
		if f := publicFault(err); f.HTTPStatus() != http.StatusTooManyRequests || f.Error() != code {
			t.Fatalf("overload returned %d %q", f.HTTPStatus(), f.Error())
		}
	}
}

// Disconnect just the split fixture, including pooled connections and its
// wake subscription. Other packages may be using the same Valkey instance.
func interruptibleValkey(t *testing.T, addr string) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stop := func() {
		cancel()
		_ = listener.Close()
	}
	t.Cleanup(stop)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(local net.Conn) {
				defer local.Close()
				remote, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", addr)
				if err != nil {
					return
				}
				defer remote.Close()
				unhook := context.AfterFunc(ctx, func() { _ = local.Close(); _ = remote.Close() })
				defer unhook()
				go func() { _, _ = io.Copy(local, remote); _ = local.Close() }()
				_, _ = io.Copy(remote, local)
			}(conn)
		}
	}()
	return listener.Addr().String(), stop
}

func TestSplitPostgresTurnSurvivesValkeyDisconnect(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		addr = os.Getenv("LAMP_TEST_REDIS_ADDR")
	}
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR for cache outage test")
	}
	proxy, disconnect := interruptibleValkey(t, addr)
	t.Setenv("LAMP_TEST_VALKEY_ADDR", proxy)
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	p, err := telemetry.Init(t.Context(), "cache-outage-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	base, token, _ := newSplitAgentFixture(t, "")
	client := splitAgentClient{t, base, token}
	const messages = "/v1/agents/dot-default/messages"
	client.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	first := client.submit(messages, "cache-online", "before restart", "")
	client.verifyTurns(first, "before restart")
	disconnect()
	second := client.submit(messages, "cache-offline", "after restart", first.Session)
	client.verifyTurns(second, "before restart", "after restart")
	out := httptest.NewRecorder()
	telemetry.MetricsHandler().ServeHTTP(out, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(out.Body.String(), `lamp_cache_degraded_total{outcome="fallback"}`) {
		t.Fatal("turn did not observe an authoritative cache fallback")
	}
}
