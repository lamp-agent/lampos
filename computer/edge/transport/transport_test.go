package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"
)

func testRequest(file string) Request {
	return Request{Owner: api.Scope{TenantID: "tenant", UserID: "user"}, DeviceID: "device", MountID: "mount", RunID: "run", SessionID: "session", AgentID: api.DefaultAgentID, AgentVersion: 1, LeaseEpoch: 1, ToolCallID: file, Operation: edge.Read, Path: file, Passport: "test-proof"}
}

func TestAuthenticatedWSSMultiplexReconnect(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	p, err := telemetry.Init(t.Context(), "edge-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	channels := make(chan *Channel, 3)
	var revoked atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if revoked.Load() || r.Header.Get("X-Test-Device") != "known" {
			w.WriteHeader(403)
			return
		}
		c, err := Accept(w, r)
		if err != nil {
			return
		}
		defer c.Close()
		select {
		case channels <- c:
		case <-ctx.Done():
			return
		}
		select {
		case <-c.Done():
		case <-ctx.Done():
		}
	}))
	defer server.Close()
	var generations atomic.Int32
	auth := func(context.Context) (http.Header, error) {
		generations.Add(1)
		return http.Header{"X-Test-Device": {"known"}}, nil
	}
	active := make(chan string, 40)
	canceled := make(chan struct{}, 1)
	gate := make(chan struct{})
	var interruptedAttempts atomic.Int32
	execute := func(ctx context.Context, r Request) (Response, error) {
		if baggage.FromContext(ctx).Len() != 0 {
			return Response{}, errors.New("device received service baggage")
		}
		if r.Passport != "test-proof" {
			return Response{}, api.ErrForbidden
		}
		active <- r.Path
		if r.Operation == edge.Write {
			if len(r.Content) != edge.MaxWriteBytes || r.Content[len(r.Content)-1] != 42 {
				return Response{}, api.ErrInvalid
			}
			return Response{Checkpoint: &edge.SnapshotCheckpoint{
				ID: "before-write", Kind: "PRE_MUTATION", TargetKind: "CLIENT_EDGE",
				ManifestDigest: strings.Repeat("a", 64), SessionID: r.SessionID, TargetID: r.MountID, RunID: r.RunID,
			}}, nil
		}
		if r.Operation == edge.Exec {
			return Response{Stdout: bytes.Repeat([]byte("x"), edge.MaxExecOutputBytes), Stderr: bytes.Repeat([]byte("y"), edge.MaxExecOutputBytes)}, nil
		}
		if r.Path == "abort" || r.Path == "blocked" && interruptedAttempts.Add(1) == 1 {
			<-ctx.Done()
			canceled <- struct{}{}
			return Response{}, ctx.Err()
		}
		if strings.HasPrefix(r.Path, "file-") {
			select {
			case <-gate:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		}
		if r.Operation == edge.List {
			return Response{Entries: []edge.Entry{{Name: "file"}}}, nil
		}
		return Response{Content: []byte(r.Path)}, nil
	}
	endpoint := "wss" + strings.TrimPrefix(server.URL, "https")
	done := make(chan error, 1)
	go func() { done <- Connect(ctx, endpoint, server.Client(), auth, execute) }()
	awaitChannel := func() *Channel {
		t.Helper()
		select {
		case c := <-channels:
			return c
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil
		}
	}
	awaitActive := func() {
		t.Helper()
		select {
		case <-active:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	c := awaitChannel()
	abortCtx, abort := context.WithCancel(ctx)
	aborted := make(chan error, 1)
	go func() { _, err := c.Call(abortCtx, testRequest("abort")); aborted <- err }()
	awaitActive()
	abort()
	if err := <-aborted; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read: %v", err)
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("canceling a stream did not stop its device work")
	}
	blocked := make(chan error, 1)
	go func() { _, err := c.Call(ctx, testRequest("blocked")); blocked <- err }()
	awaitActive()
	finished := make(chan error, 10)
	metadata, err := baggage.Parse("test=private")
	if err != nil {
		t.Fatal(err)
	}
	parents := make(map[trace.TraceID]trace.SpanID)
	for i := range 10 {
		callCtx, root := telemetry.Start(baggage.ContextWithBaggage(ctx, metadata), "gateway.request")
		parents[root.SpanContext().TraceID()] = root.SpanContext().SpanID()
		go func() {
			defer root.End()
			path := fmt.Sprintf("file-%d", i)
			q := testRequest(path)
			if i%2 == 0 {
				q.Operation = edge.List
			}
			r, err := c.Call(callCtx, q)
			if err == nil && ((q.Operation == edge.List && (len(r.Entries) != 1 || r.Entries[0].Name != "file")) || (q.Operation == edge.Read && string(r.Content) != path)) {
				err = errors.New("response crossed streams")
			}
			finished <- err
		}()
	}
	// All ten handlers must have arrived concurrently; one independent stream
	// stays blocked for the entire test and does not delay their responses.
	for range 10 {
		awaitActive()
	}
	close(gate)
	for range 10 {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
	}
	write := testRequest("large.bin")
	write.Operation = edge.Write
	write.Content = bytes.Repeat([]byte{42}, edge.MaxWriteBytes)
	if result, err := c.Call(ctx, write); err != nil || result.Checkpoint == nil {
		t.Fatalf("full size workspace write: %v", err)
	}
	command := testRequest("command")
	command.Operation, command.Path, command.Argv, command.Cwd, command.ApprovalID = edge.Exec, "", []string{"fixture"}, ".", "approval"
	if result, err := c.Call(ctx, command); err != nil || len(result.Stdout) != edge.MaxExecOutputBytes || len(result.Stderr) != edge.MaxExecOutputBytes {
		t.Fatalf("full size command output: %v", err)
	}
	// Each request on the same socket has an independent originating trace.
	rpcs := make(map[trace.TraceID]trace.SpanID)
	deviceParents := make(map[trace.TraceID]trace.SpanID)
	for _, span := range p.Recorder.Ended() {
		id := span.SpanContext().TraceID()
		if _, ok := parents[id]; !ok {
			continue
		}
		switch span.Name() {
		case "edge.rpc":
			if span.Parent().SpanID() != parents[id] {
				t.Fatal("edge RPC lost the originating parent")
			}
			rpcs[id] = span.SpanContext().SpanID()
		case "edge.workspace":
			if !span.Parent().IsRemote() {
				t.Fatal("edge did not extract a remote parent")
			}
			deviceParents[id] = span.Parent().SpanID()
		}
	}
	for id := range parents {
		if !rpcs[id].IsValid() || deviceParents[id] != rpcs[id] {
			t.Fatal("workspace execution did not follow its own multiplexed request")
		}
	}
	select {
	case err := <-blocked:
		t.Fatal("slow stream unexpectedly completed", err)
	default:
	}
	for _, test := range []struct {
		op, proof string
		want      error
	}{{"unknown", "test-proof", api.ErrInvalid}, {edge.Read, "", api.ErrInvalid}, {edge.Read, "wrong", api.ErrForbidden}} {
		q := testRequest("denied")
		q.Operation, q.Passport = test.op, test.proof
		if _, err := c.Call(ctx, q); !errors.Is(err, test.want) {
			t.Fatalf("operation %q: %v", test.op, err)
		}
	}
	c.Close()
	if err := <-blocked; !errors.Is(err, ErrDisconnected) {
		t.Fatalf("interrupted read: %v", err)
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("remote execution not canceled")
	}
	next := awaitChannel()
	if _, err := c.Call(ctx, testRequest("stale")); !errors.Is(err, ErrDisconnected) {
		t.Fatalf("old generation served a read: %v", err)
	}
	q := testRequest("blocked")
	out, err := next.Call(ctx, q)
	if err != nil || string(out.Content) != q.Path || interruptedAttempts.Load() != 2 || generations.Load() != 2 {
		t.Fatalf("reconnect: %q %v; attempts=%d", out.Content, err, generations.Load())
	}
	revoked.Store(true)
	next.Close()
	select {
	case err := <-done:
		if !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("permanently denied device retried")
	}
}

func TestWireLimitsAndCleartext(t *testing.T) {
	var frame bytes.Buffer
	err := writeFrame(&frame, map[string]string{"operation": "read", "address": "outside"}, requestLimit)
	if err != nil {
		t.Fatal(err)
	}
	var req Request
	if err := readFrame(&frame, &req, requestLimit); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted unrecognized field", err)
	}
	if err := readFrame(bytes.NewReader([]byte{0x7f, 0xff, 0xff, 0xff}), &req, requestLimit); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted oversized frame", err)
	}
	if err := Connect(t.Context(), "ws://example.org/edge", nil, func(context.Context) (http.Header, error) {
		t.Fatal("sent a proof over unsecured remote connection")
		return nil, nil
	}, func(context.Context, Request) (Response, error) { return Response{}, nil }); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
}
