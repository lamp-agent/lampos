package transport

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/hashicorp/yamux"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Connect runs on the device. authenticate obtains a fresh one-use challenge
// proof on each attempt; execute must verify the gateway passport for every
// individual request against the mounted workspace and signed scope.
func Connect(ctx context.Context, endpoint string, client *http.Client, authenticate func(context.Context) (http.Header, error), execute func(context.Context, Request) (Response, error)) error {
	return ConnectWithPreview(ctx, endpoint, client, authenticate, execute, nil)
}

// ConnectWithPreview also accepts separately signed preview streams. A nil
// callback leaves the device in its default mode with no accessible ports.
func ConnectWithPreview(ctx context.Context, endpoint string, client *http.Client, authenticate func(context.Context) (http.Header, error), execute func(context.Context, Request) (Response, error), preview PreviewDialer) error {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || authenticate == nil || execute == nil {
		return api.ErrInvalid
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	if u.Scheme != "wss" && !(u.Scheme == "ws" && (strings.EqualFold(u.Hostname(), "localhost") || ip.IsLoopback())) {
		return api.ErrInvalid
	}
	if client == nil {
		client = http.DefaultClient
	}
	// A redirect must never carry a device proof to a different endpoint.
	httpClient := *client
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	httpClient.Jar = nil
	delay := 250 * time.Millisecond
	for ctx.Err() == nil {
		t0 := time.Now()
		err := connectOnce(ctx, endpoint, &httpClient, authenticate, execute, preview)
		if errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) {
			return err
		}
		if time.Since(t0) >= time.Minute {
			delay = 250 * time.Millisecond
		}
		timer := time.NewTimer(delay + time.Duration(rand.Int64N(int64(delay/2))))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, 10*time.Second)
	}
	return ctx.Err()
}

func connectOnce(ctx context.Context, endpoint string, client *http.Client, authenticate func(context.Context) (http.Header, error), execute func(context.Context, Request) (Response, error), preview PreviewDialer) error {
	dialCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	headers, err := authenticate(dialCtx)
	if err != nil {
		return err
	}
	ws, res, err := websocket.Dial(dialCtx, endpoint, &websocket.DialOptions{HTTPClient: client, HTTPHeader: headers, Subprotocols: []string{protocol}})
	if err != nil {
		if res != nil {
			switch {
			case res.StatusCode == 401 || res.StatusCode == 403 || res.StatusCode == 410:
				return api.ErrForbidden
			case res.StatusCode == 408 || res.StatusCode == 425 || res.StatusCode == 429:
			case res.StatusCode >= 300 && res.StatusCode < 500:
				return api.ErrInvalid
			}
		}
		return ErrDisconnected
	}
	defer ws.CloseNow()
	cancel() // handshake timeout must not limit the lifetime of the device
	if ws.Subprotocol() != protocol {
		return api.ErrInvalid
	}
	generation := res.Header.Get(GenerationHeader)
	nc := websocket.NetConn(ctx, ws, websocket.MessageBinary)
	ws.SetReadLimit(requestLimit)
	mux, err := yamux.Server(nc, muxConfig())
	if err != nil {
		return err
	}
	live, end := context.WithCancel(ctx)
	stop := context.AfterFunc(live, func() { ws.CloseNow() })
	slots := make(chan struct{}, maxStreams)
	var workers sync.WaitGroup
	defer func() {
		stop()
		end()
		ws.CloseNow()
		mux.Close()
		workers.Wait()
	}()
	for {
		select {
		case slots <- struct{}{}:
		case <-live.Done():
			return live.Err()
		case <-mux.CloseChan():
			return ErrDisconnected
		}
		stream, err := mux.AcceptStreamWithContext(live)
		if err != nil {
			return ErrDisconnected
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer func() { <-slots }()
			serveStream(live, stream, execute, preview, generation)
		}()
	}
}

func serveStream(parent context.Context, s *yamux.Stream, execute func(context.Context, Request) (Response, error), preview PreviewDialer, generation string) {
	defer s.Close()
	s.SetDeadline(time.Now().Add(streamTimeout))
	var q streamRequest
	if err := readFrame(s, &q, requestLimit); err != nil {
		_ = writeFrame(s, reply{Code: "invalid"}, responseLimit)
		return
	}
	if q.Preview != nil {
		if generation == "" || q.Preview.Generation != generation {
			_ = writeFrame(s, reply{Code: "forbidden"}, 1024)
			return
		}
		servePreview(parent, s, *q.Preview, preview)
		return
	}
	if !validRequest(q.Request) {
		_ = writeFrame(s, reply{Code: "invalid"}, responseLimit)
		return
	}
	ctx, cancel := context.WithTimeout(parent, operationTimeout(q.Request))
	defer cancel()
	deadline, _ := ctx.Deadline()
	s.SetDeadline(deadline)
	// After the one request frame a caller sends nothing. A FIN, extra data
	// or connection loss cancels in-progress local reads independently.
	observed := make(chan struct{})
	go func() {
		var b [1]byte
		s.Read(b[:])
		cancel()
		close(observed)
	}()
	defer func() {
		s.SetReadDeadline(time.Now())
		<-observed
	}()
	ctx = telemetry.Restore(ctx, q.TraceParent, q.TraceState)
	ctx, span := telemetry.Start(ctx, "edge.workspace")
	result, err := execute(ctx, q.Request)
	if err == nil {
		err = result.Validate(q.Operation)
	}
	telemetry.End(span, err)
	if err != nil {
		_ = writeFrame(s, reply{Code: encodeError(err)}, responseLimit)
		return
	}
	if ctx.Err() == nil {
		_ = writeFrame(s, reply{Result: &result}, responseLimit)
	}
}
