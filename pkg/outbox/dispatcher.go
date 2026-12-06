// Package outbox delivers committed business events. A successful HTTP
// response acknowledges one attempt; recipients deduplicate by event ID.
package outbox

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
)

type Claim struct {
	wire.Event
	Endpoint string
	Attempt  int
	deferred int // Prior claims returned before opening an outbound connection.
}

type Outcome struct {
	State string
	Delay time.Duration
	Code  string
}

const (
	Pending    = "PENDING"
	Delivered  = "DELIVERED"
	DeadLetter = "DEAD_LETTER"
)

// Each claim is leased for at least the entire HTTP timeout. Finish compares
// the attempt fence; an old worker cannot acknowledge a replacement's claim.
type Store interface {
	DrillWebhookSink
	Claim(context.Context, int, time.Duration, int) ([]Claim, error)
	Finish(context.Context, Claim, Outcome) error
}
type Destination func(context.Context, string) (url string, key []byte, enabled bool, err error)

type Config struct {
	MaxAttempts                                       int
	Concurrency                                       int
	PollInterval, Timeout, InitialBackoff, MaxBackoff time.Duration
}

type OutboxDispatcher struct {
	store      Store
	resolve    Destination
	client     *http.Client
	pushClient SafeHTTPClient
	cfg        Config
	logger     *slog.Logger
}

func New(s Store, resolve Destination, client *http.Client, cfg Config, logger *slog.Logger) (*OutboxDispatcher, error) {
	if s == nil || resolve == nil {
		return nil, errors.New("outbox requires storage and an application registry")
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 8
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 8
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.InitialBackoff == 0 {
		cfg.InitialBackoff = time.Second
	}
	if cfg.MaxBackoff == 0 {
		cfg.MaxBackoff = time.Hour
	}
	if cfg.MaxAttempts < 1 || cfg.MaxAttempts > 100 || cfg.Concurrency < 1 || cfg.Concurrency > 128 || cfg.PollInterval <= 0 || cfg.Timeout <= 0 || cfg.Timeout > time.Minute || cfg.InitialBackoff <= 0 || cfg.MaxBackoff < cfg.InitialBackoff || cfg.MaxBackoff > 24*time.Hour {
		return nil, errors.New("invalid outbox dispatch settings")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if client == nil {
		client = http.DefaultClient
	}
	c := *client
	c.Jar = nil
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &OutboxDispatcher{store: s, resolve: resolve, client: &c, cfg: cfg, logger: logger}, nil
}

func (d *OutboxDispatcher) retry(attempt int, code string) Outcome {
	if attempt >= d.cfg.MaxAttempts {
		return Outcome{State: DeadLetter, Code: code}
	}
	bound := d.cfg.InitialBackoff
	for i := 1; i < attempt && bound < d.cfg.MaxBackoff; i++ {
		bound = min(d.cfg.MaxBackoff, 2*bound)
	}
	return Outcome{State: Pending, Code: code, Delay: bound/2 + time.Duration(rand.Int64N(int64(bound-bound/2)))}
}

// DrillWebhookSink records the canonical event and acknowledges its current
// attempt atomically in the same store. Its implementations use local storage.
type DrillWebhookSink interface {
	CaptureDrillWebhook(context.Context, Claim) error
}

func canInspectDrill(ctx context.Context, drillID string) bool {
	scope, scoped := traffic.FromContext(ctx)
	return traffic.ValidSyntheticID(drillID) && (!scoped || scope.Class == traffic.DrillShadow && scope.DrillID == drillID)
}

func (d *OutboxDispatcher) dispatch(ctx context.Context, c Claim) error {
	if scope, ok := traffic.FromContext(ctx); ok && scope.Class == traffic.DrillShadow &&
		(c.TrafficClass != traffic.DrillShadow || c.DrillID != scope.DrillID) {
		return traffic.ErrChaosOnRealUserForbidden
	}
	switch c.TrafficClass {
	case traffic.Live:
		if c.DrillID == "" && !traffic.Reserved(c.AppID) {
			outcome := d.deliverLive(ctx, c)
			if err := ctx.Err(); err != nil {
				return err
			}
			return d.store.Finish(ctx, c, outcome)
		}
	case traffic.DrillShadow:
		if traffic.ValidSyntheticID(c.DrillID) && (c.AppID == c.DrillID || c.PushID != "" && c.AppID == "") {
			return d.store.CaptureDrillWebhook(ctx, c)
		}
	}
	return d.store.Finish(ctx, c, Outcome{State: DeadLetter, Code: "invalid_traffic_compartment"})
}

func (d *OutboxDispatcher) deliverLive(ctx context.Context, c Claim) (result Outcome) {
	if defcon.Current() >= defcon.SafeReadonly {
		return Outcome{State: Pending, Code: "maintenance_mode"}
	}
	ctx = telemetry.Restore(ctx, c.TraceParent, c.TraceState)
	if telemetry.Enabled() {
		traced, span := telemetry.Start(ctx, "outbox.deliver",
			telemetry.App(c.AppID), telemetry.Agent(c.AgentID), telemetry.Session(c.SessionID), telemetry.Run(c.RunID),
			attribute.Int("lamp.outbox.attempt", c.Attempt))
		ctx = traced
		defer func() {
			telemetry.RecordOutbox(traced, result.State)
			span.SetAttributes(attribute.String("lamp.outbox.status", result.State))
			var failure error
			if result.Code != "" {
				span.SetAttributes(attribute.String("lamp.outbox.error_code", result.Code))
				failure = errors.New(result.Code)
			}
			telemetry.End(span, failure)
		}()
	}
	ctx, cancel := context.WithTimeout(ctx, d.cfg.Timeout)
	defer cancel()
	resolve := func() (string, []byte, bool, error) { return d.resolve(ctx, c.AppID) }
	do := d.client.Do
	if c.PushID != "" {
		p, ok := d.store.(interface {
			resolvePush(context.Context, Claim) (string, []byte, bool, error)
		})
		if !ok || c.Endpoint != "" {
			return Outcome{State: DeadLetter, Code: "invalid_subscription"}
		}
		resolve = func() (string, []byte, bool, error) { return p.resolvePush(ctx, c) }
		do = d.pushClient.Do
	}
	endpoint, key, enabled, err := resolve()
	if err != nil {
		return d.retry(c.Attempt-c.deferred, "registry_unavailable")
	}
	if !enabled || endpoint == "" || c.PushID == "" && endpoint != c.Endpoint || len(key) == 0 {
		return Outcome{State: DeadLetter, Code: "destination_changed"}
	}
	if !wire.ValidEndpoint(endpoint) {
		return Outcome{State: DeadLetter, Code: "invalid_destination"}
	}
	var body []byte
	if c.PushID != "" {
		// A2A peers receive the scoped Task status. Application webhooks
		// retain their original envelope and separate signing secret.
		body, err = json.Marshal(c.Payload)
	} else {
		body, err = json.Marshal(c.Event)
	}
	if err != nil {
		return Outcome{State: DeadLetter, Code: "invalid_event"}
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	req, err := http.NewRequestWithContext(telemetry.WithoutBaggage(ctx), http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return Outcome{State: DeadLetter, Code: "invalid_destination"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	req.Header.Set("X-Lamp-Event-ID", c.ID)
	telemetry.InjectTrace(ctx, req.Header)
	if defcon.Current() >= defcon.SafeReadonly {
		return Outcome{State: Pending, Code: "maintenance_mode"}
	}
	resp, err := do(req)
	if err != nil {
		if c.PushID != "" && (errors.Is(err, api.ErrInvalid) || errors.Is(err, api.ErrForbidden)) {
			return Outcome{State: DeadLetter, Code: "invalid_destination"}
		}
		return d.retry(c.Attempt-c.deferred, "transport_error")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return d.retry(c.Attempt-c.deferred, "webhook_rejected")
	}
	return Outcome{State: Delivered}
}

// Once performs a bounded, concurrently delivered batch. No database locks
// are held while contacting the registered endpoint.
func (d *OutboxDispatcher) Once(ctx context.Context) (int, error) {
	rows, err := d.store.Claim(ctx, d.cfg.Concurrency, d.cfg.Timeout*2+5*time.Second, d.cfg.MaxAttempts)
	if err != nil {
		return 0, err
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(rows))
	for _, r := range rows {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := d.dispatch(ctx, r); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	return len(rows), <-errs
}

func (d *OutboxDispatcher) Run(ctx context.Context) {
	t := time.NewTimer(0)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n, err := d.Once(ctx)
		delay := d.cfg.PollInterval
		if err == nil && n == d.cfg.Concurrency {
			delay = 0
		}
		if err != nil && ctx.Err() == nil {
			d.logger.Warn("outbox operation failed")
		}
		t.Reset(delay)
	}
}
