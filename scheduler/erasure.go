package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/compliance"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/redis/go-redis/v9"
)

// Each scheduler replica owns one bounded lane. Never hold up cron admissions,
// outbox delivery or media polling while waiting for an erasure target.
type erasureWorker struct {
	processOne func(context.Context) (bool, error)
	appDB      *sql.DB // optional separate BFF pool; the primary is borrowed
	transport  *http.Transport
}

func (w *erasureWorker) close() error {
	if w == nil {
		return nil
	}
	if w.transport != nil {
		w.transport.CloseIdleConnections()
	}
	if w.appDB != nil {
		return w.appDB.Close()
	}
	return nil
}

func (w *erasureWorker) run(ctx context.Context, interval time.Duration, batch int, log *slog.Logger) {
	for ctx.Err() == nil {
		for range batch {
			if ctx.Err() != nil {
				return
			}
			// ProcessOne bounds each phase by its durable claim deadline.
			found, err := w.processOne(ctx)
			if err != nil && ctx.Err() == nil {
				// Upstream errors can include a DSN, user identifier or S3 key.
				kind := "erasure_step"
				switch {
				case errors.Is(err, compliance.ErrBindingMissing):
					kind = "erasure_binding_missing"
				case errors.Is(err, compliance.ErrBindingMismatch):
					kind = "erasure_binding_mismatch"
				}
				log.Warn("erasure step unavailable", "error_type", kind)
			}
			if !found || err != nil {
				break
			}
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// A single URL mirrors hands.url. Multiple controllers must carry the exact
// hands.hosts IDs used by the runtime, rather than depend on config order.
func erasureOrigins(raw string) (map[string]string, error) {
	if raw == "disabled" {
		return nil, nil
	}
	seen := make(map[string]bool)
	origins := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		id, endpoint, named := strings.Cut(part, "=")
		if named {
			if strings.TrimSpace(id) != id || id == "" || strings.ContainsAny(id, "/?#") {
				return nil, errors.New("invalid erasure computer host ID")
			}
			part = endpoint
		} else if strings.Contains(raw, ",") {
			return nil, errors.New("multiple erasure computers require host_id=origin entries")
		} else {
			id = ""
		}
		u, err := url.Parse(part)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Opaque != "" ||
			(u.Scheme != "http" && u.Scheme != "https") || u.RawQuery != "" || u.ForceQuery ||
			strings.Contains(part, "#") || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
			return nil, errors.New("set LAMP_ERASURE_COMPUTER_URLS to computerd origins or explicitly disabled")
		}
		origin := u.Scheme + "://" + strings.ToLower(u.Host)
		if seen[origin] || origins[id] != "" {
			return nil, errors.New("duplicate erasure computer origin or host ID")
		}
		seen[origin] = true
		origins[id] = origin
	}
	return origins, nil
}

func eraseComputers(ctx context.Context, db *sql.DB, auth *identity.Authority, client *http.Client, origins map[string]string, owner api.Scope, operationID string) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if !hands.ValidMaintenanceID(operationID) {
		return api.ErrInvalid
	}
	compartment, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID)
	if err != nil {
		return err
	}
	if compartment.Class == traffic.DrillShadow {
		var absent bool
		err := db.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT FROM computer_cluster_sandboxes WHERE owner_tenant=$1 AND owner_user=$2)
			AND NOT EXISTS(SELECT FROM computer_pool_slots WHERE owner_tenant=$1 AND owner_user=$2)`, owner.TenantID, owner.UserID).Scan(&absent)
		if err != nil || !absent {
			return errors.New("cannot confirm absence of shadow workspace on shared computer hosts")
		}
		return nil
	}
	if len(origins) == 0 {
		// Explicit no-computer mode must never turn a live workspace into
		// a successful no-op just because the host list was misconfigured.
		var absent bool
		if err := db.QueryRowContext(ctx, `SELECT NOT EXISTS (
			SELECT FROM computer_cluster_sandboxes WHERE owner_tenant=$1 AND owner_user=$2
		) AND NOT EXISTS (SELECT FROM computer_nodes)`, owner.TenantID, owner.UserID).Scan(&absent); err != nil || !absent {
			return errors.New("cannot confirm absence of computer deployment")
		}
		return nil
	}
	origin := origins[""]
	if origin == "" {
		home, err := hands.HomeHost(owner, slices.Collect(maps.Keys(origins)))
		if err != nil {
			return err
		}
		origin = origins[home]
	}
	workload, err := auth.MintWorkload(identity.Computerd)
	if err != nil {
		return err
	}
	return hands.EraseOwner(ctx, client, origin, workload, owner, operationID)
}

func requireNoBFF(ctx context.Context, primary *sql.DB) error {
	var absent bool
	if err := primary.QueryRowContext(ctx, `SELECT to_regnamespace('lamp_app') IS NULL`).Scan(&absent); err != nil || !absent {
		return errors.New("cannot confirm absence of BFF projections on primary")
	}
	return nil
}

// Never infer a missing BFF from an empty DSN. An explicit deployment mode
// selects the SQL contract, and a disappearing contract blocks completion.
func (w *erasureWorker) bindViews(ctx context.Context, primary *sql.DB, mode, dsn string) (func(context.Context, api.Scope) error, error) {
	db := primary
	switch mode {
	case "none":
		if dsn != "" {
			return nil, errors.New("LAMP_ERASURE_BFF=none conflicts with LAMP_APP_POSTGRES_DSN")
		}
		if err := requireNoBFF(ctx, primary); err != nil {
			return nil, err
		}
		return func(ctx context.Context, _ api.Scope) error { return requireNoBFF(ctx, primary) }, nil
	case "primary":
		// The scheduler and BFF use the same writable primary.
		if dsn != "" && dsn != os.Getenv("LAMP_POSTGRES_DSN") {
			return nil, errors.New("LAMP_ERASURE_BFF=primary conflicts with LAMP_APP_POSTGRES_DSN")
		}
	case "separate":
		if strings.TrimSpace(dsn) == "" {
			return nil, errors.New("separate erasure BFF requires LAMP_APP_POSTGRES_DSN")
		}
		var err error
		w.appDB, err = pgpool.Open(ctx, dsn, 4, os.Getenv)
		if err != nil {
			return nil, errors.New("invalid erasure BFF PostgreSQL configuration")
		}
		db = w.appDB
	default:
		return nil, errors.New("set LAMP_ERASURE_BFF to none, primary or separate")
	}
	var ready bool
	if err := db.QueryRowContext(ctx, `SELECT to_regprocedure('lamp_app.erase_owner(text)') IS NOT NULL`).Scan(&ready); err != nil || !ready {
		return nil, errors.New("configured BFF database must provide lamp_app.erase_owner")
	}
	return func(ctx context.Context, owner api.Scope) error { return compliance.EraseViews(ctx, db, owner) }, nil
}

func openErasure(ctx context.Context, db *sql.DB, cache *redis.Client) (*erasureWorker, error) {
	switch os.Getenv("LAMP_ERASURE_ENABLED") {
	case "", "false":
		return nil, nil
	case "true":
	default:
		return nil, errors.New("LAMP_ERASURE_ENABLED must be true or false")
	}
	if db == nil || cache == nil {
		return nil, errors.New("erasure requires PostgreSQL and Valkey")
	}
	drillTTL := 24 * time.Hour
	if value := os.Getenv("LAMP_DRILL_RETENTION_TTL"); value != "" {
		var err error
		drillTTL, err = time.ParseDuration(value)
		if err != nil || drillTTL < time.Millisecond {
			return nil, errors.New("LAMP_DRILL_RETENTION_TTL must be at least 1ms")
		}
	}
	origins, err := erasureOrigins(os.Getenv("LAMP_ERASURE_COMPUTER_URLS"))
	if err != nil {
		return nil, err
	}
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("unsupported default HTTP transport for erasure")
	}
	w := &erasureWorker{transport: base.Clone()}
	success := false
	defer func() {
		if !success {
			_ = w.close()
		}
	}()
	objectConfig := s3.Config{
		Endpoint: os.Getenv("LAMP_S3_ENDPOINT"), Region: os.Getenv("LAMP_S3_REGION"), Bucket: os.Getenv("LAMP_S3_BUCKET"),
		AccessKey: os.Getenv("LAMP_S3_ACCESS_KEY"), SecretKey: os.Getenv("LAMP_S3_SECRET_KEY"), SessionToken: os.Getenv("LAMP_S3_SESSION_TOKEN"),
		HTTPClient: &http.Client{Transport: w.transport, Timeout: 30 * time.Second},
	}
	objects, err := s3.New(objectConfig)
	if err != nil {
		return nil, errors.New("erasure requires a valid LAMP_S3_ENDPOINT, bucket and credentials")
	}
	binding, err := compliance.NewStorageBinding(objectConfig, cache.Options())
	if err != nil {
		return nil, err
	}
	auth, err := identity.LoadAuthority(identity.Scheduler)
	if err != nil {
		return nil, errors.New("erasure requires scheduler signing authority")
	}
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var ready bool
	if err := db.QueryRowContext(probe, `SELECT to_regclass('erasure_jobs') IS NOT NULL`).Scan(&ready); err != nil || !ready {
		return nil, errors.New("erasure requires the erasure_jobs migration")
	}
	views, err := w.bindViews(probe, db, os.Getenv("LAMP_ERASURE_BFF"), os.Getenv("LAMP_APP_POSTGRES_DSN"))
	if err != nil {
		return nil, err
	}
	handsClient := &http.Client{Transport: telemetry.Transport(w.transport), Timeout: 60 * time.Second}
	coordinator := &compliance.ErasureCoordinator{
		DB: db, Signer: auth, OnCompleted: telemetry.AuditErasure,
		Destroy: func(ctx context.Context, owner api.Scope, id string) error {
			return eraseComputers(ctx, db, auth, handsClient, origins, owner, id)
		},
		Objects: func(ctx context.Context, owner api.Scope) error {
			return compliance.EraseObjects(ctx, db, objects, owner)
		},
		Cache: func(ctx context.Context, owner api.Scope) error { return compliance.EraseCache(ctx, db, cache, owner) },
		Views: views,
	}
	w.processOne = func(ctx context.Context) (bool, error) {
		// Never bootstrap the binding from scheduler settings. A runtime may
		// register it later. Recheck on each claim, including receipt signing.
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := binding.Verify(probe, db)
		cancel()
		if err != nil {
			return false, err
		}
		admitCtx, done := context.WithTimeout(ctx, 5*time.Second)
		admitted, admitErr := compliance.AdmitExpiredDrillOwner(admitCtx, db, drillTTL)
		done()
		processed, processErr := coordinator.ProcessOne(ctx)
		return admitted || processed, errors.Join(admitErr, processErr)
	}
	success = true
	return w, nil
}
