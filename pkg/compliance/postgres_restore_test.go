package compliance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

// TestPostgresRestoreFence is the offline step of deploy/tests/postgres_restore.py.
// Use only the generated target database and fixed synthetic owner. No server,
// signing material or operator-facing erasure endpoint is needed for replay.
func TestPostgresRestoreFence(t *testing.T) {
	if os.Getenv("LAMP_RESTORE_FIXTURE") != "1" {
		t.Skip("run through deploy/tests/postgres_restore.py")
	}
	var input struct {
		DSN, System, Job, Digest, Receipt string
		Completed                         int64
		VerifyOnly                        bool
	}
	dec := json.NewDecoder(io.LimitReader(os.Stdin, 32<<10))
	dec.DisallowUnknownFields()
	if dec.Decode(&input) != nil || dec.Decode(new(any)) != io.EOF {
		t.Fatal("expected one drill manifest")
	}
	u, err := url.Parse(input.DSN)
	if err != nil || u.Scheme != "postgres" || u.Hostname() != "127.0.0.1" || u.Port() == "" ||
		u.User.Username() != "lamp_test" || u.RawQuery != "sslmode=disable" ||
		!regexp.MustCompile(`^/lamp_restore_[0-9a-f]{24}$`).MatchString(u.Path) {
		t.Fatal("expected the restore fixture database")
	}
	owner := api.Scope{TenantID: "restore-team", UserID: "erase-after-backup"}
	tenant := sha256.Sum256([]byte(owner.TenantID))
	digest := sha256.Sum256(append(tenant[:], owner.UserID...))
	verifier, err := identity.LoadWorkloadVerifier(identity.Scheduler)
	if err != nil {
		t.Fatal("load fixture JWKS")
	}
	// The receipt attests job and time. The mapping from job to digest is
	// trusted separately, from the isolated primary's authoritative export.
	proof, err := verifier.VerifyErasureReceipt(input.Receipt)
	if err != nil || proof.JobID != input.Job || proof.CompletedAt.Unix() != input.Completed ||
		input.Digest != hex.EncodeToString(digest[:]) {
		t.Fatal("invalid drill evidence")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, err := pgpool.Open(ctx, input.DSN, 1, os.Getenv)
	if err != nil {
		t.Fatal("open restore database")
	}
	defer db.Close()
	var system string
	if db.QueryRowContext(ctx, `SELECT system_identifier::text FROM pg_control_system()`).Scan(&system) != nil ||
		system != input.System {
		t.Fatal("target primary mismatch")
	}
	if input.VerifyOnly {
		result, err := Lookup(ctx, db, owner)
		if err != nil || result.Phase != "COMPLETED" || result.JobID != input.Job || result.Receipt != input.Receipt {
			t.Fatal("recovered receipt mismatch")
		}
	} else {
		first, err := Request(ctx, db, owner)
		if err != nil || first.JobID == input.Job || first.Phase != "SANDBOX" {
			t.Fatal("admit offline replay")
		}
		retry, err := Request(ctx, db, owner)
		if err != nil || retry != first {
			t.Fatal("replay was not idempotent")
		}
	}
	if !errors.Is(CheckAccess(ctx, db, owner), api.ErrForbidden) {
		t.Fatal("erasure access fence missing")
	}
	var valid bool
	if err = db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM users WHERE tenant_id=$1 AND subject=$2) = CASE WHEN $4 THEN 0 ELSE 1 END AND
		NOT EXISTS (SELECT FROM users WHERE tenant_id=$1 AND subject=$2 AND NOT erasing) AND
		EXISTS (SELECT FROM lamp_app.erased_owners WHERE owner_hash=$3) = $4 AND
		(SELECT count(*) FROM lamp_app.views WHERE left(scope_key,64)=$3) = CASE WHEN $4 THEN 0 ELSE 4 END`,
		tenant[:], owner.UserID, ownerkeys.Digest(owner), input.VerifyOnly).Scan(&valid); err != nil || !valid {
		t.Fatal("unexpected user or BFF erasure state")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("begin bootstrap probe")
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO users(tenant_id,subject) VALUES($1,$2)`, tenant[:], owner.UserID)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
		t.Fatal("erasure bootstrap guard missing")
	}
}
