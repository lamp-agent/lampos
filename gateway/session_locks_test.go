package gateway

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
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

func TestSessionWriteAdmissionModes(t *testing.T) {
	for _, tc := range []struct {
		name             string
		env              map[string]string
		direct, advisory bool
	}{
		{"default", nil, true, false},
		{"pooled only", nil, false, false},
		{"advisory", map[string]string{"LAMP_SESSION_LOCK_MODE": "advisory_conn"}, true, true},
		{"budget", map[string]string{"LAMP_PG_LOCK_POOL_BUDGET": "8", "LAMP_PG_LOCK_POOL_REPLICAS": "2"}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			open := func() *sql.DB {
				db, err := sql.Open("postgres", "")
				if err != nil {
					t.Fatal(err)
				}
				return db
			}
			s := &service{db: open()}
			defer s.close()
			if tc.direct {
				s.lockDB = open()
			}
			if err := s.configureSessionLocks(t.Context(), func(k string) string { return tc.env[k] }); err != nil {
				t.Fatal(err)
			}
			_, advisory := s.admission.(*store.PostgresAdmission)
			_, fence := s.admission.(*store.PostgresFenceAdmission)
			if advisory != tc.advisory || fence == tc.advisory {
				t.Fatalf("unexpected admission %T", s.admission)
			}
		})
	}
}

func TestPostgresSessionFenceRecoveryInterval(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise PostgreSQL")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "fence-recovery", UserID: newUUID()}
	for _, tc := range []struct{ run, want time.Duration }{
		{0, 15 * time.Second}, {time.Minute, 15 * time.Second}, {3 * time.Second, 3 * time.Second},
	} {
		s := &service{db: db}
		s.config.Durable.LeaseTTL = tc.run
		if err := s.configureSessionLocks(ctx, func(string) string { return "" }); err != nil {
			t.Fatal(err)
		}
		id := newUUID()
		err := s.admission.WithSessionWrite(ctx, owner, id, func(run context.Context) error {
			var seconds float64
			if err := db.QueryRowContext(run, `SELECT EXTRACT(EPOCH FROM expires_at-acquired_at)
				FROM session_write_fences WHERE tenant_id=$1 AND user_id=$2 AND session_id=$3`,
				owner.TenantID, owner.UserID, id).Scan(&seconds); err != nil {
				return err
			}
			if got := time.Duration(seconds * float64(time.Second)); (got - tc.want).Abs() > 100*time.Millisecond {
				t.Errorf("run lease %v, fence %v, want %v", tc.run, got, tc.want)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}
