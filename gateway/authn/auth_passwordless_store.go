package authn

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

const refreshTTL = 30 * 24 * time.Hour

// Credential mutations cross the private Gateway/Runtime boundary as hashes.
// The plaintext bootstrap and refresh credentials stay at the public edge.
type Change struct {
	DataRegion                            string
	Action                                string
	Owner                                 api.Scope
	TicketDigest, PriorDigest, NextDigest string
	OIDC                                  *oidcCredential `json:",omitempty"`
}

func validDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil && value == strings.ToLower(value)
}

// BootstrapStore is the only session operation the memory fixture needs.
type BootstrapStore interface {
	EnsureDot(context.Context, api.Scope) (harness.Dot, harness.Session, error)
}

type Credentials struct {
	Driver           string
	LocalFixture     bool
	OrganizationRBAC bool
	DB               *sql.DB
	Repo             BootstrapStore
	Memory           *Memory
}

func (s Credentials) Apply(ctx context.Context, q Change) (api.Scope, error) {
	if !validDigest(q.NextDigest) || q.DataRegion != "" && (q.Action != "login" || !api.ValidDataRegion(q.DataRegion)) ||
		(q.Action == "oidc") != (q.OIDC != nil) {
		return api.Scope{}, api.ErrInvalid
	}
	switch q.Action {
	case "oidc":
		if s.Driver != "postgres" || !s.OrganizationRBAC || s.DB == nil || !q.OIDC.valid() ||
			q.Owner != (api.Scope{}) || q.PriorDigest != "" || q.TicketDigest != "" {
			return api.Scope{}, api.ErrInvalid
		}
		return postgresOIDC(ctx, s.DB, *q.OIDC, q.NextDigest)
	case "login":
		if q.Owner.Validate() != nil || q.PriorDigest != "" || (q.TicketDigest != "" && !validDigest(q.TicketDigest)) {
			return api.Scope{}, api.ErrInvalid
		}
		if q.TicketDigest == "" && (s.Driver != "memory" || q.Owner.TenantID != FixtureTenant || !s.LocalFixture) {
			return api.Scope{}, api.ErrForbidden
		}
	case "refresh":
		if !validDigest(q.PriorDigest) || q.NextDigest == q.PriorDigest || q.TicketDigest != "" || q.Owner != (api.Scope{}) {
			return api.Scope{}, api.ErrInvalid
		}
	default:
		return api.Scope{}, api.ErrInvalid
	}
	switch s.Driver {
	case "memory":
		return s.Memory.change(ctx, q, time.Now(), s.Repo)
	case "postgres":
		return postgresAuth(ctx, s.DB, q, s.OrganizationRBAC)
	default:
		return api.Scope{}, api.ErrInvalid
	}
}

type refreshGrant struct {
	owner   api.Scope
	expires time.Time
}

type Memory struct {
	mu      sync.Mutex
	spent   map[string]bool
	grants  map[string]refreshGrant
	sweepAt time.Time
}

func NewMemory() *Memory {
	return &Memory{spent: make(map[string]bool), grants: make(map[string]refreshGrant)}
}

func (m *Memory) change(ctx context.Context, q Change, now time.Time, repo BootstrapStore) (api.Scope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return api.Scope{}, err
	}
	if !now.Before(m.sweepAt) {
		for key, grant := range m.grants {
			if !grant.expires.After(now) {
				delete(m.grants, key)
			}
		}
		m.sweepAt = now.Add(time.Hour)
	}
	if _, collision := m.grants[q.NextDigest]; collision {
		return api.Scope{}, api.ErrConflict
	}
	owner := q.Owner
	if q.Action == "refresh" {
		old, ok := m.grants[q.PriorDigest]
		if !ok || !old.expires.After(now) {
			return api.Scope{}, api.ErrForbidden
		}
		owner = old.owner
		delete(m.grants, q.PriorDigest)
	} else {
		if m.spent[q.TicketDigest] {
			return api.Scope{}, api.ErrForbidden
		}
		if _, _, err := repo.EnsureDot(ctx, owner); err != nil {
			return api.Scope{}, err
		}
		if q.TicketDigest != "" {
			m.spent[q.TicketDigest] = true
		}
	}
	m.grants[q.NextDigest] = refreshGrant{owner, now.Add(refreshTTL)}
	return owner, nil
}

func postgresAuth(ctx context.Context, db *sql.DB, q Change, orgRBAC bool) (api.Scope, error) {
	ttl := int64(refreshTTL / time.Second)
	if q.Action == "refresh" {
		var owner api.Scope
		err := db.QueryRowContext(ctx, `UPDATE auth_refresh_grants g
			SET digest=decode($2,'hex'), expires_at=now()+$3::bigint*interval '1 second'
			WHERE g.digest=decode($1,'hex') AND g.expires_at>now()
			  AND (NOT $4::boolean OR EXISTS (
				SELECT FROM org_memberships m JOIN organizations o ON o.id=m.org_id JOIN users u ON u.id=m.user_id
				WHERE o.id=g.tenant_subject AND o.status='ACTIVE' AND NOT u.erasing
				  AND u.tenant_id=sha256(convert_to(g.tenant_subject,'UTF8')) AND u.subject=g.user_subject
			  ) OR (
				NOT EXISTS (SELECT FROM organizations o WHERE o.id=g.tenant_subject)
				AND NOT EXISTS (
				  SELECT FROM oidc_identities i JOIN users u ON u.id=i.user_id
				  WHERE u.tenant_id=sha256(convert_to(g.tenant_subject,'UTF8')) AND u.subject=g.user_subject
				)
			  ))
			RETURNING g.tenant_subject,g.user_subject`, q.PriorDigest, q.NextDigest, ttl, orgRBAC).Scan(&owner.TenantID, &owner.UserID)
		if errors.Is(err, sql.ErrNoRows) {
			return api.Scope{}, api.ErrForbidden
		}
		return owner, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return api.Scope{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO auth_spent_bootstrap(digest)
		VALUES(decode($1,'hex')) ON CONFLICT DO NOTHING`, q.TicketDigest)
	if err != nil {
		return api.Scope{}, err
	}
	if n, err := result.RowsAffected(); err != nil {
		return api.Scope{}, err
	} else if n != 1 {
		return api.Scope{}, api.ErrForbidden
	}
	if _, _, err := store.EnsurePostgresDotInRegionTx(ctx, tx, q.Owner, q.DataRegion); err != nil {
		return api.Scope{}, err
	}
	if err := insertRefreshGrant(ctx, tx, q.Owner, q.NextDigest); err != nil {
		return api.Scope{}, err
	}
	return q.Owner, tx.Commit()
}

func insertRefreshGrant(ctx context.Context, tx *sql.Tx, owner api.Scope, digest string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO auth_refresh_grants(digest,tenant_subject,user_subject,expires_at)
		VALUES(decode($1,'hex'),$2,$3,now()+$4::bigint*interval '1 second')`, digest, owner.TenantID, owner.UserID, int64(refreshTTL/time.Second))
	return err
}
