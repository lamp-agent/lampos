package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

type oidcCredential struct {
	Provider, Issuer, Subject, Email, Org, Role string
}

func (q oidcCredential) valid() bool {
	return oidcProviderID.MatchString(q.Provider) && validLoginID(q.Issuer, 1024) &&
		validLoginID(q.Subject, 255) && (q.Email == "" || validLoginID(q.Email, 320)) &&
		validOrgID(q.Org) && q.Org != fixtureTenant && orgRoleRank(q.Role) != 0
}

func (q oidcCredential) owner() api.Scope {
	// Issuer and subject are the stable federated account. Local provider
	// aliases do not change the owner subject or bypass its erasure tombstone.
	return api.Scope{TenantID: q.Org, UserID: "oidc." + credentialDigest(q.Issuer+"\x00"+q.Subject)}
}

func postgresOIDC(ctx context.Context, db *sql.DB, q oidcCredential, nextDigest string) (api.Scope, error) {
	owner := q.owner()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return api.Scope{}, err
	}
	defer tx.Rollback()
	var org string
	// Serialize JIT provisioning with organization governance and prevent a
	// suspended or unknown organization from being restored by login.
	err = tx.QueryRowContext(ctx, `SELECT id FROM organizations WHERE id=$1 AND status='ACTIVE' FOR UPDATE`, owner.TenantID).Scan(&org)
	if errors.Is(err, sql.ErrNoRows) {
		return api.Scope{}, api.ErrForbidden
	}
	if err != nil {
		return api.Scope{}, err
	}
	tenant := sha256.Sum256([]byte(owner.TenantID))
	var linkedID, issuer string
	err = tx.QueryRowContext(ctx, `SELECT user_id,issuer FROM oidc_identities WHERE provider_id=$1 AND subject=$2`, q.Provider, q.Subject).Scan(&linkedID, &issuer)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return api.Scope{}, err
	}
	if linkedID != "" {
		if issuer != q.Issuer {
			return api.Scope{}, api.ErrForbidden
		}
		var valid bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT FROM users u JOIN org_memberships m ON m.user_id=u.id
			WHERE u.id=$1 AND m.org_id=$2 AND u.tenant_id=$3 AND u.subject=$4 AND NOT u.erasing
		)`, linkedID, owner.TenantID, tenant[:], owner.UserID).Scan(&valid)
		if err != nil {
			return api.Scope{}, err
		}
		if !valid {
			return api.Scope{}, api.ErrForbidden
		}
	}
	var user string
	if linkedID == "" {
		// Claim the federated subject before provisioning its Dot. An existing
		// local or federated account can only be reached through its link.
		err = tx.QueryRowContext(ctx, `INSERT INTO users (tenant_id,subject,tenant_subject) VALUES ($1,$2,$3)
			ON CONFLICT (tenant_id,subject) DO NOTHING RETURNING id`, tenant[:], owner.UserID, []byte(owner.TenantID)).Scan(&user)
		if errors.Is(err, sql.ErrNoRows) {
			return api.Scope{}, api.ErrForbidden
		}
		if err != nil {
			return api.Scope{}, err
		}
	}
	if _, _, err := store.EnsurePostgresDotTx(ctx, tx, owner); err != nil {
		return api.Scope{}, err
	}
	if linkedID == "" {
		result, err := tx.ExecContext(ctx, `INSERT INTO oidc_identities (provider_id,issuer,subject,user_id,email)
			VALUES ($1,$2,$3,$4,$5) ON CONFLICT (provider_id,subject) DO NOTHING`, q.Provider, q.Issuer, q.Subject, user, q.Email)
		if err != nil {
			return api.Scope{}, err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			if err != nil {
				return api.Scope{}, err
			}
			return api.Scope{}, api.ErrForbidden
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO org_memberships (org_id,user_id,role) VALUES ($1,$2,$3)`, owner.TenantID, user, q.Role); err != nil {
			return api.Scope{}, err
		}
	}
	if err := insertRefreshGrant(ctx, tx, owner, nextDigest); err != nil {
		return api.Scope{}, err
	}
	if err := tx.Commit(); err != nil {
		return api.Scope{}, err
	}
	return owner, nil
}
