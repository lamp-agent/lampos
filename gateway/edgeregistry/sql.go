package edgeregistry

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

type sqlBackend struct {
	db *sql.DB
}

func NewPostgres(db *sql.DB) edge.Registry { return &registry{backend: &sqlBackend{db: db}} }

type queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *sqlBackend) ownerID(ctx context.Context, q queryer, o api.Scope) (string, error) {
	sum := sha256.Sum256([]byte(o.TenantID))
	query := "SELECT u.id FROM users u WHERE u.tenant_id=$1 AND u.subject=$2"
	var id string
	err := q.QueryRowContext(ctx, query, sum[:], o.UserID).Scan(&id)
	return id, storageErr(err)
}

func storageErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	var p interface{ SQLState() string }
	if errors.As(err, &p) && p.SQLState() == "23505" {
		return api.ErrConflict
	}
	return fmt.Errorf("edge registry database: %w", err)
}

func (s *sqlBackend) transact(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return storageErr(err)
	}
	defer tx.Rollback()
	if err = fn(tx); err != nil {
		return storageErr(err)
	}
	return storageErr(tx.Commit())
}

func (s *sqlBackend) savePair(ctx context.Context, p pairRecord) error {
	return s.transact(ctx, func(tx *sql.Tx) error {
		// Anonymous starts share one small admission window across replicas.
		var count int
		if err := tx.QueryRowContext(ctx, "SELECT id FROM edge_pair_capacity WHERE id=1 FOR UPDATE").Scan(&count); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM edge_pair_requests WHERE expires_at<=clock_timestamp()"); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM edge_pair_requests").Scan(&count); err != nil {
			return err
		}
		if count >= 4096 {
			return api.ErrQuotaExceeded
		}
		_, err := tx.ExecContext(ctx, "INSERT INTO edge_pair_requests(handle_hash,user_code_hash,device_id,device_name,os_arch,ed25519_public_key,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7)", p.HandleHash, p.UserHash, p.DeviceID, p.DeviceName, p.OSArch, p.PublicKey, p.ExpiresAt.UTC())
		return err
	})
}

func (s *sqlBackend) pairInfo(ctx context.Context, o api.Scope, userHash []byte) (edge.PairInfo, error) {
	return s.inspectPair(ctx, s.db, o, userHash)
}

func (s *sqlBackend) inspectPair(ctx context.Context, q queryer, o api.Scope, userHash []byte) (edge.PairInfo, error) {
	var out edge.PairInfo
	var key []byte
	query := "SELECT p.device_name,p.os_arch,p.ed25519_public_key,p.expires_at FROM edge_pair_requests p LEFT JOIN users u ON u.id=p.approved_user_id LEFT JOIN edge_devices d ON d.id=p.device_id WHERE p.user_code_hash=$1 AND p.expires_at>clock_timestamp() AND (d.id IS NULL OR d.status='ACTIVE') AND (p.approved=false OR (p.tenant_subject COLLATE \"C\"=$2 AND u.subject=$3))"
	err := q.QueryRowContext(ctx, query, userHash, o.TenantID, o.UserID).Scan(&out.DeviceName, &out.OSArch, &key, &out.ExpiresAt)
	if err != nil {
		return edge.PairInfo{}, storageErr(err)
	}
	out.Fingerprint = fingerprint(key)
	return out, nil
}

func (s *sqlBackend) approvePair(ctx context.Context, o api.Scope, userHash []byte, expectedFingerprint string) error {
	return s.transact(ctx, func(tx *sql.Tx) error {
		uid, err := s.ownerID(ctx, tx, o)
		if err != nil {
			return err
		}
		var key []byte
		var approved bool
		err = tx.QueryRowContext(ctx, "SELECT ed25519_public_key,approved FROM edge_pair_requests WHERE user_code_hash=$1 AND expires_at>clock_timestamp() FOR UPDATE", userHash).Scan(&key, &approved)
		if err != nil {
			return err
		}
		if fingerprint(key) != expectedFingerprint {
			return api.ErrForbidden
		}
		if approved {
			_, err := s.inspectPair(ctx, tx, o, userHash)
			return err
		}
		res, err := tx.ExecContext(ctx, "UPDATE edge_pair_requests SET approved=true,approved_user_id=$1,tenant_subject=$2 WHERE user_code_hash=$3 AND expires_at>clock_timestamp()", uid, o.TenantID, userHash)
		return matched(res, err)
	})
}

func matched(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return api.ErrForbidden
	}
	return err
}

func (s *sqlBackend) pollPair(ctx context.Context, handleHash, proof, signature []byte) (edge.PairResult, error) {
	var out edge.PairResult
	err := s.transact(ctx, func(tx *sql.Tx) error {
		var id string
		var pk []byte
		var approved bool
		err := tx.QueryRowContext(ctx, "SELECT device_id,ed25519_public_key,approved FROM edge_pair_requests WHERE handle_hash=$1 AND expires_at>clock_timestamp() FOR UPDATE", handleHash).Scan(&id, &pk, &approved)
		if err != nil {
			return err
		}
		if len(pk) != ed25519.PublicKeySize || !ed25519.Verify(pk, proof, signature) {
			return api.ErrForbidden
		}
		if !approved {
			out.Status = edge.Pending
			return nil
		}
		// The locked pair owns its device ID. A lost first response can be
		// replayed until expiry, even when that response came from another replica.
		var exists bool
		err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM edge_devices WHERE id=$1)", id).Scan(&exists)
		if err != nil {
			return err
		}
		if !exists {
			_, err = tx.ExecContext(ctx, "INSERT INTO edge_devices(id,user_id,tenant_subject,device_name,os_arch,ed25519_public_key) SELECT device_id,approved_user_id,tenant_subject,device_name,os_arch,ed25519_public_key FROM edge_pair_requests WHERE handle_hash=$1", handleHash)
			if err != nil {
				return err
			}
		}
		q := "SELECT d.tenant_subject,u.subject FROM edge_devices d JOIN users u ON u.id=d.user_id JOIN edge_pair_requests p ON p.device_id=d.id AND p.approved_user_id=d.user_id AND p.ed25519_public_key=d.ed25519_public_key WHERE p.handle_hash=$1 AND p.expires_at>clock_timestamp() AND d.status='ACTIVE'"
		err = tx.QueryRowContext(ctx, q, handleHash).Scan(&out.TenantID, &out.UserID)
		if err != nil {
			return err
		}
		out.Status = edge.Approved
		out.DeviceID = id
		return nil
	})
	if err != nil {
		return edge.PairResult{}, err
	}
	return out, nil
}
