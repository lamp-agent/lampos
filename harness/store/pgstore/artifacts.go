package pgstore

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

var _ artifacts.Catalog = (*Postgres)(nil)

func (p *Postgres) Register(ctx context.Context, o api.Scope, session string, record artifacts.Record) error {
	if !contracts.ValidID(record.ID) || record.URI != artifacts.URI(record.ID) {
		return api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := pgSession(ctx, tx, o, session, " FOR SHARE"); err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return artifacts.ErrNotFound
		}
		return err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO artifacts(id,session_id,object_key,content_type,size_bytes,sha256,line_count,width,height,duration_ms)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(id) DO NOTHING`,
		record.ID, session, record.ObjectKey, record.MIME, record.Size, record.SHA256, record.LineCount, record.Width, record.Height, record.DurationMS)
	if err != nil {
		return pgError(err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var same bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM artifacts WHERE id=$1 AND session_id=$2
			AND object_key=$3 AND content_type=$4 AND size_bytes=$5 AND sha256=$6 AND line_count=$7 AND width=$8 AND height=$9 AND duration_ms=$10)`,
			record.ID, session, record.ObjectKey, record.MIME, record.Size, record.SHA256, record.LineCount, record.Width, record.Height, record.DurationMS).Scan(&same)
		if err != nil {
			return pgError(err)
		}
		if !same {
			return api.ErrConflict
		}
	}
	if err := recordGeneration(ctx, tx, session, record.ID); err != nil {
		return err
	}
	return pgError(tx.Commit())
}

func (p *Postgres) Lookup(ctx context.Context, o api.Scope, session, id string) (artifacts.Record, error) {
	var r artifacts.Record
	if err := o.Validate(); err != nil {
		return r, err
	}
	if !contracts.ValidID(session) || !contracts.ValidID(id) {
		return r, artifacts.ErrNotFound
	}
	err := p.db.QueryRowContext(ctx, `SELECT a.id,a.object_key,a.content_type,a.size_bytes,a.sha256,a.line_count,a.width,a.height,a.duration_ms
		FROM artifacts a JOIN sessions s ON s.id=a.session_id WHERE s.dot_id=(`+pgOwnedDot+`)
		AND s.status='ACTIVE' AND s.id=$3 AND a.id=$4`, contracts.TenantDigest(o.TenantID), o.UserID, session, id).
		Scan(&r.ID, &r.ObjectKey, &r.MIME, &r.Size, &r.SHA256, &r.LineCount, &r.Width, &r.Height, &r.DurationMS)
	if errors.Is(err, sql.ErrNoRows) {
		return r, artifacts.ErrNotFound
	}
	if err != nil {
		return r, pgError(err)
	}
	r.URI = artifacts.URI(r.ID)
	return r, nil
}
