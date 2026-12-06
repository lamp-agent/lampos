package store

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
)

func recordGeneration(ctx context.Context, tx *sql.Tx, sid, id string) error {
	g, ok := artifacts.GenerationFromContext(ctx)
	if !ok {
		return nil
	}
	const insert = "INSERT INTO media_generation_receipts(session_id,operation_hash,request_hash,artifact_id) VALUES($1,$2,$3,$4) ON CONFLICT(session_id,operation_hash) DO NOTHING"
	if _, err := tx.ExecContext(ctx, insert, sid, g.OperationHash, g.RequestHash, id); err != nil {
		return pgError(err)
	}
	var same bool
	if err := tx.QueryRowContext(ctx, "SELECT artifact_id=$1 AND request_hash=$2 FROM media_generation_receipts WHERE session_id=$3 AND operation_hash=$4 FOR SHARE", id, g.RequestHash, sid, g.OperationHash).Scan(&same); err != nil {
		return pgError(err)
	}
	if !same {
		return api.ErrConflict
	}
	return nil
}
func (p *Postgres) GenerationID(ctx context.Context, o api.Scope, sid string, g artifacts.Generation) (string, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err = pgSession(ctx, tx, o, sid, ""); err != nil {
		return "", err
	}
	var id, request string
	err = tx.QueryRowContext(ctx, "SELECT artifact_id,request_hash FROM media_generation_receipts WHERE session_id=$1 AND operation_hash=$2", sid, g.OperationHash).Scan(&id, &request)
	if errors.Is(err, sql.ErrNoRows) {
		return "", artifacts.ErrNotFound
	}
	if err != nil {
		return "", pgError(err)
	}
	if request != g.RequestHash {
		return "", api.ErrConflict
	}
	return id, nil
}
