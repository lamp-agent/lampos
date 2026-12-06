package lifecycle

import (
	"context"
	"database/sql"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func (s memorySession) ResetCompleted(ctx context.Context, key string) (bool, error) {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	return s.m.resetReceipts[s.owner][key], ctx.Err()
}

func (s memorySession) CommitReset(ctx context.Context, r Record, key string) error {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if err := s.saveLocked(ctx, r); err != nil {
		return err
	}
	if s.m.resetReceipts[s.owner] == nil {
		s.m.resetReceipts[s.owner] = make(map[string]bool)
	}
	s.m.resetReceipts[s.owner][key] = true
	return nil
}

func (s pgSession) ResetCompleted(ctx context.Context, key string) (bool, error) {
	var exists bool
	err := s.conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM computer_reset_receipts WHERE sandbox_id=$1 AND operation_hash=decode($2,'hex'))`, wire.OwnerKey(s.owner), key).Scan(&exists)
	return exists, err
}

// The exclusive owner lock pins this connection across the entire reset.
// The receipt and clean disk become visible in the same transaction.
func (s pgSession) CommitReset(ctx context.Context, r Record, key string) error {
	conn, ok := s.conn.(*sql.Conn)
	if !ok || s.access == Shared || r.Owner != s.owner {
		return api.ErrForbidden
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = (pgSession{tx, s.owner, s.access}).Save(ctx, r); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO computer_reset_receipts(sandbox_id,operation_hash) VALUES ($1,decode($2,'hex'))`, wire.OwnerKey(s.owner), key); err != nil {
		return err
	}
	return tx.Commit()
}
