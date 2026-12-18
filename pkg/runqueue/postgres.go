// Package runqueue performs PostgreSQL turn admission shared by the
// scheduler and runtime. Its callers hold the session row lock and transaction.
package runqueue

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

const MaxPending = 128
const Nonterminal = "r.status NOT IN ('CANCELED','COMPLETED','COMPLETED_SUPPRESSED','FAILED','QUARANTINED_POISON_PILL')"
const BlocksTurn = Nonterminal + " AND (r.run_kind<>'MEMORY_WEAVE' OR r.status<>'QUEUED')"

func Append(ctx context.Context, tx *sql.Tx, sid, rid, kind string, payload json.RawMessage) error {
	_, err := AppendWithSeq(ctx, tx, sid, rid, kind, payload)
	return err
}

// AppendWithSeq returns the assigned journal sequence without a second
// round trip. It is safe to publish this watermark only after tx commits.
func AppendWithSeq(ctx context.Context, tx *sql.Tx, sid, rid, kind string, payload json.RawMessage) (uint64, error) {
	var data any
	if len(payload) > 0 {
		data = string(payload)
	}
	var seq uint64
	err := tx.QueryRowContext(ctx, `WITH next AS (
		INSERT INTO session_stream_heads(session_id,last_seq) VALUES ($1,1)
		ON CONFLICT(session_id) DO UPDATE SET last_seq=session_stream_heads.last_seq+1 RETURNING last_seq)
		INSERT INTO run_stream_events(session_id,seq_no,run_id,event_type,data)
		SELECT $1,next.last_seq,NULLIF($2,'')::uuid,$3,$4 FROM next RETURNING seq_no`, sid, rid, kind, data).Scan(&seq)
	return seq, err
}

func Admit(ctx context.Context, tx *sql.Tx, sid, rid, text string, explicit bool) error {
	var busy bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM agent_runs r WHERE r.session_id=$1 AND r.id<>$2 AND "+BlocksTurn+")", sid, rid).Scan(&busy); err != nil {
		return err
	}
	if !busy && !explicit {
		return nil
	}
	var count int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM session_turn_queue WHERE session_id=$1 AND status='PENDING'", sid).Scan(&count); err != nil {
		return err
	}
	if count >= MaxPending {
		return api.ErrConflict
	}
	status := "DISPATCHED"
	if busy {
		status = "PENDING"
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO session_turn_queue(id,session_id,position,content,status) VALUES($1,$2,$3,$4,$5)", rid, sid, count+1, text, status); err != nil {
		return err
	}
	payload, _ := json.Marshal(map[string]string{"item_id": rid, "session_id": sid, "status": status})
	return Append(ctx, tx, sid, rid, "agent.queue.updated", payload)
}
