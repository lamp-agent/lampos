package memory

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

func one(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return api.ErrConflict
	}
	return err
}

func checkForgetGeneration(ctx context.Context, tx *sql.Tx, uid string, expected uint64) error {
	var current uint64
	if err := tx.QueryRowContext(ctx, "SELECT memory_forget_gen FROM users WHERE id=$1", uid).Scan(&current); err != nil {
		return err
	}
	if current != expected {
		return api.ErrConflict
	}
	return nil
}

func (p Postgres) apply(ctx context.Context, s harness.Session, global bool, f Lease, plan Plan) error {
	return p.locked(ctx, s, global, f, func(tx *sql.Tx, uid string, cursor, head uint64) error {
		if cursor >= plan.End {
			return nil
		}
		if cursor+1 != plan.Start || plan.End > head {
			return api.ErrConflict
		}
		if err := checkForgetGeneration(ctx, tx, uid, plan.ForgetGeneration); err != nil {
			return err
		}
		for _, op := range plan.Ops {
			agent := s.AgentID
			if op.Scope == harness.UserGlobal {
				if !global {
					return api.ErrForbidden
				}
				agent = ""
			}
			switch op.Type {
			case "NOOP":
				continue
			case "UPSERT_CORE_BLOCK":
				if op.ExpectedVersion == 0 {
					if err := one(tx.ExecContext(ctx, `INSERT INTO user_core_memory_blocks(user_id,agent_id,content,version,token_count) VALUES($1,NULLIF($2,''),$3,1,$4) ON CONFLICT DO NOTHING`, uid, agent, op.Content, CoreTokenCount(op.Content))); err != nil {
						return err
					}
				} else if err := one(tx.ExecContext(ctx, `UPDATE user_core_memory_blocks SET content=$3,token_count=$4,version=version+1 WHERE user_id=$1 AND agent_id IS NOT DISTINCT FROM NULLIF($2,'') AND version=$5`, uid, agent, op.Content, CoreTokenCount(op.Content), op.ExpectedVersion)); err != nil {
					return err
				}
			case "ADD_FACT", "SUPERSEDE_FACT", "RETRACT_FACT", "ADD_PROCEDURE", "SUPERSEDE_PROCEDURE":
				start, end := plan.Start, plan.End
				if op.EvidenceSeq != 0 {
					start, end = op.EvidenceSeq, op.EvidenceSeq
				}
				if err := applyFact(ctx, tx, s, agent, op, start, end); err != nil {
					return err
				}
			case "UPSERT_ENTITY", "ADD_EDGE", "INVALIDATE_EDGE":
				if err := applyGraph(ctx, tx, s, agent, op); err != nil {
					return err
				}
			default:
				return api.ErrInvalid
			}
		}
		if plan.Digest != "" {
			if _, err := tx.ExecContext(ctx, `INSERT INTO episodic_digests(session_id,start_seq,end_seq,content,start_at,end_at) SELECT $1,$2,$3,$4,min(e.created_at),max(e.created_at)`+ownEvidenceRange, s.ID, plan.Start, plan.End, plan.Digest); err != nil {
				return err
			}
		}
		return one(tx.ExecContext(ctx, "UPDATE sessions SET last_weaved_seq_no=$2,weave_retry_at=NULL WHERE id=$1 AND last_weaved_seq_no=$3", s.ID, plan.End, cursor))
	})
}

func applyFact(ctx context.Context, tx *sql.Tx, s harness.Session, agent string, op Operation, start, end uint64) error {
	kind := harness.MemorySemantic
	if op.Type == "ADD_PROCEDURE" || op.Type == "SUPERSEDE_PROCEDURE" {
		kind = harness.MemoryProcedural
	}
	add := op.Type == "ADD_FACT" || op.Type == "ADD_PROCEDURE"
	var boundary sql.NullTime
	if !add {
		// A later wall-clock correction must not close a fact before it began.
		err := tx.QueryRowContext(ctx, `SELECT greatest(clock_timestamp(),valid_from) FROM memories
			WHERE id=$1 AND dot_id=$2 AND scope=$3 AND agent_id IS NOT DISTINCT FROM NULLIF($4,'')
			AND memory_kind=$5 AND superseded_at IS NULL FOR UPDATE`, op.TargetMemoryID, s.DotID, op.Scope, agent, kind).Scan(&boundary)
		if errors.Is(err, sql.ErrNoRows) {
			return api.ErrConflict
		}
		if err != nil {
			return err
		}
	}
	var successor sql.NullString
	if op.Type != "RETRACT_FACT" {
		var since time.Time
		err := tx.QueryRowContext(ctx, `SELECT id,valid_from FROM memories WHERE dot_id=$1 AND scope=$2
			AND agent_id IS NOT DISTINCT FROM NULLIF($3,'') AND superseded_at IS NULL
			AND lower(btrim(content))=lower(btrim($4)) AND memory_kind=$5 ORDER BY id LIMIT 1`, s.DotID, op.Scope, agent, op.Content, kind).Scan(&successor, &since)
		if errors.Is(err, sql.ErrNoRows) {
			vector, err := vectorParam(op.Embedding)
			if err != nil {
				return err
			}
			err = tx.QueryRowContext(ctx, `INSERT INTO memories(id,dot_id,scope,agent_id,content,embedding,
				source_session_id,source_start_seq,source_end_seq,normalized_search,valid_from,memory_kind)
				VALUES(gen_random_uuid(),$1,$2,NULLIF($3,''),$4,$5::vector,$6,$7,$8,$9,coalesce($10,clock_timestamp()),$11)
				RETURNING id,valid_from`, s.DotID, op.Scope, agent, op.Content, vector, s.ID, start, end,
				strings.Join(LexicalTerms(op.Content), " "), boundary, kind).Scan(&successor, &since)
			if err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		if add || successor.String == op.TargetMemoryID {
			return nil
		}
		// Reusing an existing fact preserves its original validity and evidence.
		// A newly inserted successor starts exactly at the transition.
		if since.After(boundary.Time) {
			boundary.Time = since
		}
		// Only deterministic consolidation can classify a predecessor as
		// a duplicate. A correction is independent evidence on deletion.
		op.Reason = ""
	}
	return one(tx.ExecContext(ctx, `UPDATE memories SET superseded_at=$7,superseded_by_id=$5,retraction_reason=NULLIF($6,'')
		WHERE id=$1 AND dot_id=$2 AND scope=$3 AND agent_id IS NOT DISTINCT FROM NULLIF($4,'') AND superseded_at IS NULL`,
		op.TargetMemoryID, s.DotID, op.Scope, agent, successor, op.Reason, boundary))
}
