package gateway

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
)

// pgStudioCorrect serializes with forgetting, evidence changes and the
// weaver. Never attribute the owner's new words to the previous sources.
func (s *service) pgStudioCorrect(ctx context.Context, owner api.Scope, id string, c api.MemoryCorrection) (studioItem, error) {
	var item studioItem
	err := s.withPgStudioOwner(ctx, owner, "", func(tx *sql.Tx, user, dot string) error {
		old, err := scanPgStudioItem(tx.QueryRowContext(ctx, `SELECT `+pgStudioItemFields+`,0
 FROM memories m WHERE m.dot_id=$1 AND m.id=$2 AND m.forgotten_at IS NULL FOR UPDATE OF m`, dot, id))
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}
		if memory.FactRevision(old.ID, old.Fact) != c.ExpectedRevision {
			return api.ErrConflict
		}
		if old.Fact == c.Fact {
			return api.ErrInvalid
		}
		if old.SupersededAt != nil {
			// A lost response may be retried only while its exact replacement
			// remains active. A stale writer never sees the competing text.
			if !old.Corrected || old.SupersededByID == "" {
				return api.ErrConflict
			}
			item, err = scanPgStudioItem(tx.QueryRowContext(ctx, `SELECT `+pgStudioItemFields+`,
 (SELECT count(*) FROM memory_evidence_anchors a WHERE a.tenant_id=$3 AND a.user_id=$4 AND a.memory_id=m.id::text AND a.forgotten_at IS NULL)
 FROM memories m WHERE m.dot_id=$1 AND m.id=$2 AND m.superseded_at IS NULL AND m.forgotten_at IS NULL AND m.content=$5 FOR SHARE OF m`,
				dot, old.SupersededByID, owner.TenantID, owner.UserID, c.Fact))
			if errors.Is(err, sql.ErrNoRows) {
				return api.ErrConflict
			}
			return err
		}
		item, err = scanPgStudioItem(tx.QueryRowContext(ctx, `INSERT INTO memories AS m
 (id,dot_id,scope,agent_id,memory_kind,content,salience,valid_from,normalized_search)
 VALUES($1,$2,$3,NULLIF($4,''),$5,$6,$7,greatest(clock_timestamp(),$8::timestamptz),$9)
 RETURNING `+pgStudioItemFields+`,0`, newUUID(), dot, old.Scope, old.AgentID, old.Kind, c.Fact, old.Salience, old.ValidFrom, strings.Join(memory.LexicalTerms(c.Fact), " ")))
		if err != nil {
			return err
		}
		var closed string
		err = tx.QueryRowContext(ctx, closeCorrectedEvidence, dot, old.ID, item.ID, item.ValidFrom, old.Scope, old.AgentID, old.Kind, old.Fact).Scan(&closed)
		if errors.Is(err, sql.ErrNoRows) {
			return api.ErrConflict
		}
		if err != nil {
			return err
		}
		// Fence proposals extracted before the edit, even if they don't name
		// the old ID. Content triggers also invalidate prefetch and reranking.
		_, err = tx.ExecContext(ctx, `UPDATE users SET memory_forget_gen=memory_forget_gen+1 WHERE id=$1`, user)
		return err
	})
	return item, err
}

// Match the existing consolidation key within the same Dot, scope, Agent and
// kind only. Copies retain their anchors and point to the old observation.
// Bind otherwise unlinked graph evidence to it for future selective erasure.
const closeCorrectedEvidence = `WITH original AS (
 SELECT regexp_replace(btrim(regexp_replace(lower($8::text),'[[:space:]]+', ' ', 'g')), '[.。]$', '') AS key
), closed AS (
 UPDATE memories m SET superseded_at=$4,
   superseded_by_id=CASE WHEN m.id=$2 THEN $3::uuid ELSE $2::uuid END,
   retraction_reason=CASE WHEN m.id=$2 THEN 'owner_correction' ELSE 'duplicate' END
 FROM original o WHERE m.dot_id=$1 AND m.id<>$3 AND m.scope=$5 AND m.agent_id IS NOT DISTINCT FROM NULLIF($6,'')
   AND m.memory_kind=$7 AND m.superseded_at IS NULL AND m.forgotten_at IS NULL AND m.valid_from<=$4
   AND (m.id=$2 OR (o.key<>'' AND regexp_replace(btrim(regexp_replace(lower(m.content),'[[:space:]]+', ' ', 'g')), '[.。]$', '')=o.key))
 RETURNING m.id
), retired AS (
 UPDATE memory_edges e SET source_memory_id=coalesce(e.source_memory_id,$2),
   invalidated_at=greatest(e.ingested_at,$4),valid_to=least(e.valid_to,greatest(e.valid_from,$4))
 FROM original o WHERE e.dot_id=$1 AND e.forgotten_at IS NULL AND e.invalidated_at IS NULL
   AND e.scope=$5 AND e.agent_id IS NOT DISTINCT FROM NULLIF($6,'')
   AND (e.source_memory_id IN (SELECT id FROM closed) OR
     (e.source_memory_id IS NULL AND (e.fact=$8 OR (o.key<>'' AND regexp_replace(btrim(regexp_replace(lower(e.fact),'[[:space:]]+', ' ', 'g')), '[.。]$', '')=o.key))))
) SELECT id FROM closed WHERE id=$2`
