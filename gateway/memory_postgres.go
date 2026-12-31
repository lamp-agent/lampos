package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
)

const pgStudioOwner = `SELECT u.id AS user_id,d.id AS dot_id FROM dots d JOIN users u ON u.id=d.user_id
 WHERE u.tenant_id=$1 AND u.subject=$2 AND NOT u.erasing`

func (s *service) pgStudioReadCore(ctx context.Context, owner api.Scope, agent string) (store.MemoryCoreBlock, error) {
	block := store.MemoryCoreBlock{Scope: studioScope(agent), AgentID: agent}
	digest := sha256.Sum256([]byte(owner.TenantID))
	err := s.db.QueryRowContext(ctx, `WITH owner AS (`+pgStudioOwner+`)
 SELECT c.content,c.version,c.token_count FROM owner JOIN user_core_memory_blocks c USING(user_id)
 WHERE c.agent_id IS NOT DISTINCT FROM NULLIF($3,'')`, digest[:], owner.UserID, agent).
		Scan(&block.Content, &block.Version, &block.TokenCount)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return block, err
}

// Mutations lock the owner before touching any memories. This shares the
// erasure fence and lock order used by the temporal memory weaver.
func (s *service) withPgStudioOwner(ctx context.Context, owner api.Scope, expectedDot string, work func(*sql.Tx, string, string) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	digest := sha256.Sum256([]byte(owner.TenantID))
	var user, dot string
	err = tx.QueryRowContext(ctx, pgStudioOwner+` FOR NO KEY UPDATE OF u`, digest[:], owner.UserID).Scan(&user, &dot)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && expectedDot != "" && dot != expectedDot) {
		return store.ErrNotFound
	}
	if err == nil {
		err = work(tx, user, dot)
	}
	if err == nil {
		err = tx.Commit()
	}
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) {
		switch pg.SQLState() {
		case "23503":
			return store.ErrNotFound
		case "23505", "40001", "40P01":
			return api.ErrConflict
		}
	}
	return err
}

func (s *service) pgStudioWriteCore(ctx context.Context, owner api.Scope, dot, agent string, expected *int, content string) (store.MemoryCoreBlock, error) {
	block := store.MemoryCoreBlock{Scope: studioScope(agent), AgentID: agent, Content: content, TokenCount: memory.CoreTokenCount(content)}
	err := s.withPgStudioOwner(ctx, owner, dot, func(tx *sql.Tx, user, _ string) error {
		const insert = `INSERT INTO user_core_memory_blocks(user_id,agent_id,content,token_count,version)
 VALUES($1,NULLIF($2,''),$3,$4,1)`
		args := []any{user, agent, content, block.TokenCount}
		query := insert + ` ON CONFLICT(user_id,agent_id) DO UPDATE
 SET content=excluded.content,token_count=excluded.token_count,version=user_core_memory_blocks.version+1 RETURNING version`
		if expected != nil {
			if *expected == 0 {
				query = insert + ` ON CONFLICT DO NOTHING RETURNING version`
			} else {
				query = `UPDATE user_core_memory_blocks SET content=$3,token_count=$4,version=version+1
 WHERE user_id=$1 AND agent_id IS NOT DISTINCT FROM NULLIF($2,'') AND version::bigint=$5 RETURNING version`
				args = append(args, *expected)
			}
		}
		err := tx.QueryRowContext(ctx, query, args...).Scan(&block.Version)
		if errors.Is(err, sql.ErrNoRows) {
			return api.ErrConflict
		}
		return err
	})
	return block, err
}

// Never expose a source reference outside this Dot or return event contents.
const pgStudioItemFields = `m.id,m.scope,COALESCE(m.agent_id,''),m.memory_kind,m.content,m.salience,m.valid_from,m.created_at,
 m.superseded_at,m.superseded_at IS NOT NULL AND COALESCE(m.retraction_reason='duplicate',false),
 COALESCE(m.retraction_reason='owner_correction' AND m.superseded_by_id IS NOT NULL,false),
 COALESCE((SELECT n.id::text FROM memories n WHERE m.retraction_reason='owner_correction' AND n.id=m.superseded_by_id
   AND n.dot_id=m.dot_id AND n.scope=m.scope AND n.agent_id IS NOT DISTINCT FROM m.agent_id
   AND n.memory_kind=m.memory_kind AND n.forgotten_at IS NULL),''),
 COALESCE((SELECT ss.id::text FROM sessions ss WHERE ss.id=m.source_session_id AND ss.dot_id=m.dot_id
   AND EXISTS (SELECT 1 FROM session_events ev WHERE ev.session_id=ss.id AND ev.seq_no BETWEEN m.source_start_seq AND m.source_end_seq)), ''),
 COALESCE(m.source_start_seq,0),COALESCE(m.source_end_seq,0)`

func scanPgStudioItem(row interface{ Scan(...any) error }) (studioItem, error) {
	var item studioItem
	var evidence studioEvidence
	err := row.Scan(&item.ID, &item.Scope, &item.AgentID, &item.Kind, &item.Fact, &item.Salience, &item.ValidFrom, &item.IngestedAt,
		&item.SupersededAt, &item.Merged, &item.Corrected, &item.SupersededByID, &evidence.SessionID, &evidence.Start, &evidence.End, &item.EvidenceCount)
	if err == nil && item.SupersededAt == nil {
		item.Revision = memory.FactRevision(item.ID, item.Fact)
	}
	if evidence.SessionID != "" {
		item.Evidence = &evidence
	}
	return item, err
}

func (s *service) pgStudioList(ctx context.Context, owner api.Scope, filter store.StudioFilter) ([]studioItem, error) {
	window := filter.Window
	if window == nil {
		window = &harness.MemoryRange{}
	}
	digest := sha256.Sum256([]byte(owner.TenantID))
	// Match harness/memory.factRange before applying the page limit.
	rows, err := s.db.QueryContext(ctx, `WITH owner AS (`+pgStudioOwner+`)
 SELECT `+pgStudioItemFields+`,(SELECT count(*) FROM memory_evidence_anchors a
   WHERE a.tenant_id=$10 AND a.user_id=$2 AND a.memory_id=m.id::text AND a.forgotten_at IS NULL)
 FROM owner JOIN memories m USING(dot_id)
 WHERE m.forgotten_at IS NULL AND ($6::boolean OR m.superseded_at IS NULL) AND ($4='' OR m.memory_kind=$4)
 AND ($11::text='' OR m.agent_id=$11)
 AND ($12::text='' OR EXISTS (SELECT FROM memory_evidence_anchors a
   WHERE a.tenant_id=$10 AND a.user_id=$2 AND a.memory_id=m.id::text AND a.forgotten_at IS NULL
     AND strpos(lower(a.title),lower($12))>0))
 AND ($3='' OR strpos(lower(m.content),lower($3))>0 OR strpos(lower(COALESCE(m.agent_id,'')),lower($3))>0)
 AND ($7::text='' OR
   ($7='valid' AND m.valid_from<$9::timestamptz AND (m.superseded_at IS NULL OR m.superseded_at>$8::timestamptz)) OR
   ($7='recorded' AND m.created_at>=$8 AND m.created_at<$9) OR
   ($7='evidence' AND EXISTS (SELECT 1 FROM session_events ev JOIN sessions ss ON ss.id=ev.session_id
     WHERE ss.dot_id=m.dot_id AND ev.session_id=m.source_session_id AND ev.seq_no BETWEEN m.source_start_seq AND m.source_end_seq
       AND ev.created_at>=$8 AND ev.created_at<$9)))
 ORDER BY m.valid_from DESC,m.id DESC LIMIT $5`, digest[:], owner.UserID, filter.Query, filter.Kind, filter.Limit, filter.History,
		window.Axis, window.From, window.Until, owner.TenantID, filter.AgentID, filter.SourceTitle)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]studioItem, 0)
	for rows.Next() {
		item, err := scanPgStudioItem(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *service) pgStudioCreate(ctx context.Context, f harness.Memory, salience int) (studioItem, error) {
	var item studioItem
	err := s.withPgStudioOwner(ctx, f.Owner, f.DotID, func(tx *sql.Tx, _, dot string) error {
		var err error
		item, err = scanPgStudioItem(tx.QueryRowContext(ctx, `INSERT INTO memories AS m
 (id,dot_id,scope,agent_id,memory_kind,content,salience,valid_from,normalized_search)
 VALUES($1,$2,$3,NULLIF($4,''),$5,$6,$7,clock_timestamp(),$8)
 RETURNING `+pgStudioItemFields+`,0`, f.ID, dot, f.Scope, f.AgentID, f.Kind, f.Fact, salience, strings.Join(memory.LexicalTerms(f.Fact), " ")))
		return err
	})
	return item, err
}

func (s *service) pgStudioDelete(ctx context.Context, owner api.Scope, id string, history bool) error {
	return s.withPgStudioOwner(ctx, owner, "", func(tx *sql.Tx, _, dot string) error {
		var deleted string
		// Follow only consolidation links. A genuine prior value remains
		// available to an explicit history query after a correction.
		err := tx.QueryRowContext(ctx, `WITH RECURSIVE forgotten(id,scope,agent_id,memory_kind) AS (
 SELECT id,scope,agent_id,memory_kind FROM memories WHERE id=$1 AND dot_id=$2 AND forgotten_at IS NULL
   AND ((NOT $5::boolean AND superseded_at IS NULL)
    OR ($5 AND superseded_at IS NOT NULL AND retraction_reason='owner_correction' AND superseded_by_id IS NOT NULL))
 UNION
 SELECT m.id,m.scope,m.agent_id,m.memory_kind FROM memories m JOIN forgotten f ON m.superseded_by_id=f.id
 WHERE m.dot_id=$2 AND m.retraction_reason='duplicate' AND m.forgotten_at IS NULL
   AND m.scope=f.scope AND m.agent_id IS NOT DISTINCT FROM f.agent_id AND m.memory_kind=f.memory_kind
), closed AS (
 UPDATE memories m SET forgotten_at=statement_timestamp(),
   superseded_at=coalesce(m.superseded_at,greatest(m.valid_from,statement_timestamp()))
 FROM forgotten f WHERE m.dot_id=$2 AND m.id=f.id RETURNING m.id
), retired AS (
 UPDATE memory_evidence_anchors a SET forgotten_at=clock_timestamp()
 FROM closed c WHERE a.tenant_id=$3 AND a.user_id=$4 AND a.memory_id=c.id::text AND a.forgotten_at IS NULL
) SELECT id FROM closed WHERE id=$1`, id, dot, owner.TenantID, owner.UserID, history).Scan(&deleted)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		}
		return err
	})
}

func (s *service) pgStudioConsolidate(ctx context.Context, owner api.Scope) (int, error) {
	var count int
	err := s.withPgStudioOwner(ctx, owner, "", func(tx *sql.Tx, _, dot string) error {
		var err error
		count, err = memory.ConsolidateOwnerFacts(ctx, tx, owner, dot)
		return err
	})
	if errors.Is(err, store.ErrNotFound) {
		err = nil // A principal without a live Dot has no active facts to consolidate.
	}
	return count, err
}

func (s *service) pgStudioGraph(ctx context.Context, owner api.Scope, query string, limit int) (studioGraph, error) {
	digest := sha256.Sum256([]byte(owner.TenantID))
	var raw []byte
	err := s.db.QueryRowContext(ctx, `WITH owner AS (`+pgStudioOwner+`),
 metadata AS NOT MATERIALIZED (
   SELECT m.*,`+memory.EntityMetadataCurrentSQL+` AS current_metadata
   FROM owner JOIN memory_entities m USING(dot_id)
 ),
 entities AS NOT MATERIALIZED (
   SELECT m.id,m.canonical_name,m.entity_type,CASE WHEN m.current_metadata THEN m.summary ELSE '' END AS summary,
     m.salience,m.scope,COALESCE(m.agent_id,'') AS agent_id,
     (strpos(lower(m.canonical_name || ' ' || m.entity_type),lower($3))>0
       OR (m.current_metadata AND (strpos(lower(m.summary),lower($3))>0 OR lower($3)=ANY(m.normalized_aliases)))) AS matched
   FROM metadata m
   WHERE m.current_metadata OR EXISTS (SELECT FROM memory_edges e WHERE e.dot_id=m.dot_id AND e.forgotten_at IS NULL AND e.invalidated_at IS NULL
          AND (e.source_entity_id=m.id OR e.target_entity_id=m.id))
 ),
 edges AS NOT MATERIALIZED (
   SELECT m.id,m.source_entity_id,m.target_entity_id,m.relation,m.fact,m.weight,m.valid_from,m.valid_to
   FROM owner JOIN memory_edges m USING(dot_id)
   WHERE m.forgotten_at IS NULL AND m.invalidated_at IS NULL AND m.valid_from<=statement_timestamp()
     AND (m.valid_to IS NULL OR m.valid_to>statement_timestamp())
     AND (m.source_memory_id IS NULL OR EXISTS (
       SELECT FROM memories f WHERE f.id=m.source_memory_id AND f.dot_id=m.dot_id AND f.superseded_at IS NULL))
 ),
 matched_edges AS (
   SELECT m.* FROM edges m JOIN entities a ON a.id=m.source_entity_id JOIN entities b ON b.id=m.target_entity_id
   WHERE $3<>'' AND (a.matched OR b.matched OR strpos(lower(m.fact || ' ' || m.relation),lower($3))>0)
 ),
 nodes AS (
   SELECT m.id,m.canonical_name,m.entity_type,m.summary,m.salience,m.scope,m.agent_id
   FROM entities m WHERE $3='' OR m.matched OR EXISTS (
     SELECT FROM matched_edges e WHERE e.source_entity_id=m.id OR e.target_entity_id=m.id)
   ORDER BY m.matched DESC,m.salience DESC,m.id LIMIT $4
 ),
 links AS (
   SELECT m.* FROM edges m JOIN nodes a ON a.id=m.source_entity_id JOIN nodes b ON b.id=m.target_entity_id
   WHERE $3='' OR EXISTS (SELECT FROM matched_edges e WHERE e.id=m.id)
   ORDER BY m.weight DESC,m.id LIMIT ($4*2)
 )
 SELECT jsonb_build_object(
   'entities',COALESCE((SELECT jsonb_agg(n ORDER BY n.salience DESC,n.id) FROM nodes n),'[]'::jsonb),
   'edges',COALESCE((SELECT jsonb_agg(l ORDER BY l.weight DESC,l.id) FROM links l),'[]'::jsonb))`,
		digest[:], owner.UserID, query, limit).Scan(&raw)
	var graph studioGraph
	if err == nil {
		err = json.Unmarshal(raw, &graph)
	}
	return graph, err
}
