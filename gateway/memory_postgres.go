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

const pgStudioItemFields = `m.id,m.scope,COALESCE(m.agent_id,''),m.memory_kind,m.content,m.salience,m.valid_from,m.created_at`

func scanPgStudioItem(row interface{ Scan(...any) error }) (studioItem, error) {
	var item studioItem
	err := row.Scan(&item.ID, &item.Scope, &item.AgentID, &item.Kind, &item.Fact, &item.Salience, &item.ValidFrom, &item.IngestedAt)
	return item, err
}

func (s *service) pgStudioList(ctx context.Context, owner api.Scope, query, kind string, limit int) ([]studioItem, error) {
	digest := sha256.Sum256([]byte(owner.TenantID))
	rows, err := s.db.QueryContext(ctx, `WITH owner AS (`+pgStudioOwner+`)
 SELECT `+pgStudioItemFields+` FROM owner JOIN memories m USING(dot_id)
 WHERE m.superseded_at IS NULL AND ($4='' OR m.memory_kind=$4)
 AND ($3='' OR strpos(lower(m.content),lower($3))>0 OR strpos(lower(COALESCE(m.agent_id,'')),lower($3))>0)
 ORDER BY m.valid_from DESC,m.id DESC LIMIT $5`, digest[:], owner.UserID, query, kind, limit)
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
 RETURNING `+pgStudioItemFields, f.ID, dot, f.Scope, f.AgentID, f.Kind, f.Fact, salience, strings.Join(memory.LexicalTerms(f.Fact), " ")))
		return err
	})
	return item, err
}

func (s *service) pgStudioDelete(ctx context.Context, owner api.Scope, id string) error {
	return s.withPgStudioOwner(ctx, owner, "", func(tx *sql.Tx, _, dot string) error {
		var deleted string
		err := tx.QueryRowContext(ctx, `UPDATE memories SET superseded_at=now()
 WHERE id=$1 AND dot_id=$2 AND superseded_at IS NULL RETURNING id`, id, dot).Scan(&deleted)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		}
		return err
	})
}

func (s *service) pgStudioConsolidate(ctx context.Context, owner api.Scope) (int, error) {
	var count int64
	err := s.withPgStudioOwner(ctx, owner, "", func(tx *sql.Tx, _, dot string) error {
		result, err := tx.ExecContext(ctx, `WITH ranked AS (
 SELECT id,first_value(id) OVER (PARTITION BY scope,agent_id,memory_kind,
   lower(regexp_replace(content,'^[[:space:]]+|[[:space:]]+$','','g'))
 ORDER BY valid_from DESC,id DESC) AS winner
 FROM memories WHERE dot_id=$1 AND superseded_at IS NULL)
 UPDATE memories m SET superseded_at=now(),superseded_by_id=r.winner,retraction_reason='duplicate'
 FROM ranked r WHERE m.dot_id=$1 AND m.id=r.id AND r.id<>r.winner AND m.superseded_at IS NULL`, dot)
		if err != nil {
			return err
		}
		count, err = result.RowsAffected()
		return err
	})
	if errors.Is(err, store.ErrNotFound) {
		err = nil // A principal without a live Dot has no active facts to consolidate.
	}
	return int(count), err
}

func (s *service) pgStudioGraph(ctx context.Context, owner api.Scope, query string, limit int) (studioGraph, error) {
	digest := sha256.Sum256([]byte(owner.TenantID))
	var raw []byte
	err := s.db.QueryRowContext(ctx, `WITH owner AS (`+pgStudioOwner+`),
 entities AS NOT MATERIALIZED (
   SELECT m.id,m.canonical_name,m.entity_type,m.summary,m.salience,m.scope,COALESCE(m.agent_id,'') AS agent_id,
     strpos(lower(m.canonical_name || ' ' || m.summary || ' ' || m.entity_type),lower($3))>0 AS matched
   FROM owner JOIN memory_entities m USING(dot_id)
 ),
 edges AS NOT MATERIALIZED (
   SELECT m.id,m.source_entity_id,m.target_entity_id,m.relation,m.fact,m.weight,m.valid_from,m.valid_to
   FROM owner JOIN memory_edges m USING(dot_id)
   WHERE m.invalidated_at IS NULL AND m.valid_from<=statement_timestamp()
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
