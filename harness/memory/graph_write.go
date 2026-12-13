package memory

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lib/pq"
)

func normalizedEntityName(name string) string {
	words := strings.FieldsFunc(strings.ToLower(name), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '+' && r != '#'
	})
	words = slices.DeleteFunc(words, func(s string) bool { return strings.Trim(s, "+#") == "" })
	return strings.Join(words, " ")
}

type edgeCandidate struct {
	ID       string `json:"id"`
	Scope    string `json:"scope"`
	Source   string `json:"source_entity"`
	Target   string `json:"target_entity"`
	Relation string `json:"relation"`
	Fact     string `json:"fact"`
}

func (p Postgres) recentEdges(ctx context.Context, s harness.Session, global bool, matched []string) ([]edgeCandidate, error) {
	rows, err := p.DB.QueryContext(ctx, `WITH owner AS (`+authorized+`)
 SELECT m.id,m.scope,a.canonical_name,b.canonical_name,m.relation,left(m.fact,512)
 FROM owner JOIN memory_edges m ON m.dot_id=owner.dot_id
 JOIN memory_entities a ON a.id=m.source_entity_id AND a.dot_id=m.dot_id AND a.scope=m.scope AND a.agent_id IS NOT DISTINCT FROM m.agent_id
 JOIN memory_entities b ON b.id=m.target_entity_id AND b.dot_id=m.dot_id AND b.scope=m.scope AND b.agent_id IS NOT DISTINCT FROM m.agent_id
 WHERE `+memoryVisibility+` AND m.invalidated_at IS NULL AND m.forgotten_at IS NULL
 AND (m.source_memory_id IS NULL OR EXISTS (SELECT 1 FROM memories f
    WHERE f.id=m.source_memory_id AND f.dot_id=m.dot_id AND f.scope=m.scope
    AND f.agent_id IS NOT DISTINCT FROM m.agent_id AND f.superseded_at IS NULL))
 ORDER BY coalesce(m.id=ANY($7::uuid[]),false) DESC,m.ingested_at DESC,m.id LIMIT 24`, append(scopeArgs(s, global), pq.Array(matched))...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var edges []edgeCandidate
	for rows.Next() {
		var edge edgeCandidate
		if err := rows.Scan(&edge.ID, &edge.Scope, &edge.Source, &edge.Target, &edge.Relation, &edge.Fact); err != nil {
			return nil, err
		}
		edges = append(edges, edge)
	}
	return edges, rows.Err()
}

func validateGraphOperation(op *Operation, edges map[string]string, memories map[string]harness.Memory, seen map[string]bool) error {
	valid := func(s string, maxBytes int) bool {
		return utf8.ValidString(s) && s != "" && len(s) <= maxBytes && !strings.ContainsRune(s, 0)
	}
	if op.TargetEdgeID != "" {
		key := "edge:" + op.TargetEdgeID
		if edges[op.TargetEdgeID] != op.Scope || seen[key] {
			return api.ErrConflict
		}
		seen[key] = true
	}
	switch op.Type {
	case "UPSERT_ENTITY":
		op.CanonicalName = strings.TrimSpace(op.CanonicalName)
		op.EntityType = strings.TrimSpace(op.EntityType)
		op.Summary = strings.TrimSpace(op.Summary)
		if !valid(op.CanonicalName, 256) || normalizedEntityName(op.CanonicalName) == "" || !valid(op.EntityType, 64) ||
			(op.Summary != "" && !valid(op.Summary, 2048)) || op.TargetEdgeID != "" || len(op.Aliases) > 16 {
			return api.ErrInvalid
		}
		aliases := make([]string, 0, len(op.Aliases))
		for _, value := range op.Aliases {
			name := normalizedEntityName(value)
			if !valid(value, 256) || name == "" {
				return api.ErrInvalid
			}
			if name != normalizedEntityName(op.CanonicalName) && !slices.Contains(aliases, name) {
				aliases = append(aliases, name)
			}
		}
		op.Aliases = aliases
	case "ADD_EDGE":
		op.Relation = strings.Join(strings.Fields(strings.ToLower(op.Relation)), " ")
		if !valid(op.SourceEntity, 256) || normalizedEntityName(op.SourceEntity) == "" || !valid(op.TargetEntity, 256) ||
			normalizedEntityName(op.TargetEntity) == "" || !valid(op.Relation, 128) || !valid(op.Content, 8192) {
			return api.ErrInvalid
		}
		if op.ValidFrom != nil && op.ValidTo != nil && op.ValidTo.Before(*op.ValidFrom) {
			return api.ErrInvalid
		}
		if op.SourceMemoryID != "" {
			m := memories[op.SourceMemoryID]
			if m.Scope != op.Scope || m.Kind == harness.MemoryProcedural {
				return api.ErrConflict
			}
		}
	case "INVALIDATE_EDGE":
		if op.TargetEdgeID == "" || op.ValidFrom != nil {
			return api.ErrInvalid
		}
	}
	return nil
}

type priorEdge struct {
	source, target, relation, fact string
	validFrom, ingestedAt          time.Time
	validTo                        sql.NullTime
}

func applyGraph(ctx context.Context, tx *sql.Tx, s harness.Session, agent string, op Operation) error {
	if op.Type == "UPSERT_ENTITY" {
		var id string
		err := tx.QueryRowContext(ctx, `INSERT INTO memory_entities AS m(dot_id,scope,agent_id,canonical_name,entity_type,summary,normalized_name,normalized_aliases)
 VALUES($1,$2,NULLIF($3,''),$4,$5,$6,$7,coalesce($8::text[],'{}'))
 ON CONFLICT (dot_id,scope,(coalesce(agent_id,'')),normalized_name) DO UPDATE SET
 canonical_name=excluded.canonical_name,entity_type=excluded.entity_type,
 normalized_aliases=CASE WHEN cardinality(excluded.normalized_aliases)>0 THEN excluded.normalized_aliases
   WHEN `+entityMetadataCurrent+` THEN m.normalized_aliases ELSE '{}'::text[] END,
 summary=coalesce(nullif(excluded.summary,''),CASE WHEN `+entityMetadataCurrent+` THEN m.summary ELSE '' END),
 updated_at=clock_timestamp() RETURNING id`,
			s.DotID, op.Scope, agent, op.CanonicalName, op.EntityType, op.Summary, normalizedEntityName(op.CanonicalName), pq.Array(op.Aliases)).Scan(&id)
		if err != nil {
			return err
		}
		vector, err := vectorParam(op.Embedding)
		if err != nil {
			return err
		}
		if vector == nil || len(op.Embedding) != 1536 {
			_, err = tx.ExecContext(ctx, `DELETE FROM memory_entity_vectors WHERE entity_id=$1`, id)
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO memory_entity_vectors(entity_id,embedding)
 VALUES($1,l2_normalize($2::vector)::halfvec) ON CONFLICT(entity_id) DO UPDATE SET embedding=excluded.embedding`, id, vector)
		return err
	}
	var old priorEdge
	if op.TargetEdgeID != "" {
		err := tx.QueryRowContext(ctx, `SELECT source_entity_id,target_entity_id,relation,fact,valid_from,valid_to,ingested_at FROM memory_edges
 WHERE id=$1 AND dot_id=$2 AND scope=$3 AND agent_id IS NOT DISTINCT FROM NULLIF($4,'') AND invalidated_at IS NULL FOR UPDATE`,
			op.TargetEdgeID, s.DotID, op.Scope, agent).Scan(&old.source, &old.target, &old.relation, &old.fact, &old.validFrom, &old.validTo, &old.ingestedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return api.ErrConflict
		}
		if err != nil {
			return err
		}
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return err
	}
	// A backwards clock adjustment must not split the successor's ingest
	// timestamp from its predecessor's invalidation timestamp.
	if old.ingestedAt.After(now) {
		now = old.ingestedAt
	}
	transition := now
	if old.validFrom.After(transition) {
		transition = old.validFrom
	}
	if op.Type == "INVALIDATE_EDGE" {
		if op.ValidTo != nil {
			transition = *op.ValidTo
		}
		return closeEdge(ctx, tx, s, agent, op, old, transition, now, "")
	}
	var source, target string
	err := tx.QueryRowContext(ctx, `SELECT a.id,b.id FROM memory_entities a JOIN memory_entities b
 ON a.dot_id=b.dot_id AND a.scope=b.scope AND a.agent_id IS NOT DISTINCT FROM b.agent_id
 WHERE a.dot_id=$1 AND a.scope=$2 AND a.agent_id IS NOT DISTINCT FROM NULLIF($3,'')
 AND a.normalized_name=$4 AND b.normalized_name=$5`, s.DotID, op.Scope, agent,
		normalizedEntityName(op.SourceEntity), normalizedEntityName(op.TargetEntity)).Scan(&source, &target)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrConflict
	}
	if err != nil {
		return err
	}
	if op.ValidFrom != nil {
		transition = *op.ValidFrom
	}
	if op.ValidTo != nil && op.ValidTo.Before(transition) {
		// An explicitly supplied end date may describe an already ended fact.
		// Require its start date in that case rather than guessing it.
		return api.ErrInvalid
	}
	if op.TargetEdgeID != "" {
		if source != old.source || op.Relation != old.relation || transition.Before(old.validFrom) {
			return api.ErrConflict
		}
		if target == old.target && op.Content == old.fact && op.ValidFrom == nil && op.ValidTo == nil {
			return nil
		}
	}
	var sourceMemoryID string
	err = tx.QueryRowContext(ctx, `SELECT id FROM memories WHERE dot_id=$1 AND scope=$2
 AND agent_id IS NOT DISTINCT FROM NULLIF($3,'') AND memory_kind='SEMANTIC' AND superseded_at IS NULL
	AND CASE WHEN $4='' THEN content=$5 ELSE id=$4::uuid END ORDER BY id LIMIT 1`,
		s.DotID, op.Scope, agent, op.SourceMemoryID, op.Content).Scan(&sourceMemoryID)
	if errors.Is(err, sql.ErrNoRows) && op.SourceMemoryID != "" {
		return api.ErrConflict
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var successor string
	err = tx.QueryRowContext(ctx, `SELECT id FROM memory_edges WHERE dot_id=$1 AND scope=$2
 AND agent_id IS NOT DISTINCT FROM NULLIF($3,'') AND source_entity_id=$4 AND target_entity_id=$5 AND relation=$6 AND fact=$7
 AND invalidated_at IS NULL AND id IS DISTINCT FROM NULLIF($8,'')::uuid
 AND ($9::timestamptz IS NULL OR valid_from=$9) AND valid_to IS NOT DISTINCT FROM $10::timestamptz ORDER BY id LIMIT 1`,
		s.DotID, op.Scope, agent, source, target, op.Relation, op.Content, op.TargetEdgeID, op.ValidFrom, op.ValidTo).Scan(&successor)
	if errors.Is(err, sql.ErrNoRows) {
		err = tx.QueryRowContext(ctx, `INSERT INTO memory_edges(dot_id,scope,agent_id,source_entity_id,target_entity_id,relation,fact,
 valid_from,valid_to,ingested_at,source_memory_id,source_session_id) VALUES($1,$2,NULLIF($3,''),$4,$5,$6,$7,$8,$9,$10,NULLIF($11,'')::uuid,$12) RETURNING id`,
			s.DotID, op.Scope, agent, source, target, op.Relation, op.Content, transition, op.ValidTo, now, sourceMemoryID, s.ID).Scan(&successor)
	}
	if err != nil || op.TargetEdgeID == "" {
		return err
	}
	return closeEdge(ctx, tx, s, agent, op, old, transition, now, successor)
}

func closeEdge(ctx context.Context, tx *sql.Tx, s harness.Session, agent string, op Operation, old priorEdge, transition, now time.Time, successor string) error {
	if transition.Before(old.validFrom) {
		return api.ErrConflict
	}
	if old.validTo.Valid && old.validTo.Time.Before(transition) {
		transition = old.validTo.Time
	}
	return one(tx.ExecContext(ctx, `UPDATE memory_edges SET valid_to=$5,invalidated_at=$6,superseded_by_id=NULLIF($7,'')::uuid
 WHERE id=$1 AND dot_id=$2 AND scope=$3 AND agent_id IS NOT DISTINCT FROM NULLIF($4,'') AND invalidated_at IS NULL`,
		op.TargetEdgeID, s.DotID, op.Scope, agent, transition, now, successor))
}
