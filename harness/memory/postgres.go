package memory

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lib/pq"
	"go.opentelemetry.io/otel/attribute"
)

type Postgres struct{ DB *sql.DB }

func (p Postgres) HasVectors(ctx context.Context, s harness.Session, global, history bool) (bool, error) {
	var present bool
	err := p.DB.QueryRowContext(ctx, `WITH owner AS (`+authorized+` AND s.dot_id=$8)
 SELECT EXISTS(SELECT 1 FROM memories m JOIN owner ON m.dot_id=owner.dot_id
 WHERE m.forgotten_at IS NULL AND m.embedding IS NOT NULL AND ($7 OR m.superseded_at IS NULL) AND `+memoryVisibility+`)
 OR EXISTS (SELECT 1 FROM memory_entities m JOIN owner ON m.dot_id=owner.dot_id
 JOIN memory_entity_vectors v ON v.entity_id=m.id WHERE `+memoryVisibility+` AND `+entityMetadataCurrent+`)`,
		append(scopeArgs(s, global), history, s.DotID)...).Scan(&present)
	return present, err
}

// The effective profile may further narrow the current blueprint; both must
// authorize a read. Group rooms cannot read a participant's personal facts.
const authorized = `SELECT u.id AS uid,s.dot_id,s.last_weaved_seq_no,coalesce(s.active_head_seq_no,s.last_seq_no) AS active_head
 FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
 JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=s.agent_id AND b.enabled
 JOIN agent_definitions a ON a.id=s.agent_id AND a.status='ACTIVE'
 JOIN agent_versions v ON v.agent_id=a.id AND v.version=a.latest_version
 WHERE u.tenant_id=$1 AND u.subject=$2 AND s.id=$3 AND s.agent_id=$4 AND a.latest_version=$5
 AND NOT u.erasing AND s.status='ACTIVE' AND s.topology='DIRECT' AND v.memory_policy<>'NONE'
 AND (NOT $6 OR v.memory_policy='GLOBAL_AND_AGENT')
 AND (a.visibility='SYSTEM' OR a.owner_user_id=u.id OR (a.visibility='PUBLIC' AND EXISTS(SELECT 1 FROM users creator WHERE creator.id=a.owner_user_id AND creator.tenant_id=u.tenant_id)))
 AND (s.app_id IS NULL OR EXISTS (SELECT 1 FROM tenant_apps app WHERE app.id=s.app_id AND app.status='ACTIVE' AND app.allowed_agent_ids ? s.agent_id))`

func scopeArgs(s harness.Session, global bool) []any {
	hash := sha256.Sum256([]byte(s.Owner.TenantID))
	return []any{hash[:], s.Owner.UserID, s.ID, s.AgentID, s.AgentVersion, global}
}

func (p Postgres) ReadCore(ctx context.Context, s harness.Session, global bool) ([]CoreBlock, error) {
	rows, err := p.DB.QueryContext(ctx, `WITH owner AS (`+authorized+` AND s.dot_id=$7)
 SELECT CASE WHEN c.agent_id IS NULL THEN 'USER_GLOBAL' ELSE 'AGENT_SCOPED' END,c.content,c.version,c.token_count
 FROM owner JOIN user_core_memory_blocks c ON c.user_id=owner.uid
 WHERE ($6 AND c.agent_id IS NULL) OR c.agent_id=$4 ORDER BY c.agent_id NULLS FIRST`,
		append(scopeArgs(s, global), s.DotID)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []CoreBlock
	for rows.Next() {
		var b CoreBlock
		if err := rows.Scan(&b.Scope, &b.Content, &b.Version, &b.TokenCount); err != nil {
			return nil, err
		}
		result = append(result, b)
	}
	return result, rows.Err()
}

// RecallEpisodes uses only matching digests of this session's active, locally
// authored lineage. A rewind must never expose a digest from the discarded tail.
// Drop a digest when its sources overlap a retired fact, even if it paraphrases
// the fact. Also check the text for copied facts without a source range.
func (p Postgres) RecallEpisodes(ctx context.Context, s harness.Session, global bool, text string) ([]string, error) {
	terms := boundedTerms(text)
	if len(terms) == 0 {
		return nil, nil
	}
	rows, err := p.DB.QueryContext(ctx, `WITH owner AS (`+authorized+` AND s.dot_id=$7 AND s.lineage_revision=$8),
 terms AS (SELECT DISTINCT plainto_tsquery('simple',t) AS q FROM unnest($9::text[]) t)
 SELECT e.content FROM owner JOIN sessions s ON s.dot_id=owner.dot_id AND s.id=$3
 JOIN episodic_digests e ON e.session_id=s.id JOIN terms ON e.search_tokens @@ terms.q
 WHERE e.end_seq<=owner.active_head AND octet_length(e.content)<=1024
 AND NOT EXISTS (SELECT 1 FROM memories f WHERE f.dot_id=owner.dot_id
    AND (f.forgotten_at IS NOT NULL OR f.superseded_at IS NOT NULL)
    AND ((f.source_session_id=s.id AND f.source_start_seq<=e.end_seq AND f.source_end_seq>=e.start_seq)
      OR strpos(regexp_replace(lower(e.content),'[[:space:]]+',' ','g'),
                nullif(rtrim(btrim(regexp_replace(lower(f.content),'[[:space:]]+',' ','g')),'.。'),''))>0))
 AND (e.start_seq>=s.tail_start_seq_no OR EXISTS (
    SELECT 1 FROM session_event_segments g WHERE g.view_session_id=s.id AND g.source_session_id=s.id
      AND e.start_seq>=g.first_seq AND e.end_seq<=g.last_seq))
 GROUP BY e.session_id,e.start_seq,e.end_seq ORDER BY sum(ts_rank_cd(e.search_tokens,terms.q)) DESC,e.end_seq DESC LIMIT 2`,
		append(scopeArgs(s, global), s.DotID, s.LineageRevision, pq.Array(terms))...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var episodes []string
	for rows.Next() {
		var episode string
		if err := rows.Scan(&episode); err != nil {
			return nil, err
		}
		episodes = append(episodes, episode)
	}
	return episodes, rows.Err()
}

func vectorParam(v []float32) (any, error) {
	if len(v) == 0 {
		return nil, nil
	}
	if len(v) > 16000 {
		return nil, api.ErrInvalid
	}
	nonzero := false
	for _, x := range v {
		if math.IsInf(float64(x), 0) || math.IsNaN(float64(x)) {
			return nil, api.ErrInvalid
		}
		nonzero = nonzero || x != 0
	}
	if !nonzero {
		return nil, nil
	}
	b, e := json.Marshal(v)
	return string(b), e
}

// Direct saves from earlier releases can lack normalized_search. Match
// multibyte spans in those rows while keeping indexed lookups independent.
const lexicalRanking = `terms AS (SELECT t,plainto_tsquery('simple',t) q FROM unnest($7::text[]) t),
 matches AS (
   SELECT id,valid_from,ts_rank_cd(search_tokens,q) weight FROM docs JOIN terms ON search_tokens @@ q
   UNION ALL
   SELECT id,valid_from,0.1 FROM docs JOIN terms ON octet_length(t)>length(t)
     AND normalized_search='' AND strpos(lower(content),t)>0 AND NOT search_tokens @@ q
 ),
 lex AS (SELECT id,row_number() OVER(ORDER BY score DESC,valid_from DESC,id) r FROM
 (SELECT id,valid_from,sum(weight) score FROM matches GROUP BY id,valid_from) scored ORDER BY r LIMIT 100)`

const memoryVisibility = `(($6 AND m.scope='USER_GLOBAL') OR (m.scope='AGENT_SCOPED' AND m.agent_id=$4))`

func rangeArgs(r *harness.MemoryRange) []any {
	if r == nil {
		return []any{"", nil, nil}
	}
	return []any{r.Axis, r.From, r.Until}
}

// Filter every ranking branch before its LIMIT. Search the authorized
// evidence range of the fact, never unrelated messages from the session.
const factRange = `($13::text='' OR
 ($13='valid' AND m.valid_from<$15::timestamptz AND (m.superseded_at IS NULL OR m.superseded_at>$14::timestamptz)) OR
 ($13='recorded' AND m.created_at>=$14 AND m.created_at<$15) OR
 ($13='evidence' AND EXISTS (SELECT 1 FROM session_events ev JOIN sessions ss ON ss.id=ev.session_id
   WHERE ss.dot_id=m.dot_id AND ev.session_id=m.source_session_id AND ev.seq_no BETWEEN m.source_start_seq AND m.source_end_seq
     AND ev.created_at>=$14 AND ev.created_at<$15)))`

// Materializing the single authorized owner configures the index scan before
// its correlated LIMIT runs. The settings expire with this SQL statement's
// transaction. pgvector 0.7 scans a wider candidate list when filtering;
// 0.8+ can continue traversing the index until enough visible facts match.
const indexedRecall = `WITH owner AS MATERIALIZED (
 SELECT dot_id, CASE WHEN current_setting('hnsw.iterative_scan', true) IS NULL
   THEN set_config('hnsw.ef_search','400',true)
   ELSE set_config('hnsw.iterative_scan','relaxed_order',true) END
 FROM (` + authorized + ` AND s.dot_id=$12) a),
 docs AS NOT MATERIALIZED (
 SELECT m.id,m.valid_from,m.search_tokens,m.normalized_search,m.content FROM owner JOIN memories m ON m.dot_id=owner.dot_id
 WHERE ` + memoryVisibility + ` AND m.forgotten_at IS NULL AND m.superseded_at IS NULL AND ` + factRange + `),
 nearest AS MATERIALIZED (
 SELECT candidate.* FROM owner CROSS JOIN LATERAL (
   SELECT m.id,m.embedding_hnsw <=> l2_normalize($8::vector)::halfvec AS distance
   FROM memories m WHERE m.dot_id=owner.dot_id AND ` + memoryVisibility + `
    AND m.embedding_hnsw IS NOT NULL AND m.forgotten_at IS NULL AND m.superseded_at IS NULL AND ` + factRange + `
   ORDER BY distance LIMIT 100
 ) candidate),
 sem AS (SELECT id,row_number() OVER(ORDER BY distance,id) r FROM nearest WHERE distance<'Infinity'::float8), `

// The graph branch supplies ranked memory references. Join docs before
// scoring, just as for cached lexical IDs. Empty IDs keep graph-only ranks
// in their original positions and are ignored by this join.
const fusedRanking = `,
 graph AS (SELECT d.id,min(i.r) AS r FROM unnest($10::text[]) WITH ORDINALITY AS i(id,r)
           JOIN docs d ON d.id=nullif(i.id,'')::uuid GROUP BY d.id),
 scores AS (SELECT id,sum(1.0/(60+r)) AS score
           FROM (SELECT * FROM lex UNION ALL SELECT * FROM sem UNION ALL SELECT * FROM graph) hits GROUP BY id)`

const indexedResults = fusedRanking + `
 SELECT ` + recallColumns + `,scores.score::float8,m.salience
 FROM scores JOIN memories m USING(id)
 WHERE NOT $9 ORDER BY scores.score*(1+0.0125*m.salience) DESC,m.valid_from DESC,m.id LIMIT $11`

// PrefetchLexical ranks the exact same 100 lexical candidates used by RRF.
// Drafts never need an embedding call and the cache never needs fact content.
func (p Postgres) PrefetchLexical(ctx context.Context, s harness.Session, global bool, text string) ([]string, error) {
	rows, err := p.DB.QueryContext(ctx, `WITH owner AS (`+authorized+` AND s.dot_id=$8),
 docs AS NOT MATERIALIZED (SELECT m.id,m.valid_from,m.search_tokens,m.normalized_search,m.content FROM owner JOIN memories m ON m.dot_id=owner.dot_id
 WHERE `+memoryVisibility+` AND m.forgotten_at IS NULL AND m.superseded_at IS NULL), `+lexicalRanking+` SELECT id FROM lex ORDER BY r`,
		append(scopeArgs(s, global), pq.Array(boundedTerms(text)), s.DotID)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (p Postgres) HybridSearch(ctx context.Context, s harness.Session, global bool, q Query) (result []harness.Memory, err error) {
	start := time.Now()
	ctx, span := telemetry.Start(ctx, "retriever", telemetry.Operation("retriever"))
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(attribute.Float64("lamp.memory.latency_ms", float64(time.Since(start))/float64(time.Millisecond)))
		}
		telemetry.End(span, err)
	}()
	if q.Limit == 0 {
		q.Limit = 12
	}
	if q.Limit < 1 || q.Limit > 50 || q.ProceduralLimit < 0 || q.ProceduralLimit > q.Limit || !q.Range.Valid() {
		return nil, api.ErrInvalid
	}
	lexicalOnly := defcon.Current() >= defcon.CoreSurvival
	if lexicalOnly {
		q.Embedding = nil
		q.Reranker = nil
	}
	v, err := vectorParam(q.Embedding)
	if err != nil {
		return nil, err
	}
	lexical := lexicalRanking
	terms := q.LexicalIDs
	if terms == nil {
		terms = boundedTerms(q.Text)
	} else {
		if len(terms) > 100 || q.IncludeSupersededHistory || q.Range != nil {
			return nil, api.ErrInvalid
		}
		// Even a corrupt cache cannot nominate a document outside docs.
		lexical = `lex AS (SELECT d.id,min(i.r) AS r FROM unnest($7::uuid[]) WITH ORDINALITY AS i(id,r) JOIN docs d ON d.id=i.id GROUP BY d.id)`
	}
	// Keep graph candidates and their fact references on the same authorized
	// snapshot. A concurrent supersession, erase, or grant change cannot mix
	// evidence from different snapshots.
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var graph []rankedMemory
	if !lexicalOnly {
		graph, err = recallGraph(ctx, tx, s, global, q)
		if err != nil {
			return nil, err
		}
	}
	graphIDs := make([]string, 0, len(graph))
	for _, match := range graph {
		graphIDs = append(graphIDs, match.sourceID)
	}
	// Rerank a bounded candidate pool before applying the caller's limit.
	queryLimit := 100
	if lexicalOnly && q.ProceduralLimit == 0 {
		queryLimit = q.Limit
	}
	args := append(scopeArgs(s, global), pq.Array(terms), v, q.IncludeSupersededHistory, pq.Array(graphIDs), queryLimit, s.DotID)
	args = append(args, rangeArgs(q.Range)...)
	var rows *sql.Rows
	if !q.IncludeSupersededHistory && len(q.Embedding) == 1536 && v != nil {
		rows, err = tx.QueryContext(ctx, indexedRecall+lexical+indexedResults, args...)
	} else {
		// History follows the linked versions of matching facts even when the
		// old address shares no query words. Active reads leave docs inlined
		// so cached lexical IDs can still use point lookups.
		docs := "NOT MATERIALIZED"
		if q.IncludeSupersededHistory {
			docs = "MATERIALIZED"
		}
		rows, err = tx.QueryContext(ctx, `WITH RECURSIVE owner AS (`+authorized+` AND s.dot_id=$12),
 docs AS `+docs+` (SELECT m.* FROM owner JOIN memories m ON m.dot_id=owner.dot_id WHERE `+memoryVisibility+` AND m.forgotten_at IS NULL AND ($9 OR superseded_at IS NULL) AND `+factRange+`),
 `+lexical+`,
 sem AS (SELECT id,row_number() OVER(ORDER BY distance,id) r FROM
 (SELECT id, CASE WHEN vector_dims(embedding)=vector_dims($8::vector) THEN embedding <=> $8::vector END distance FROM docs WHERE embedding IS NOT NULL AND $8::vector IS NOT NULL) vectors WHERE distance IS NOT NULL ORDER BY r LIMIT 100)
 `+fusedRanking+`,
 family(id,score) AS (SELECT id,score FROM scores UNION SELECT n.id,f.score FROM family f JOIN docs m ON m.id=f.id JOIN docs n ON n.id=m.superseded_by_id OR n.superseded_by_id=m.id WHERE $9)
 SELECT `+recallColumns+`,ranked.score::float8,m.salience
 FROM (SELECT id,max(score) score FROM family GROUP BY id) ranked JOIN docs m USING(id)
 ORDER BY ranked.score*(1+0.0125*m.salience) DESC,m.valid_from DESC,m.id LIMIT $11`, args...)
	}
	facts, err := scanMemories(s, rows, err)
	if err != nil {
		return nil, err
	}
	citationText := q.GraphText
	if citationText == "" {
		citationText = q.Text
	}
	if err := loadCitations(ctx, tx, s.Owner, citationText, facts, graph); err != nil {
		return nil, err
	}
	// A configured model may be slow. Keep its network call outside the
	// snapshot and check both authorization and deletion epochs on return.
	const generations = `WITH owner AS (` + authorized + ` AND s.dot_id=$7)
 SELECT u.memory_gen,u.memory_forget_gen FROM owner JOIN users u ON u.id=owner.uid`
	var before, after [2]uint64
	var generationArgs []any
	if q.Reranker != nil && !q.SkipAccessTracking && len(facts)+len(graph) > 1 {
		generationArgs = append(scopeArgs(s, global), s.DotID)
		if err := tx.QueryRowContext(ctx, generations, generationArgs...).Scan(&before[0], &before[1]); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	ranked := mergeRecall(ctx, facts, graph, q)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if generationArgs != nil {
		err := p.DB.QueryRowContext(ctx, generations, generationArgs...).Scan(&after[0], &after[1])
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if before != after {
			// Refresh once from current rows, without another inference.
			q.Reranker, q.LexicalIDs = nil, nil
			return p.HybridSearch(ctx, s, global, q)
		}
	}
	ids, scores, accesses := make([]string, 0, len(ranked)), make([]float64, 0, len(ranked)), make([]string, 0, len(ranked))
	for _, candidate := range ranked {
		result = append(result, candidate.Memory)
		ids = append(ids, candidate.ID)
		scores = append(scores, candidate.rrf)
		if candidate.sourceID != "" {
			accesses = append(accesses, candidate.sourceID)
		}
	}
	if span.IsRecording() {
		span.SetAttributes(attribute.Int("lamp.memory.count", len(ids)),
			attribute.StringSlice("lamp.memory.ids", ids),
			attribute.Float64Slice("lamp.memory.rrf_scores", scores))
	}
	if !q.SkipAccessTracking && len(accesses) > 0 && defcon.Current() < defcon.CoreSurvival {
		p.recordAccess(ctx, s, global, accesses)
	}
	return result, nil
}

const memoryColumns = `m.id,m.content,m.scope,coalesce(m.agent_id,''),m.valid_from,m.superseded_at,
 coalesce((SELECT f.id::text FROM memories f WHERE f.id=m.superseded_by_id AND f.dot_id=m.dot_id
           AND f.scope=m.scope AND f.agent_id IS NOT DISTINCT FROM m.agent_id AND f.forgotten_at IS NULL),''),
 coalesce(m.retraction_reason,''),coalesce(m.source_session_id::text,''),coalesce(m.source_start_seq,0),coalesce(m.source_end_seq,0)`

// Refine approximate neighbors against the full-precision vector.
const recallColumns = memoryColumns + `,m.memory_kind,m.created_at,
 CASE WHEN vector_dims(m.embedding)=vector_dims($8::vector)
 THEN greatest(0, least(1, 1-(m.embedding <=> $8::vector))) ELSE 0 END`

func scanMemories(s harness.Session, rows *sql.Rows, err error) ([]rankedMemory, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []rankedMemory
	for rows.Next() {
		m := harness.Memory{Owner: s.Owner, DotID: s.DotID}
		var rrf, salience, vector float64
		err = rows.Scan(&m.ID, &m.Fact, &m.Scope, &m.AgentID, &m.ValidFrom, &m.SupersededAt, &m.SupersededByID, &m.RetractionReason, &m.SourceSessionID, &m.SourceStart, &m.SourceEnd, &m.Kind, &m.IngestedAt, &vector, &rrf, &salience)
		if err != nil {
			return nil, err
		}
		result = append(result, rankedMemory{Memory: m, rrf: rrf, salience: salience, sourceID: m.ID, vector: vector})
	}
	return result, rows.Err()
}

func mergeRecall(ctx context.Context, facts, graph []rankedMemory, q Query) []rankedMemory {
	byID := make(map[string]int, len(facts))
	for i, fact := range facts {
		byID[fact.ID] = i
	}
	for _, edge := range graph {
		if i, ok := byID[edge.sourceID]; ok {
			fact := &facts[i]
			fact.ppr = max(fact.ppr, edge.ppr)
			// Only phrases present in the query and matched against current,
			// authorized entity metadata can support a name in local ranking.
			if edge.aliases != "" && len(fact.aliases)+len(edge.aliases) < 1024 {
				fact.aliases += " " + edge.aliases
			}
			// Historical edges can have independent validity. Collapse the
			// live edge only when its source also covers the same interval.
			sameLiveInterval := fact.SupersededAt == nil && edge.InvalidatedAt == nil && edge.ValidTo == nil &&
				fact.ValidFrom.Equal(edge.ValidFrom) && fact.IngestedAt != nil && edge.IngestedAt != nil &&
				fact.IngestedAt.Equal(*edge.IngestedAt)
			if (!q.IncludeSupersededHistory || sameLiveInterval) && fact.Fact == edge.Fact && fact.Scope == edge.Scope && fact.AgentID == edge.AgentID {
				continue
			}
		}
		facts = append(facts, edge)
	}
	facts = focusMatches(facts, q)
	rerank(ctx, facts, q)
	n := min(q.Limit, len(facts))
	results := facts[:n:n]
	if q.ProceduralLimit > 0 {
		procedures := q.ProceduralLimit
		for _, match := range results {
			if match.Kind == harness.MemoryProcedural {
				procedures--
			}
		}
		for _, match := range facts[n:] {
			if procedures <= 0 {
				break
			}
			if match.Kind == harness.MemoryProcedural {
				results = append(results, match)
				procedures--
			}
		}
	}
	return results
}

// Record one bounded batch for the resulting facts. Contended rows are left
// to the canonical writer and bookkeeping never blocks recall indefinitely.
func (p Postgres) recordAccess(ctx context.Context, s harness.Session, global bool, ids []string) {
	ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, _ = p.DB.ExecContext(ctx, `WITH owner AS MATERIALIZED (`+authorized+` AND s.dot_id=$7
   AND s.traffic_class='LIVE' FOR KEY SHARE OF u SKIP LOCKED),
 touched AS (SELECT m.id FROM owner JOIN memories m ON m.dot_id=owner.dot_id
   WHERE `+memoryVisibility+` AND m.forgotten_at IS NULL AND m.id=ANY($8::uuid[])
   ORDER BY m.id FOR UPDATE OF m SKIP LOCKED)
 UPDATE memories m SET access_count=least(m.access_count::bigint+1,2147483647)::integer,
 last_accessed_at=clock_timestamp() FROM touched WHERE m.id=touched.id`,
		append(scopeArgs(s, global), s.DotID, pq.Array(ids))...)
}

type Lease struct {
	RunID, Owner string
	Epoch        uint64
}

func (p Postgres) locked(ctx context.Context, s harness.Session, global bool, f Lease, work func(*sql.Tx, string, uint64, uint64) error) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var uid, authorizedUID, dot string
	args := scopeArgs(s, global)
	err = tx.QueryRowContext(ctx, `SELECT id FROM users WHERE tenant_id=$1 AND subject=$2 AND NOT erasing FOR NO KEY UPDATE`, args[:2]...).Scan(&uid)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	if err != nil {
		return err
	}
	var cursor, head uint64
	err = tx.QueryRowContext(ctx, authorized+` AND s.traffic_class='LIVE' AND s.lineage_revision=$7 FOR UPDATE OF s FOR SHARE OF b,a,v`, append(args, s.LineageRevision)...).Scan(&authorizedUID, &dot, &cursor, &head)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	if err != nil {
		return err
	}
	if uid != authorizedUID || dot != s.DotID {
		return api.ErrForbidden
	}
	var one int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM agent_runs WHERE id=$1 AND session_id=$2 AND traffic_class='LIVE' AND origin='MEMORY_WEAVE' AND status='RUNNING' AND lease_owner=$3 AND lease_epoch=$4 AND lease_expires_at>clock_timestamp() FOR UPDATE`, f.RunID, s.ID, f.Owner, f.Epoch).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrConflict
	}
	if err != nil {
		return err
	}
	if err = work(tx, uid, cursor, head); err != nil {
		return err
	}
	// A concurrent step can never take this row while it is locked. Check
	// elapsed time as well so a long write cannot commit on an expired lease.
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM agent_runs WHERE id=$1 AND lease_expires_at>clock_timestamp()`, f.RunID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrConflict
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}
