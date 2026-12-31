package memory

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lib/pq"
)

const (
	maxGraphNodes = 256
	maxGraphEdges = 512
)

// A graph fact can be recalled without appearing in the top-ranked documents.
// Check the source before expanding either hop, including in history mode.
const edgeEvidence = `m.forgotten_at IS NULL AND (m.source_memory_id IS NULL OR EXISTS (
 SELECT 1 FROM memories f WHERE f.id=m.source_memory_id AND f.dot_id=m.dot_id
 AND f.scope=m.scope AND f.agent_id IS NOT DISTINCT FROM m.agent_id
 AND f.forgotten_at IS NULL AND ($9 OR f.superseded_at IS NULL)))`

// EntityMetadataCurrentSQL is shared by Studio and graph recall (entity alias
// m). A shared endpoint may still have other good edges. Preserve its name
// but wait for fresh evidence before reusing derived metadata or vectors.
const EntityMetadataCurrentSQL = `NOT EXISTS (SELECT FROM memory_edges gone
 WHERE gone.dot_id=m.dot_id AND (gone.source_entity_id=m.id OR gone.target_entity_id=m.id)
 AND (gone.forgotten_at>=m.updated_at OR (gone.invalidated_at>=m.updated_at AND EXISTS (
   SELECT FROM memories f WHERE f.dot_id=gone.dot_id AND f.id=gone.source_memory_id
   AND f.retraction_reason IN ('owner_correction','duplicate') AND f.superseded_at IS NOT NULL))))`

const entityMetadataCurrent = EntityMetadataCurrentSQL

const retainedEntity = `(` + entityMetadataCurrent + ` OR EXISTS (SELECT FROM memory_edges kept
 WHERE kept.dot_id=m.dot_id AND kept.forgotten_at IS NULL
 AND (kept.source_entity_id=m.id OR kept.target_entity_id=m.id)))`

const edgeRange = `($11::text='' OR
 ($11='valid' AND m.valid_from<$13::timestamptz AND (m.valid_to IS NULL OR m.valid_to>$12::timestamptz)) OR
 ($11='recorded' AND m.ingested_at>=$12 AND m.ingested_at<$13) OR
 ($11='evidence' AND EXISTS (SELECT 1 FROM memories f JOIN sessions ss ON ss.id=f.source_session_id AND ss.dot_id=f.dot_id
   JOIN session_events ev ON ev.session_id=ss.id AND ev.seq_no BETWEEN f.source_start_seq AND f.source_end_seq
   WHERE f.id=m.source_memory_id AND f.dot_id=m.dot_id AND ev.created_at>=$12 AND ev.created_at<$13)))`

// Apply the same visibility expression to edges and both endpoints before
// expanding either direction. A visible edge cannot bridge a hidden entity.
const graphNeighborhood = `WITH owner AS (` + authorized + ` AND s.dot_id=$10),
 terms AS (SELECT string_agg(q, ' | ')::tsquery AS q FROM
   (SELECT DISTINCT plainto_tsquery('simple', t)::text AS q FROM unnest($8::text[]) t) words WHERE q<>''),
 seed_entities AS NOT MATERIALIZED (
   SELECT m.id,m.canonical_name,m.normalized_name,
     CASE WHEN ` + entityMetadataCurrent + ` THEN m.summary ELSE '' END AS summary,
     CASE WHEN ` + entityMetadataCurrent + ` THEN m.normalized_aliases ELSE '{}'::text[] END AS normalized_aliases
   FROM owner JOIN memory_entities m ON m.dot_id=owner.dot_id CROSS JOIN terms
   WHERE ` + memoryVisibility + ` AND ` + retainedEntity + `
     AND (m.normalized_name=ANY($7::text[]) OR m.normalized_aliases && $7::text[] OR to_tsvector('simple', m.canonical_name || ' ' || m.summary) @@ terms.q)
 ),
 seed_matches AS (
   SELECT m.id, (m.normalized_name=ANY($7::text[]) OR m.normalized_aliases && $7::text[]) AS exact,
     array_to_string(ARRAY(SELECT alias FROM unnest(m.normalized_aliases) alias WHERE alias=ANY($7::text[]) LIMIT 16),' ') AS aliases,
     ts_rank_cd(to_tsvector('simple', m.canonical_name || ' ' || m.summary), terms.q) AS rank
   FROM seed_entities m CROSS JOIN terms
   WHERE
     (m.normalized_name=ANY($7::text[]) OR m.normalized_aliases && $7::text[] OR to_tsvector('simple', m.canonical_name || ' ' || m.summary) @@ terms.q)
   ORDER BY exact DESC, rank DESC NULLS LAST, m.id LIMIT 16
 ),
 -- Never expand weak semantic neighbors when a name or alias matched.
 semantic_seeds AS (
   SELECT candidate.id FROM owner CROSS JOIN LATERAL (
     SELECT m.id, v.embedding <=> l2_normalize($14::vector)::halfvec AS distance
     FROM memory_entities m JOIN memory_entity_vectors v ON v.entity_id=m.id
     WHERE m.dot_id=owner.dot_id AND ` + memoryVisibility + ` AND ` + entityMetadataCurrent + ` AND $14::vector IS NOT NULL
     ORDER BY distance LIMIT 4
   ) candidate WHERE candidate.distance<0.3 AND NOT EXISTS (SELECT FROM seed_matches WHERE exact)
 ),
 seeds AS (SELECT id FROM seed_matches WHERE exact OR NOT EXISTS (SELECT 1 FROM seed_matches WHERE exact)
    UNION SELECT id FROM semantic_seeds),
 visible_entities AS NOT MATERIALIZED (
   SELECT m.id,m.dot_id,m.salience FROM owner JOIN memory_entities m ON m.dot_id=owner.dot_id WHERE ` + memoryVisibility + `
 ),
 visible_edges AS NOT MATERIALIZED (
   SELECT m.*,a.salience AS source_salience,b.salience AS target_salience
   FROM owner JOIN memory_edges m ON m.dot_id=owner.dot_id
   JOIN visible_entities a ON a.id=m.source_entity_id AND a.dot_id=m.dot_id
   JOIN visible_entities b ON b.id=m.target_entity_id AND b.dot_id=m.dot_id
   WHERE ` + memoryVisibility + ` AND ` + edgeEvidence + ` AND ` + edgeRange + ` AND ($9 OR (m.invalidated_at IS NULL
     AND m.valid_from<=statement_timestamp() AND (m.valid_to IS NULL OR m.valid_to>statement_timestamp())))
 ),
 hop1 AS (
   SELECT DISTINCT candidate.* FROM seeds s CROSS JOIN LATERAL (
     SELECT e.* FROM visible_edges e WHERE e.source_entity_id=s.id OR e.target_entity_id=s.id
     ORDER BY e.invalidated_at DESC NULLS FIRST,e.weight DESC,e.id LIMIT 16
   ) candidate
 ),
 frontier AS (
   (SELECT source_entity_id AS id FROM hop1 UNION SELECT target_entity_id FROM hop1)
   EXCEPT SELECT id FROM seeds
 ),
 hop2 AS (
   SELECT DISTINCT candidate.* FROM (SELECT id FROM frontier ORDER BY id LIMIT 128) f CROSS JOIN LATERAL (
     SELECT e.* FROM visible_edges e WHERE e.source_entity_id=f.id OR e.target_entity_id=f.id
     ORDER BY e.invalidated_at DESC NULLS FIRST,e.weight DESC,e.id LIMIT 16
   ) candidate
 ),
 edges AS (
   SELECT 1 AS hop, h.* FROM hop1 h
   UNION ALL SELECT 2, h.* FROM hop2 h WHERE NOT EXISTS (SELECT 1 FROM hop1 WHERE hop1.id=h.id)
 )
 SELECT id,scope,coalesce(agent_id,''),source_entity_id,target_entity_id,fact,weight,
   source_salience,target_salience,valid_from,valid_to,ingested_at,invalidated_at,
   coalesce((SELECT successor.id::text FROM visible_edges successor WHERE successor.id=edges.superseded_by_id),''),
   coalesce(source_memory_id::text,''),coalesce(source_session_id::text,''),
   EXISTS(SELECT 1 FROM seeds WHERE seeds.id=edges.source_entity_id),
   EXISTS(SELECT 1 FROM seeds WHERE seeds.id=edges.target_entity_id),
   coalesce((SELECT string_agg(aliases,' ' ORDER BY id) FROM seed_matches
             WHERE id IN (edges.source_entity_id,edges.target_entity_id) AND aliases<>''),'')
 FROM edges ORDER BY hop,invalidated_at DESC NULLS FIRST,weight DESC,id LIMIT 512`

type graphEdge struct {
	memory       harness.Memory
	sourceID     string
	targetID     string
	weight       float64
	sourceWeight float64
	targetWeight float64
	sourceSeed   bool
	targetSeed   bool
	aliases      string
}

type rankedMemory struct {
	harness.Memory
	rrf      float64
	salience float64
	sourceID string
	vector   float64
	ppr      float64
	aliases  string
	score    float64
}

func graphSeedNames(text string) []string {
	words := strings.Fields(normalizedEntityName(text))
	words = words[:min(len(words), 64)]
	names := make([]string, 0, len(words))
	for i := range words {
		for end := i + 1; end <= min(len(words), i+8); end++ {
			names = append(names, strings.Join(words[i:end], " "))
		}
	}
	// Han aliases can occur inside an unsegmented sentence. Keep the
	// n-gram expansion bounded independently of the input length.
	for _, word := range words {
		chars := []rune(word)
		for i, c := range chars {
			if !unicode.Is(unicode.Han, c) {
				continue
			}
			for j := i + 2; j <= min(i+8, len(chars)); j++ {
				if !unicode.Is(unicode.Han, chars[j-1]) {
					break
				}
				if len(names) >= 512 {
					return names
				}
				names = append(names, string(chars[i:j]))
			}
		}
	}
	return names
}

func recallGraph(ctx context.Context, tx *sql.Tx, s harness.Session, global bool, q Query) ([]rankedMemory, error) {
	text := q.GraphText
	if text == "" {
		text = q.Text
	}
	names := graphSeedNames(text)
	terms := boundedTerms(text)
	names = append(names, terms...)
	var embedding any
	if len(q.Embedding) == 1536 {
		var err error
		embedding, err = vectorParam(q.Embedding)
		if err != nil {
			return nil, err
		}
	}
	if len(names) == 0 && embedding == nil {
		return nil, nil
	}
	args := append(scopeArgs(s, global), pq.Array(names), pq.Array(terms), q.IncludeSupersededHistory, s.DotID)
	args = append(args, rangeArgs(q.Range)...)
	rows, err := tx.QueryContext(ctx, graphNeighborhood, append(args, embedding)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var edges []graphEdge
	var sourceIDs []string
	for rows.Next() {
		e := graphEdge{memory: harness.Memory{Owner: s.Owner, DotID: s.DotID, Kind: harness.MemoryGraph}}
		m := &e.memory
		var ingested time.Time
		var sourceID string
		if err := rows.Scan(&m.ID, &m.Scope, &m.AgentID, &e.sourceID, &e.targetID, &m.Fact, &e.weight,
			&e.sourceWeight, &e.targetWeight, &m.ValidFrom, &m.ValidTo, &ingested, &m.InvalidatedAt,
			&m.SupersededByID, &sourceID, &m.SourceSessionID, &e.sourceSeed, &e.targetSeed, &e.aliases); err != nil {
			return nil, err
		}
		m.IngestedAt = &ingested
		m.SupersededAt = m.InvalidatedAt
		edges = append(edges, e)
		sourceIDs = append(sourceIDs, sourceID)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	ranked := make([]rankedMemory, 0, len(edges))
	for pos, match := range rankGraph(edges) {
		i := match.index
		e := edges[i]
		ranked = append(ranked, rankedMemory{Memory: e.memory, rrf: reciprocalRank(pos + 1), sourceID: sourceIDs[i], ppr: match.score, aliases: e.aliases})
	}
	return ranked, nil
}

func reciprocalRank(rank int) float64 { return 1 / float64(60+rank) }

type graphNeighbor struct {
	to     int
	weight float64
}

type graphMatch struct {
	index int
	score float64
}

// rankGraph applies personalized PageRank to the bounded undirected
// neighborhood. Direction is retained on the evidence, while recall can reach
// a subject from its object. Redistribute dangling mass to the query seeds.
func rankGraph(edges []graphEdge) []graphMatch {
	nodes := make(map[string]int, maxGraphNodes)
	neighbors := make([][]graphNeighbor, 0, maxGraphNodes)
	seeds := make([]bool, 0, maxGraphNodes)
	totalWeight := make([]float64, maxGraphNodes)
	index := func(id string, seed bool) int {
		if i, exists := nodes[id]; exists {
			seeds[i] = seeds[i] || seed
			return i
		}
		i := len(nodes)
		nodes[id] = i
		neighbors = append(neighbors, nil)
		seeds = append(seeds, seed)
		return i
	}
	positions := make([]int, 0, min(len(edges), maxGraphEdges))
	for i, e := range edges[:min(len(edges), maxGraphEdges)] {
		needed := 0
		if _, ok := nodes[e.sourceID]; !ok {
			needed++
		}
		if _, ok := nodes[e.targetID]; !ok && e.targetID != e.sourceID {
			needed++
		}
		if len(nodes)+needed > maxGraphNodes {
			continue
		}
		a, b := index(e.sourceID, e.sourceSeed), index(e.targetID, e.targetSeed)
		ab := e.weight * max(0.05, e.targetWeight)
		ba := e.weight * max(0.05, e.sourceWeight)
		neighbors[a] = append(neighbors[a], graphNeighbor{b, ab})
		neighbors[b] = append(neighbors[b], graphNeighbor{a, ba})
		totalWeight[a] += ab
		totalWeight[b] += ba
		positions = append(positions, i)
	}
	seedCount := 0
	for _, seed := range seeds {
		if seed {
			seedCount++
		}
	}
	if seedCount == 0 {
		return nil
	}
	current, next := make([]float64, len(seeds)), make([]float64, len(seeds))
	for i, seed := range seeds {
		if seed {
			current[i] = 1 / float64(seedCount)
		}
	}
	const damping = 0.85
	for step := 0; step < 15; step++ {
		clear(next)
		restart := 1 - damping
		for from, adjacent := range neighbors {
			mass := damping * current[from]
			if totalWeight[from] == 0 {
				restart += mass
				continue
			}
			for _, edge := range adjacent {
				next[edge.to] += mass * edge.weight / totalWeight[from]
			}
		}
		for i, seed := range seeds {
			if seed {
				next[i] += restart / float64(seedCount)
			}
		}
		current, next = next, current
	}
	ranked := make([]graphMatch, 0, len(positions))
	for _, i := range positions {
		e := edges[i]
		mass := current[nodes[e.sourceID]] + current[nodes[e.targetID]]
		if mass > 0 {
			ranked = append(ranked, graphMatch{i, mass})
		}
	}
	slices.SortFunc(ranked, func(a, b graphMatch) int {
		switch {
		case a.score > b.score:
			return -1
		case a.score < b.score:
			return 1
		}
		return strings.Compare(edges[a.index].memory.ID, edges[b.index].memory.ID)
	})
	return ranked
}
