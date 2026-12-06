package memory

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lib/pq"
)

const (
	maxGraphNodes = 256
	maxGraphEdges = 512
)

// Apply the same visibility expression to edges and both endpoints before
// expanding either direction. A visible edge cannot bridge a hidden entity.
const graphNeighborhood = `WITH owner AS (` + authorized + ` AND s.dot_id=$10),
 terms AS (SELECT string_agg(q, ' | ')::tsquery AS q FROM
   (SELECT DISTINCT plainto_tsquery('simple', t)::text AS q FROM unnest($8::text[]) t) words WHERE q<>''),
 seed_matches AS (
   SELECT m.id, m.normalized_name=ANY($7::text[]) AS exact,
     ts_rank_cd(to_tsvector('simple', m.canonical_name || ' ' || m.summary), terms.q) AS rank
   FROM owner JOIN memory_entities m ON m.dot_id=owner.dot_id CROSS JOIN terms
   WHERE ` + memoryVisibility + ` AND
     (m.normalized_name=ANY($7::text[]) OR to_tsvector('simple', m.canonical_name || ' ' || m.summary) @@ terms.q)
   ORDER BY exact DESC, rank DESC NULLS LAST, m.id LIMIT 16
 ),
 seeds AS (SELECT id FROM seed_matches WHERE exact OR NOT EXISTS (SELECT 1 FROM seed_matches WHERE exact)),
 visible_entities AS NOT MATERIALIZED (
   SELECT m.id,m.dot_id,m.salience FROM owner JOIN memory_entities m ON m.dot_id=owner.dot_id WHERE ` + memoryVisibility + `
 ),
 visible_edges AS NOT MATERIALIZED (
   SELECT m.*,a.salience AS source_salience,b.salience AS target_salience
   FROM owner JOIN memory_edges m ON m.dot_id=owner.dot_id
   JOIN visible_entities a ON a.id=m.source_entity_id AND a.dot_id=m.dot_id
   JOIN visible_entities b ON b.id=m.target_entity_id AND b.dot_id=m.dot_id
   WHERE ` + memoryVisibility + ` AND ($9 OR (m.invalidated_at IS NULL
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
   EXISTS(SELECT 1 FROM seeds WHERE seeds.id=edges.target_entity_id)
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
}

type rankedMemory struct {
	harness.Memory
	rrf      float64
	salience float64
	sourceID string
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
	return names
}

func recallGraph(ctx context.Context, tx *sql.Tx, s harness.Session, global bool, q Query) ([]rankedMemory, error) {
	text := q.GraphText
	if text == "" {
		text = q.Text
	}
	text = text[:min(len(text), 8192)]
	names := graphSeedNames(text)
	if len(names) == 0 {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx, graphNeighborhood,
		append(scopeArgs(s, global), pq.Array(names), pq.Array(boundedTerms(text)), q.IncludeSupersededHistory, s.DotID)...)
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
			&m.SupersededByID, &sourceID, &m.SourceSessionID, &e.sourceSeed, &e.targetSeed); err != nil {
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
	for pos, i := range rankGraph(edges) {
		e := edges[i]
		ranked = append(ranked, rankedMemory{Memory: e.memory, rrf: reciprocalRank(pos + 1), sourceID: sourceIDs[i]})
	}
	return ranked, nil
}

func reciprocalRank(rank int) float64 { return 1 / float64(60+rank) }

type graphNeighbor struct {
	to     int
	weight float64
}

// rankGraph applies personalized PageRank to the bounded undirected
// neighborhood. Direction is retained on the evidence, while recall can reach
// a subject from its object. Redistribute dangling mass to the query seeds.
func rankGraph(edges []graphEdge) []int {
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
	edgeScore := func(i int) float64 {
		e := edges[i]
		return current[nodes[e.sourceID]] + current[nodes[e.targetID]]
	}
	return slices.DeleteFunc(slices.SortedStableFunc(slices.Values(positions), func(i, j int) int {
		a, b := edgeScore(i), edgeScore(j)
		switch {
		case a > b:
			return -1
		case a < b:
			return 1
		}
		return strings.Compare(edges[i].memory.ID, edges[j].memory.ID)
	}), func(i int) bool { return edgeScore(i) == 0 })
}
