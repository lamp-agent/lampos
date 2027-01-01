package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

// Follow actual parents, never a range of version numbers. Manual revisions,
// revoked versions, other owners and missing or unapproved candidates stop
// the walk. A long chain freezes earlier text rather than extending the read
// inside the admission transaction. Project only the four guidance fields.
const guidanceHistory = `
WITH RECURSIVE lineage(version,parent_version,depth,delta) AS (
    SELECT v.version,v.parent_version,0,NULL::jsonb
    FROM agent_versions v JOIN agent_definitions d ON d.id=v.agent_id
    WHERE v.agent_id=$1 AND v.version=$2 AND d.latest_version=v.version
      AND d.owner_user_id=$3 AND v.lifecycle_state='ACTIVE' AND NOT v.rolled_back
    UNION ALL
    SELECT parent.version,parent.parent_version,l.depth+1,jsonb_build_object(
        'prompt_append',p.mutation_diff->'prompt_append',
        'prompt_guidance',p.mutation_diff->'prompt_guidance',
        'tool_guidance',p.mutation_diff->'tool_guidance',
        'tool_guidance_sections',p.mutation_diff->'tool_guidance_sections')
    FROM lineage l
    JOIN evolution_candidates p ON p.agent_id=$1 AND p.candidate_version=l.version
    JOIN evolution_campaigns c ON c.id=p.campaign_id AND c.agent_id=p.agent_id
      AND c.baseline_version=l.parent_version AND c.winner=l.version
      AND c.status='PROMOTED' AND c.user_id=$3
    JOIN agent_versions parent ON parent.agent_id=p.agent_id AND parent.version=l.parent_version
      AND parent.lifecycle_state='ARCHIVED' AND NOT parent.rolled_back
    WHERE l.depth<64 AND p.gate_verdict='PASSED' AND jsonb_typeof(p.mutation_diff)='object'
)
SELECT v.system_prompt,
    coalesce((SELECT jsonb_object_agg(t->>'name',t->>'description')
        FROM jsonb_array_elements(CASE WHEN jsonb_typeof(v.remote_tools)='array'
            THEN v.remote_tools ELSE '[]'::jsonb END) t
        WHERE t->>'name' IS NOT NULL),'{}'::jsonb),
    (SELECT jsonb_agg(delta ORDER BY depth DESC) FROM lineage WHERE depth>0)
FROM agent_versions v JOIN lineage l ON l.version=v.version
WHERE v.agent_id=$1 AND l.depth>0 ORDER BY l.depth DESC LIMIT 1`

func promotedGuidance(ctx context.Context, q queryer, user, agent string, version int, baseline []byte) (wire.GeneratedGuidance, error) {
	if version <= 1 || api.IsSystemAgentID(agent) {
		return wire.GeneratedGuidance{}, nil
	}
	var prompt string
	var tools, history []byte
	err := q.QueryRowContext(ctx, guidanceHistory, agent, version, user).Scan(&prompt, &tools, &history)
	if errors.Is(err, sql.ErrNoRows) {
		return wire.GeneratedGuidance{}, nil
	}
	if err != nil {
		return wire.GeneratedGuidance{}, err
	}
	return verifiedGuidance(prompt, tools, history, baseline), nil
}

// Mutations from older releases appended plain text without a delimiter
// identifying the author. Only expose a generated suffix if replay against
// the frozen prefix reconstructs the complete current field byte for byte.
func verifiedGuidance(prompt string, tools, history, baseline []byte) wire.GeneratedGuidance {
	var original map[string]string
	var changes []struct {
		Append   string            `json:"prompt_append"`
		Guidance *string           `json:"prompt_guidance"`
		Tools    map[string]string `json:"tool_guidance"`
		Sections map[string]string `json:"tool_guidance_sections"`
	}
	var current struct {
		Prompt string `json:"system_prompt"`
		Tools  []struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"remote_tools"`
	}
	if json.Unmarshal(tools, &original) != nil || json.Unmarshal(history, &changes) != nil || json.Unmarshal(baseline, &current) != nil {
		return wire.GeneratedGuidance{}
	}
	var promptTail string
	tails := map[string]string{}
	for _, change := range changes {
		if change.Guidance != nil {
			// Explicit prompt sections use their existing owner opt-in.
			promptTail = ""
		}
		if v := strings.TrimSpace(change.Append); v != "" {
			promptTail += "\n\n" + v
		}
		for name, value := range change.Tools {
			tails[name] += "\n" + strings.TrimSpace(value)
		}
		for name, value := range change.Sections {
			if value == "" {
				delete(tails, name)
			} else {
				tails[name] = "\n" + value
			}
		}
	}
	var generated wire.GeneratedGuidance
	if prompt != "" && promptTail != "" && prompt+promptTail == current.Prompt {
		generated.AppendedPrompt = strings.TrimPrefix(promptTail, "\n\n")
	}
	for _, tool := range current.Tools {
		name := tool.Name
		if original[name] != "" && tails[name] != "" && original[name]+tails[name] == tool.Description {
			if generated.Tools == nil {
				generated.Tools = map[string]string{}
			}
			generated.Tools[name] = strings.TrimPrefix(tails[name], "\n")
		}
	}
	return generated
}
