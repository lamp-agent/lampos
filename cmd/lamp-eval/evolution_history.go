package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

type historyReport struct {
	Source        string            `json:"source"`
	Days          int               `json:"days"`
	AsOf          time.Time         `json:"as_of"`
	CampaignCount int               `json:"campaign_count"`
	ProposalCount int               `json:"proposal_count"`
	Training      changeCounts      `json:"training"`
	Holdout       changeCounts      `json:"holdout"`
	Anchor        changeCounts      `json:"anchor"`
	Campaigns     []historyCampaign `json:"campaigns"`
}

type changeCounts struct {
	Improved  int `json:"improved"`
	Regressed int `json:"regressed"`
	Unchanged int `json:"unchanged"`
	Withheld  int `json:"withheld"`
	Missing   int `json:"missing"`
}

type historyCampaign struct {
	Sequence       int                        `json:"sequence"`
	CreatedAt      time.Time                  `json:"created_at"`
	Baseline       int                        `json:"baseline_version"`
	Winner         *int                       `json:"winning_version"`
	Status         string                     `json:"rollout_status"`
	Reason         *string                    `json:"reason"`
	ManualRollback *bool                      `json:"manual_rollback"`
	Business       *wire.BusinessOutcomeTrial `json:"business_receipts"`
	Candidates     []historyCandidate         `json:"candidates"`
}

type historyCandidate struct {
	Ordinal  int            `json:"ordinal"`
	Version  *int           `json:"candidate_version"`
	Gate     string         `json:"gate_verdict"`
	Training *historyChange `json:"training"`
	Holdout  *historyChange `json:"holdout"`
	Anchor   *historyChange `json:"anchor"`
}

type historyChange struct {
	wire.HistoryPair
	Result      string   `json:"result"`
	PassedDelta *int     `json:"passed_delta"`
	TokenDelta  *int64   `json:"token_delta"`
	P95DeltaMS  *float64 `json:"p95_delta_ms"`
}

func (counts *changeCounts) add(pair *wire.HistoryPair) *historyChange {
	if pair == nil {
		counts.Missing++
		return nil
	}
	change := &historyChange{HistoryPair: *pair}
	b, c := pair.Baseline, pair.Candidate
	if b == nil || c == nil {
		counts.Withheld++
		change.Result = "withheld"
		return change
	}
	passed, tokens, ms := c.Passed-b.Passed, c.Tokens-b.Tokens, c.P95MS-b.P95MS
	change.PassedDelta, change.TokenDelta, change.P95DeltaMS = &passed, &tokens, &ms
	switch {
	case passed > 0:
		counts.Improved++
		change.Result = "improved"
	case passed < 0:
		counts.Regressed++
		change.Result = "regressed"
	default:
		counts.Unchanged++
		change.Result = "unchanged"
	}
	return change
}

var invalidHistory = errors.New("invalid or incomplete evolution history page")

// Every admitted campaign is kept. Compare each proposal to its own control,
// not to the last winner or to a campaign graded against another suite.
func (r *historyReport) project(rows []wire.Campaign, agent string) error {
	slices.SortFunc(rows, func(a, b wire.Campaign) int {
		if cmp := a.CreatedAt.Compare(b.CreatedAt); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.ID, b.ID)
	})
	r.Campaigns = []historyCampaign{}
	seen := make(map[string]bool, len(rows))
	since := r.AsOf.Add(-time.Duration(r.Days) * 24 * time.Hour)
	for _, row := range rows {
		if !row.ValidHistory() || row.AgentID != agent || seen[row.ID] {
			return invalidHistory
		}
		seen[row.ID] = true
		if r.Source == "export" && (row.CreatedAt.Before(since) || row.CreatedAt.After(r.AsOf)) {
			continue
		}
		r.CampaignCount++
		c := historyCampaign{Sequence: r.CampaignCount, CreatedAt: row.CreatedAt.UTC(), Baseline: row.BaselineVersion, Status: row.Status,
			ManualRollback: row.History.ManualRollback, Business: row.History.BusinessReceipts, Candidates: []historyCandidate{}}
		if row.Winner > 0 {
			c.Winner = &row.Winner
		}
		if reason := row.HistoryReason(); reason != "" {
			c.Reason = &reason
		}
		for _, p := range row.History.Candidates {
			item := historyCandidate{Ordinal: p.Ordinal, Gate: p.Verdict, Training: r.Training.add(p.Training),
				Holdout: r.Holdout.add(p.Holdout), Anchor: r.Anchor.add(p.Anchor)}
			if p.Version > 0 {
				item.Version = &p.Version
			}
			if item.Gate == "" {
				item.Gate = "unknown"
			}
			c.Candidates = append(c.Candidates, item)
			r.ProposalCount++
		}
		r.Campaigns = append(r.Campaigns, c)
	}
	return nil
}

func readHistoryPage(reader io.Reader) ([]wire.Campaign, error) {
	var rows []wire.Campaign
	raw, err := readBounded(reader, 16<<20)
	if err != nil || json.Unmarshal(raw, &rows) != nil || rows == nil {
		return nil, invalidHistory
	}
	return rows, nil
}

func historyFromGateway(ctx context.Context, origin, agent string, days int) ([]wire.Campaign, error) {
	client, err := gatewayClient(origin)
	if err != nil {
		return nil, err
	}
	defer client.client.CloseIdleConnections()
	endpoint := fmt.Sprintf("%s/v1/agent-api/agents/%s/evolution/campaigns?history_days=%d", client.origin, agent, days)
	next := endpoint
	var all []wire.Campaign
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, next, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+client.token)
		resp, err := client.client.Do(req)
		if err != nil {
			return nil, errors.New("evolution history request failed")
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return nil, fmt.Errorf("evolution history: gateway returned HTTP %d", resp.StatusCode)
		}
		rows, err := readHistoryPage(resp.Body)
		resp.Body.Close()
		if err != nil || len(rows) > wire.HistoryPageSize {
			return nil, invalidHistory
		}
		for _, row := range rows {
			if !row.ValidHistory() || row.AgentID != agent {
				return nil, invalidHistory
			}
			if len(all) > 0 {
				last := all[len(all)-1]
				if row.CreatedAt.After(last.CreatedAt) || row.CreatedAt.Equal(last.CreatedAt) && row.ID >= last.ID {
					return nil, invalidHistory
				}
			}
			all = append(all, row)
		}
		if len(rows) < wire.HistoryPageSize {
			return all, nil
		}
		next = endpoint + "&before=" + all[len(all)-1].ID
	}
}

func evolutionHistory(ctx context.Context, args []string, out, log io.Writer) error {
	f := flags("evolution history", log)
	origin := f.String("gateway", "http://127.0.0.1:8080", "gateway origin authenticated with LAMP_EVAL_TOKEN")
	agent := f.String("agent-id", "", "creator-owned Agent")
	days := f.Int("days", 30, "campaign creation window in 24-hour days (1 to 30)")
	file := f.String("file", "", "offline JSON array of authorized history rows")
	asOf := f.String("as-of", "", "RFC3339 window end for an offline export")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || !api.ValidAgentID(*agent) || api.IsSystemAgentID(*agent) || *days < 1 || *days > 30 || (*file == "") != (*asOf == "") {
		return errors.New("history requires a personal Agent, 1 to 30 days, and both --file and --as-of for offline use")
	}
	var rows []wire.Campaign
	var err error
	report := historyReport{Days: *days, Source: "gateway", AsOf: time.Now().UTC()}
	if *file != "" {
		report.Source = "export"
		t, parseErr := time.Parse(time.RFC3339, *asOf)
		if parseErr != nil {
			return errors.New("invalid --as-of timestamp")
		}
		report.AsOf = t.UTC()
		in, openErr := os.Open(*file)
		if openErr != nil {
			return errors.New("cannot open history export")
		}
		defer in.Close()
		rows, err = readHistoryPage(in)
	} else {
		rows, err = historyFromGateway(ctx, *origin, *agent, *days)
	}
	if err != nil {
		return err
	}
	if err := report.project(rows, *agent); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}
