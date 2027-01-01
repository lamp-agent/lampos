package controlrpc

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
)

func (c *Client) ListHistory(ctx context.Context, o api.Scope, a string, q evolution.HistoryQuery) ([]evolution.Campaign, error) {
	var rows []evolution.Campaign
	if err := c.call(ctx, request{Action: "history", Owner: o, Agent: a, History: &q}, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func ListCampaigns(ctx context.Context, c evolution.Control, o api.Scope, a, raw string) ([]evolution.Campaign, error) {
	if raw == "" {
		return c.List(ctx, o, a)
	}
	q, err := evolution.ParseHistoryQuery(raw)
	if err != nil || api.IsSystemAgentID(a) {
		return nil, api.ErrInvalid
	}
	return readHistory(ctx, c, o, a, q)
}

// Both local and split gateways use the same creator-only projection. Keep
// mutation text, diagnoses, session IDs and case references out of it.
func readHistory(ctx context.Context, c evolution.Control, o api.Scope, a string, q evolution.HistoryQuery) ([]evolution.Campaign, error) {
	reader, ok := c.(evolution.HistoryReader)
	if !ok {
		return nil, ErrUnavailable
	}
	rows, err := reader.ListHistory(ctx, o, a, q)
	if err != nil {
		return nil, err
	}
	if len(rows) > evolution.HistoryPageSize {
		return nil, ErrUnavailable
	}
	out := make([]evolution.Campaign, 0, len(rows))
	for _, v := range rows {
		if v.AgentID != a || v.History == nil || !v.ValidHistory() {
			return nil, ErrUnavailable
		}
		out = append(out, evolution.Campaign{
			ID: v.ID, AgentID: a, BaselineVersion: v.BaselineVersion, Winner: v.Winner, Status: v.Status, Reason: v.HistoryReason(),
			BusinessFeedbackCount: v.BusinessFeedbackCount, Policy: v.Policy, CreatedAt: v.CreatedAt, UpdatedAt: v.UpdatedAt, History: v.History,
		})
	}
	return out, nil
}
