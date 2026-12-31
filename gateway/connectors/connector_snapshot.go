package connectors

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/tools/vault"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// This adapter has no public route or tool schema. The model, tool arguments
// and trigger instruction cannot supply an operation, destination or account.
// A real firing and its unchanged trigger must still authorize every read.
type snapshotGrant struct {
	pulse.Snapshot
	firedAt   time.Time
	scope     string
	prepScope string
}

func (c Config) SupportsPulseSnapshots() bool {
	return c.SupportsPulseSnapshotKind(pulse.SnapshotCalendar) || c.SupportsPulseSnapshotKind(pulse.SnapshotGmail)
}

func (c Config) SupportsPulseSnapshotKind(kind string) bool {
	tool, _, _ := (snapshotGrant{Snapshot: pulse.Snapshot{Kind: kind}}).request()
	if c.StorageDriver != "postgres" || tool == "" || slices.Contains(c.ApprovalTools, tool) {
		return false
	}
	// A configured provider may support several scopes. A dedicated
	// read-only account can request any eligible subset at authorization.
	providers, err := connectorProviders(c.Connectors, Roles{Gateway: true}, nil)
	if err != nil || !providers["google"].snapshotEndpoint() {
		return false
	}
	if kind == pulse.SnapshotCalendarPrep {
		scopes := providers["google"].Scopes
		return !slices.Contains(c.ApprovalTools, "gcal_create_event") && slices.Contains(scopes, GoogleScope+"calendar.readonly") &&
			(slices.Contains(scopes, GoogleScope+"calendar.events.owned") || slices.Contains(scopes, GoogleScope+"calendar.events"))
	}
	for _, scope := range providers["google"].Scopes {
		if (pulse.Snapshot{Kind: kind}).RequiredScope([]string{scope}) != "" {
			return true
		}
	}
	return false
}

func (google connectorProvider) snapshotEndpoint() bool {
	return google.Provider == "google" && google.BaseURL == "https://www.googleapis.com" &&
		google.TokenURL == "https://oauth2.googleapis.com/token" && google.AuthorizeURL == "https://accounts.google.com/o/oauth2/v2/auth"
}

func (s *Vault) snapshotGrant(ctx context.Context, revision int64, owner api.Scope, actor identity.Actor) (snapshotGrant, error) {
	var grant snapshotGrant
	var raw, writeScopes []byte
	err := s.storage.db.QueryRowContext(ctx, `SELECT t.snapshot->>'kind', c.id::text, f.fired_at, c.scopes,COALESCE(w.id::text,''),w.scopes
		FROM trigger_firings f JOIN triggers t ON t.id=f.trigger_id
		JOIN agent_runs r ON r.id=f.run_id AND r.session_id=t.session_id
		JOIN sessions s ON s.id=r.session_id AND s.agent_id=t.agent_id AND s.dot_id=r.dot_id
		JOIN users u ON u.id=r.user_id
		JOIN user_oauth_connections c ON c.user_id=u.id AND c.id=(t.snapshot->>'connection_id')::uuid
		LEFT JOIN user_oauth_connections w ON w.user_id=u.id AND w.provider='google' AND w.status='ACTIVE'
            AND w.id=(t.snapshot->>'prep_connection_id')::uuid
        WHERE f.run_id=$1 AND t.session_id=$2 AND t.agent_id=$3 AND t.tenant_id=$4 AND t.user_id=$5
		AND t.actor_id=t.user_id AND t.actor_type='HUMAN' AND t.kind='CRON' AND t.status='ACTIVE' AND t.next_fire_at IS NOT NULL
		AND t.revision=$6 AND (r.input->>'snapshot_revision')=t.revision::text
		AND r.origin='PROACTIVE_CRON' AND r.status='RUNNING' AND r.traffic_class='LIVE'
		AND r.lease_epoch=$7 AND r.lease_expires_at>clock_timestamp() AND r.dot_id=$8
		AND s.status='ACTIVE' AND s.app_id IS NULL AND s.parent_session_id IS NULL AND s.traffic_class='LIVE'
		AND u.tenant_id=sha256(convert_to(t.tenant_id,'UTF8')) AND u.subject=t.user_id AND NOT u.erasing
		AND c.provider='google' AND c.status='ACTIVE'`,
		actor.RunID, actor.SessionID, actor.AgentID, owner.TenantID, owner.UserID, revision, actor.LeaseEpoch, actor.DotID).
		Scan(&grant.Kind, &grant.ConnectionID, &grant.firedAt, &raw, &grant.PrepConnectionID, &writeScopes)
	if errors.Is(err, sql.ErrNoRows) {
		return snapshotGrant{}, api.ErrForbidden
	}
	if err != nil {
		return snapshotGrant{}, connectorDBError(err)
	}
	var scopes []string
	if json.Unmarshal(raw, &scopes) != nil || grant.firedAt.IsZero() {
		return snapshotGrant{}, api.ErrForbidden
	}
	grant.scope = grant.RequiredScope(scopes)
	if grant.scope == "" {
		return snapshotGrant{}, api.ErrForbidden
	}
	if grant.Kind == pulse.SnapshotCalendarPrep {
		if json.Unmarshal(writeScopes, &scopes) != nil {
			return snapshotGrant{}, api.ErrForbidden
		}
		grant.prepScope = pulse.CalendarWriteScope(scopes)
		if grant.prepScope == "" {
			return snapshotGrant{}, api.ErrForbidden
		}
	}
	return grant, nil
}

func (s *Vault) ReadPulseSnapshot(ctx context.Context, revision int64, allowed []string) (json.RawMessage, *api.CalendarObservation, error) {
	var observed *api.CalendarObservation
	if !s.RuntimeEnabled() || s.policy.Agents == nil || s.policy.GuardOrgRole == nil || revision < 1 || harness.UntrustedInterop(ctx) {
		return nil, nil, api.ErrForbidden
	}
	owner, actor, err := identity.BoundPersonalRun(ctx)
	if err != nil || !authn.LiveTicketOwner(owner) || strings.HasPrefix(owner.TenantID, "app.") {
		return nil, nil, api.ErrForbidden
	}
	google := s.providers["google"]
	// A deployment can use a custom relay for attended OAuth. It cannot
	// silently redirect the fixed background reads or their token refresh.
	if !google.snapshotEndpoint() {
		return nil, nil, api.ErrForbidden
	}
	grant, err := s.snapshotGrant(ctx, revision, owner, actor)
	if err != nil {
		return nil, nil, err
	}
	tool, host, call := grant.request()
	if tool == "" || !slices.Contains(allowed, tool) || slices.Contains(s.approvalTools, tool) ||
		grant.Kind == pulse.SnapshotCalendarPrep && (!slices.Contains(allowed, "gcal_create_event") || slices.Contains(s.approvalTools, "gcal_create_event")) {
		return nil, nil, api.ErrForbidden
	}
	req := vault.Request{Owner: owner, SessionID: actor.SessionID, AgentID: actor.AgentID,
		AgentVersion: actor.AgentVersion, ConnectionID: grant.ConnectionID, Provider: "google", Scopes: []string{grant.scope}}
	// The ordinary tool vault remains restricted to user turns. This separate
	// resolver permits only fixed read operations and is unreachable from tools.
	check := func(ctx context.Context, _ vault.Request) ([]string, error) {
		if err := s.policy.GuardOrgRole(ctx, owner, "member"); err != nil {
			return nil, err
		}
		current, err := registry.ResolveSession(ctx, s.policy.Agents, owner, actor.AgentID, actor.SessionID, actor.AgentVersion)
		if err != nil {
			return nil, err
		}
		policy := current.Version.ToolPolicy
		if current.Definition.Status != registry.Active || current.Version.Version != actor.AgentVersion ||
			!slices.Contains(policy.AlwaysLoadedTools, tool) && !slices.Contains(policy.AllowedTools, tool) {
			return nil, api.ErrForbidden
		}
		// One indexed query fences the live run, trigger and grant together.
		live, err := s.snapshotGrant(ctx, revision, owner, actor)
		if err != nil {
			return nil, err
		}
		if live.Snapshot != grant.Snapshot || live.scope != grant.scope || live.prepScope != grant.prepScope || !live.firedAt.Equal(grant.firedAt) {
			return nil, api.ErrForbidden
		}
		if !slices.Contains(policy.ConnectorScopes["google"], grant.scope) {
			return nil, api.ErrForbidden
		}
		if grant.Kind == pulse.SnapshotCalendarPrep &&
			(!slices.Contains(policy.ConnectorScopes["google"], grant.prepScope) ||
				!slices.Contains(policy.AlwaysLoadedTools, "gcal_create_event") && !slices.Contains(policy.AllowedTools, "gcal_create_event")) {
			return nil, api.ErrForbidden
		}
		return policy.ConnectorScopes["google"], nil
	}
	google.BaseURL = host
	sender := Tools{providers: map[string]connectorProvider{"google": google}, client: s.Client}
	var result json.RawMessage
	err = vault.NewResolver(s.storage, check).WithToken(ctx, req, func(ctx context.Context, token []byte) error {
		if grant.Kind == pulse.SnapshotCalendarPrep {
			// Only provider-selected metadata is read in this branch. Neither
			// the token nor change evidence is made available to a model.
			guard := func() error { _, err := check(ctx, req); return err }
			now := grant.firedAt.UTC().Truncate(time.Second)
			calendar, err := sender.calendarIdentity(ctx, token, owner, guard)
			if err != nil {
				return err
			}
			events, err := sender.calendarWindow(ctx, token, calendar, now, now.Add(24*time.Hour), guard)
			if err != nil {
				return err
			}
			if err = guard(); err != nil {
				return err
			}
			scan := &api.CalendarObservation{Revision: revision, FiredAt: grant.firedAt, Calendar: calendar, Starts: make(map[string]time.Time), Blocked: make(map[string]bool)}
			for _, event := range events {
				if event.eligible {
					scan.Starts[event.key] = event.start
					if !event.available(events) {
						scan.Blocked[event.key] = true
					}
				}
			}
			observed = scan
			return nil
		}
		raw, err := sender.send(ctx, connectorTool{provider: "google", effect: api.ReadOnly}, call, token)
		if err != nil {
			return err
		}
		defer clear(raw)
		if _, err := check(ctx, req); err != nil {
			return err
		}
		result, err = grant.project(raw)
		return err
	})
	return result, observed, err
}

func (g snapshotGrant) request() (tool, host string, call connectorCall) {
	switch g.Kind {
	case pulse.SnapshotGmail:
		return "gmail_list_messages", "https://gmail.googleapis.com", connectorGet("/gmail/v1/users/me/labels/INBOX",
			url.Values{"fields": {"messagesUnread,threadsUnread"}})
	case pulse.SnapshotCalendarPrep:
		return "gcal_list_events", "https://www.googleapis.com", connectorCall{}
	case pulse.SnapshotCalendar:
		start := g.firedAt.UTC().Truncate(time.Second)
		return "gcal_list_events", "https://www.googleapis.com", connectorGet("/calendar/v3/calendars/primary/events", url.Values{
			"singleEvents": {"true"}, "orderBy": {"startTime"}, "maxResults": {"10"},
			"timeMin": {start.Format(time.RFC3339)}, "timeMax": {start.Add(24 * time.Hour).Format(time.RFC3339)},
			"fields": {"items(summary,start(date,dateTime),end(date,dateTime)),nextPageToken"},
		})
	}
	return "", "", connectorCall{}
}

type snapshotTime struct {
	Date     string `json:"date"`
	DateTime string `json:"dateTime"`
}

func (t snapshotTime) parse() (string, time.Time, error) {
	if (t.Date == "") == (t.DateTime == "") {
		return "", time.Time{}, api.ErrInvalid
	}
	if t.Date != "" {
		v, err := time.Parse(time.DateOnly, t.Date)
		return t.Date, v, err
	}
	v, err := time.Parse(time.RFC3339, t.DateTime)
	return v.UTC().Format(time.RFC3339), v, err
}

func shortCalendarTitle(title string) string {
	var b strings.Builder
	i := 0
	for _, n := range title {
		if i == 120 {
			b.WriteRune('…')
			break
		}
		if unicode.IsControl(n) || unicode.Is(unicode.Cf, n) {
			n = ' '
		}
		b.WriteRune(n)
		i++
	}
	return strings.TrimSpace(b.String())
}

// Project independently of Google's partial-response filter. Discard IDs,
// links, addresses, descriptions, locations and pagination capabilities.
func (g snapshotGrant) project(raw json.RawMessage) (json.RawMessage, error) {
	evidence := map[string]any{"source": g.Kind}
	switch g.Kind {
	case pulse.SnapshotGmail:
		var label struct {
			Messages *uint32 `json:"messagesUnread"`
			Threads  *uint32 `json:"threadsUnread"`
		}
		if json.Unmarshal(raw, &label) != nil || label.Messages == nil || label.Threads == nil {
			return nil, api.ErrInvalid
		}
		evidence["unread_messages"], evidence["unread_threads"] = *label.Messages, *label.Threads
	case pulse.SnapshotCalendar:
		var page struct {
			Items []struct {
				Start   snapshotTime `json:"start"`
				End     snapshotTime `json:"end"`
				Summary string       `json:"summary"`
			} `json:"items"`
			Next string `json:"nextPageToken"`
		}
		if json.Unmarshal(raw, &page) != nil || page.Items == nil || len(page.Items) > 10 {
			return nil, api.ErrInvalid
		}
		items := make([]map[string]string, 0, len(page.Items))
		for _, item := range page.Items {
			start, lo, e1 := item.Start.parse()
			end, hi, e2 := item.End.parse()
			if e1 != nil || e2 != nil || !hi.After(lo) || (item.Start.Date == "") != (item.End.Date == "") {
				return nil, api.ErrInvalid
			}
			items = append(items, map[string]string{"start": start, "end": end, "title": shortCalendarTitle(item.Summary)})
		}
		evidence["items"], evidence["more_available"] = items, page.Next != ""
	default:
		return nil, api.ErrInvalid
	}
	return json.Marshal([]map[string]any{evidence})
}
