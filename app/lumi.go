package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

// LumiConfig belongs to the consumer deployment. In particular a published
// display name alone never establishes who owns the product's home Agent.
type LumiConfig struct{ TenantID, CreatorID, AgentID string }

func LumiFromEnv(get func(string) string) LumiConfig {
	return LumiConfig{TenantID: get("LAMP_APP_LUMI_TENANT_ID"), CreatorID: get("LAMP_APP_LUMI_CREATOR_ID"), AgentID: get("LAMP_APP_LUMI_AGENT_ID")}
}

func (c LumiConfig) validate() error {
	if c == (LumiConfig{}) {
		return nil
	}
	if !api.ValidAgentID(c.AgentID) || api.IsSystemAgentID(c.AgentID) || c.AgentID == api.DefaultAgentID ||
		!api.ValidExternalID(c.CreatorID) || !api.ValidExternalID(c.TenantID) || strings.HasPrefix(c.TenantID, "app.") {
		return errors.New("configure Lumi with the tenant, creator and non-system companion ID")
	}
	return nil
}

type lumiHome struct {
	AgentID string `json:"agent_id"`
	Version int    `json:"version"`
	Primary string `json:"primary_session_id,omitempty"`
}

var lumiPrimaryID = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
var errLumiAuthorizationExpired = errors.New("companion authorization expired")

type lumiAccount struct {
	User struct {
		ID     string `json:"id"`
		Tenant string `json:"tenant_id"`
	} `json:"user"`
	Dot struct {
		ID    string `json:"id"`
		Owner string `json:"user_id"`
	} `json:"dot"`
	Primary  fields `json:"primary_session"`
	Loopback *bool  `json:"loopback_chat,omitempty"`
}

// Accept one bounded object. Reject ambiguous identity fields, including
// escaped duplicates and case aliases accepted by encoding/json.
func readIdentityJSON(r io.Reader, limit int64, out any, children ...string) error {
	raw, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || int64(len(raw)) > limit || !utf8.Valid(raw) || json.Unmarshal(raw, out) != nil {
		return errors.New("invalid application response")
	}
	return checkIdentityKeys(raw, children)
}

func checkIdentityKeys(raw []byte, children []string) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return errors.New("expected application object")
	}
	seen := make(map[string]bool)
	for dec.More() {
		token, err := dec.Token()
		name, ok := token.(string)
		if err != nil || !ok || seen[name] || name != strings.ToLower(name) {
			return errors.New("ambiguous application field")
		}
		seen[name] = true
		var value json.RawMessage
		if err = dec.Decode(&value); err != nil {
			return err
		}
		for _, key := range children {
			if name == key && !bytes.Equal(value, []byte("null")) {
				if err := checkIdentityKeys(value, nil); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Only enrich the already authenticated /me response. Pass the user's own
// bearer to the registry. Neither management credentials nor a service role
// can grant the user access. Never install a companion on a GET request.
func (a *Server) productResponse(c LumiConfig) func(*http.Response) error {
	if c == (LumiConfig{}) {
		return a.adaptPluginResponse
	}
	return func(r *http.Response) error {
		if r.Request.Method != "GET" || r.Request.URL.Path != "/v1/me" || r.StatusCode != http.StatusOK {
			return a.adaptPluginResponse(r)
		}
		defer r.Body.Close()
		var me lumiAccount
		var dot string
		if readIdentityJSON(r.Body, 1<<20, &me, "user", "dot", "primary_session") != nil ||
			!api.ValidExternalID(me.User.ID) || !api.ValidExternalID(me.User.Tenant) ||
			!api.ValidExternalID(me.Dot.ID) || me.Dot.Owner != me.User.ID ||
			json.Unmarshal(me.Primary["dot_id"], &dot) != nil || dot != me.Dot.ID {
			return errors.New("invalid user response")
		}
		// Preserve the platform's original primary. The application can only
		// add its own home hint, never payloads from the Agent blueprint.
		me.Primary = scalarFields(me.Primary, "id dot_id agent_id agent_version kind status title parent_session_id spawned_from_event_id app_id external_session_key topology forked_from_session_id fork_point_seq_no active_head_seq_no last_seq_no lineage_revision")
		out := struct {
			lumiAccount
			Home *lumiHome `json:"lumi_home,omitempty"`
		}{lumiAccount: me}
		if me.User.Tenant == c.TenantID && hasBearer(r.Request.Header) {
			home, err := a.lumiHome(r.Request.Context(), r.Request.Header.Get("Authorization"), c, me)
			if err != nil {
				return err
			}
			out.Home = home
		}
		data, err := json.Marshal(out)
		if err != nil {
			return err
		}
		r.Body = io.NopCloser(bytes.NewReader(data))
		r.ContentLength = int64(len(data))
		r.Header.Del("Content-Length")
		r.Header.Del("ETag")
		r.Header.Set("Cache-Control", "private, no-store")
		return nil
	}
}

func (a *Server) lumiHome(ctx context.Context, bearer string, c LumiConfig, me lumiAccount) (*lumiHome, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := a.get(ctx, "/v1/agent-api/agents/"+url.PathEscape(c.AgentID), bearer)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		return nil, errLumiAuthorizationExpired
	}
	// Missing or private companions leave the original personal session visible.
	if resp.StatusCode == 403 || resp.StatusCode == 404 {
		return nil, nil
	}
	var profile struct {
		Definition struct {
			ID         string `json:"agent_id"`
			Owner      string `json:"owner_user_id"`
			Status     string `json:"status"`
			Archetype  string `json:"archetype"`
			Visibility string `json:"visibility"`
			Version    int    `json:"latest_version"`
		} `json:"definition"`
		Version struct {
			ID     string `json:"agent_id"`
			Number int    `json:"version"`
		} `json:"version"`
		Binding struct {
			ID      string `json:"agent_id"`
			Primary string `json:"primary_session_id"`
		} `json:"binding"`
	}
	if resp.StatusCode != 200 || readIdentityJSON(resp.Body, 2<<20, &profile, "definition", "version", "binding") != nil {
		return nil, errors.New("companion registry unavailable")
	}
	d, b := profile.Definition, profile.Binding
	if d.ID != c.AgentID || d.Owner != c.CreatorID || d.Status != "ACTIVE" || d.Archetype != "COMPANION" ||
		d.Version < 1 || (d.Visibility != "PUBLIC" && !(d.Visibility == "PRIVATE" && d.Owner == me.User.ID)) {
		return nil, nil
	}
	// The first installation uses this revision as its precondition. Never
	// offer a different or partially published blueprint to the caller.
	if profile.Version.ID != d.ID || profile.Version.Number != d.Version {
		return nil, errors.New("inconsistent companion publication")
	}
	home := &lumiHome{AgentID: d.ID, Version: d.Version}
	if b.ID != d.ID || !lumiPrimaryID.MatchString(b.Primary) {
		return home, nil
	}
	// An installed companion may not yet have a primary. A stale binding
	// must never disclose a session ID to a different viewer or after revoke.
	o, status := a.principal(ctx, b.Primary, bearer)
	if status == http.StatusUnauthorized {
		return nil, errLumiAuthorizationExpired
	}
	if status == http.StatusForbidden || status == http.StatusNotFound {
		return home, nil
	}
	if status != http.StatusOK {
		return nil, errors.New("companion session unavailable")
	}
	if o.activePrimary && o.agent == c.AgentID && o.im.dot == me.Dot.ID && o.viewer == (api.SessionViewer{TenantID: c.TenantID, UserID: me.User.ID}) {
		home.Primary = b.Primary
	}
	return home, nil
}
