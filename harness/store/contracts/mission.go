package contracts

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const MissionPageSize = 24

type MissionQuery struct {
	Owner                             api.Scope
	App, Actor, ActorType, Room, Page string
	Allowed                           []string
	MaxRunTokens                      int64
}

type MissionReader interface {
	Mission(context.Context, MissionQuery) (MissionSnapshot, error)
}

type MissionSnapshot struct {
	Cursor string         `json:"cursor"`
	Active []MissionRun   `json:"active_fleet"`
	Recent []MissionRun   `json:"recent_runs"`
	Inbox  []MissionInbox `json:"action_inbox"`
	Next   string         `json:"next_page,omitempty"`
}

type MissionProgress struct {
	Revision  int `json:"revision"`
	Completed int `json:"completed"`
	Total     int `json:"total"`
}

type MissionMember struct {
	Key    string    `json:"task_key"`
	Agent  string    `json:"target_agent_id"`
	Run    string    `json:"child_run_id"`
	Status RunStatus `json:"status"`
}

func (s *MissionSwarm) CountMembers() {
	s.Total = len(s.Members)
	for _, m := range s.Members {
		if TerminalRun(m.Status) {
			s.Completed++
		}
	}
}

type MissionSwarm struct {
	Members   []MissionMember `json:"members,omitempty"`
	ID        string          `json:"group_id,omitempty"`
	Status    string          `json:"status,omitempty"`
	Completed int             `json:"completed"`
	Total     int             `json:"total"`
}

type MissionHands struct {
	Target string `json:"target"`
	Device string `json:"device_id,omitempty"`
	Mount  string `json:"mount_id,omitempty"`
	Name   string `json:"device_name,omitempty"`
	State  string `json:"state,omitempty"`
}

type MissionDiff struct {
	Checkpoints int   `json:"checkpoints"`
	Files       int64 `json:"files_changed_count"`
	Added       int64 `json:"lines_added"`
	Deleted     int64 `json:"lines_deleted"`
}

type MissionRun struct {
	Head     uint64          `json:"active_head_seq_no,omitempty"`
	Lineage  uint64          `json:"lineage_revision,omitempty"`
	ID       string          `json:"run_id"`
	Session  string          `json:"session_id"`
	Agent    string          `json:"agent_id"`
	Title    string          `json:"title"`
	Topology string          `json:"topology"`
	Status   RunStatus       `json:"status"`
	Step     int             `json:"checkpoint_step"`
	Updated  time.Time       `json:"updated_at"`
	Plan     MissionProgress `json:"plan"`
	Swarm    MissionSwarm    `json:"swarm"`
	Hands    MissionHands    `json:"hands"`
	Used     int64           `json:"tokens_used"`
	Quota    int64           `json:"token_quota"`
	Diff     MissionDiff     `json:"workspace_diff"`
}

type MissionInbox struct {
	Run         string       `json:"run_id"`
	Session     string       `json:"session_id"`
	Agent       string       `json:"agent_id"`
	Interaction *Interaction `json:"interaction"`
	Omitted     bool         `json:"args_omitted,omitempty"`
}

type MissionKey struct {
	Bucket  int
	Created time.Time
	ID      string
}

type MissionRow struct {
	MissionRun
	Key         MissionKey
	Interaction *Interaction
	AgentRef    string
}

func (q MissionQuery) Key() (MissionKey, error) {
	var k MissionKey
	if q.Owner.Validate() != nil {
		return k, api.ErrInvalid
	}
	if id, ok := strings.CutPrefix(q.Owner.TenantID, "app."); ok {
		if q.App != id || q.App == "" || !api.ValidExternalID(q.Actor) || q.ActorType != "" && q.ActorType != "AGENT" && q.ActorType != "HUMAN" && q.ActorType != "SYSTEM" || q.Room != "" && !api.ValidExternalID(q.Room) {
			return k, api.ErrForbidden
		}
	} else if q.Actor != "" || q.App != "" || q.Room != "" {
		return k, api.ErrForbidden
	}
	if len(q.Page) > 280 {
		return k, api.ErrInvalid
	}
	if q.Page != "" {
		b, err := base64.RawURLEncoding.DecodeString(q.Page)
		if err != nil || len(b) > 200 || json.Unmarshal(b, &k) != nil || k.Bucket < 0 || k.Bucket > 2 || !ValidID(k.ID) || k.Created.IsZero() {
			return k, api.ErrInvalid
		}
	}
	return k, nil
}

func MissionPage(q MissionQuery, rows []MissionRow) MissionSnapshot {
	out := MissionSnapshot{Active: []MissionRun{}, Recent: []MissionRun{}, Inbox: []MissionInbox{}}
	if len(rows) > MissionPageSize {
		rows = rows[:MissionPageSize]
		b, _ := json.Marshal(rows[len(rows)-1].Key)
		out.Next = base64.RawURLEncoding.EncodeToString(b)
	}
	for _, r := range rows {
		if r.Key.Bucket == 2 {
			out.Recent = append(out.Recent, r.MissionRun)
		} else {
			out.Active = append(out.Active, r.MissionRun)
		}
		if r.Interaction != nil && r.Key.Bucket == 0 {
			i := *r.Interaction
			trimmed := len(i.ProposedArgs) > 16<<10
			if trimmed {
				i.ProposedArgs = nil
			}
			out.Inbox = append(out.Inbox, MissionInbox{r.ID, r.Session, r.Agent, &i, trimmed})
		}
	}
	out.SetCursor(q.Owner, q.Actor, q.Room, q.Page)
	return out
}

func (o *MissionSnapshot) SetCursor(scope api.Scope, actor, room, page string) {
	o.Cursor = ""
	b, _ := json.Marshal([]any{scope, actor, room, page, *o})
	sum := sha256.Sum256(b)
	o.Cursor = hex.EncodeToString(sum[:])
}

func MissionMin(a, b int64) int64 {
	if a == 0 {
		return b
	}
	if b == 0 {
		return a
	}
	return min(a, b)
}
