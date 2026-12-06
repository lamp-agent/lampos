// Package interop is the protocol-neutral surface of the gateway's authenticated
// Agent service. Protocol adapters never receive a store, credential or lease.
package interop

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	policy "github.com/lamp-agent/lampos/api/interop"
)

type Caller struct {
	Owner                                        api.Scope
	AgentID, AppID, ActorID, ActorType, Protocol string
	BotHopCount                                  int
	Policy                                       policy.Config
	ServiceURL                                   string // Absolute A2A service URL.
	Name, Description, Version                   string
	Skills                                       []string
	PushEnabled                                  bool
	QuotaExhausted                               bool
}

func (c Caller) Key() string {
	b, _ := json.Marshal([]string{c.Owner.TenantID, c.Owner.UserID, c.AgentID, c.AppID, c.ActorID, c.ActorType, c.Protocol})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

type Decision struct {
	InteractionID string          `json:"interaction_id"`
	CallID        string          `json:"call_id"`
	Decision      string          `json:"decision"`
	ModifiedArgs  json.RawMessage `json:"modified_args,omitempty"`
	Feedback      string          `json:"feedback,omitempty"`
	Selected      []string        `json:"option_ids,omitempty"`
	Freeform      string          `json:"freeform,omitempty"`
}

type Message struct {
	Role string `json:"role"`
	Text string `json:"text"`
}
type Resource struct {
	URI       string `json:"uri"`
	Name      string `json:"name"`
	MIME      string `json:"mime_type"`
	Data      []byte `json:"data,omitempty"` // Read only. Never placed in task metadata.
	SessionID string `json:"session_id,omitempty"`
}
type Task struct {
	AfterSeq    uint64          `json:"after_seq,omitempty"`
	ID          string          `json:"task_id"` // protocol identifier
	RunID       string          `json:"run_id,omitempty"`
	SessionID   string          `json:"session_id"`
	Status      string          `json:"status"` // lamp status
	Text        string          `json:"text,omitempty"`
	Interaction json.RawMessage `json:"interaction,omitempty"`
	History     []Message       `json:"history,omitempty"`
	Resources   []Resource      `json:"resources,omitempty"`
}
type Event struct {
	Seq    uint64 `json:"seq"`
	Type   string `json:"type"`
	Status string `json:"status,omitempty"`
	Text   string `json:"text,omitempty"`
}
type PushConfig struct {
	URL   string `json:"url"`
	Token string `json:"token,omitempty"`
}

const (
	Submit  = "submit"
	Get     = "get"
	Cancel  = "cancel"
	Respond = "respond"
	Events  = "events"
	List    = "list"
	Read    = "read"
	PushSet = "push-set"
	PushGet = "push-get"
	Check   = "check"
)

type Request struct {
	Action                                    string
	TaskID, SessionID, OperationID, Text, URI string
	Decision                                  Decision
	After                                     uint64
	HistoryLength                             int
	Push                                      *PushConfig
}
type Reply struct {
	Task      Task
	Events    []Event
	More      bool
	Resources []Resource
	Push      *PushConfig
}

type Backend interface {
	Execute(context.Context, Caller, Request) (Reply, error)
}
