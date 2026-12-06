// Package outbox defines the public business webhook envelope.
package outbox

import (
	"encoding/json"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
)

// ValidEndpoint accepts a deployment-controlled HTTPS destination. Plain HTTP
// is available for a loopback development receiver.
func ValidEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || len(raw) > 2048 || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return false
	}
	return u.Scheme == "https" || u.Scheme == "http" && (strings.EqualFold(u.Hostname(), "localhost") || net.ParseIP(u.Hostname()).IsLoopback())
}

type Event struct {
	ID                       string          `json:"event_id"`
	AppID                    string          `json:"app_id"`
	AgentID                  string          `json:"agent_id"`
	SessionID                string          `json:"session_id"`
	ExternalSessionKey       string          `json:"external_session_key"`
	TriggerExternalMessageID string          `json:"trigger_external_message_id"`
	RunID                    string          `json:"run_id"`
	Type                     string          `json:"event_type"`
	Payload                  json.RawMessage `json:"payload"`
	CreatedAt                time.Time       `json:"created_at"`
	// Queue metadata stays outside the signed webhook envelope. Each delivery
	// attempt gets its own child span without changing the event body.
	TraceParent string `json:"-"`
	TraceState  string `json:"-"`
	// PushID selects a single A2A callback generation. Empty identifies the
	// application's independently configured business webhook.
	PushID string `json:"-"`
	// Immutable queue provenance is assigned by the producer's session.
	TrafficClass traffic.Class `json:"-"`
	DrillID      string        `json:"-"`
}
