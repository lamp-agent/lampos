package api

// AuthorizationTTLHeader is set by the gateway on an authorized session read.
// It contains the remaining whole milliseconds or "unbounded" for a static key.
const AuthorizationTTLHeader = "X-Lamp-Authorization-TTL-Ms"

// SessionViewer identifies the effective principal after the gateway checks
// the session, including room membership for a business application.
type SessionViewer struct {
	TenantID  string `json:"tenant_id"`
	UserID    string `json:"user_id"`
	AppID     string `json:"app_id,omitempty"`
	ActorID   string `json:"actor_id,omitempty"`
	ActorType string `json:"actor_type,omitempty"`
}
