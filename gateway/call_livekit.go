package gateway

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type LiveKitConfig struct {
	URL       string `yaml:"url"`
	KeyEnv    string `yaml:"api_key_env"`
	SecretEnv string `yaml:"api_secret_env"`
}

func (c LiveKitConfig) validate() error {
	if c == (LiveKitConfig{}) {
		return nil
	}
	u, err := url.Parse(c.URL)
	if err != nil || u.Host == "" || (u.Scheme != "ws" && u.Scheme != "wss") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || c.KeyEnv == "" || c.SecretEnv == "" {
		return errors.New("livekit requires a WebSocket URL and API key/secret environment references")
	}
	return nil
}

type liveKitSigner struct {
	url, key string
	secret   []byte
}

func (c LiveKitConfig) signer(getenv func(string) string) (*liveKitSigner, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	key, secret := getenv(c.KeyEnv), getenv(c.SecretEnv)
	if key == "" || secret == "" {
		return nil, errors.New("livekit signing credentials unavailable")
	}
	return &liveKitSigner{c.URL, key, []byte(secret)}, nil
}

type liveKitRoom struct {
	URL           string `json:"url"`
	Room          string `json:"room"`
	Token         string `json:"token"`
	AgentIdentity string `json:"agent_identity"`
}

// The external SFU owns its media connections. This coordinator issues
// participant credentials with roomJoin only, scoped to the server's call ID.
func (s *liveKitSigner) participant(owner api.Scope, id, role string) string {
	identity := hmac.New(sha256.New, s.secret)
	scope, _ := json.Marshal(owner)
	identity.Write([]byte("lamp.livekit.participant.v2." + role + "." + id + "."))
	identity.Write(scope)
	return base64.RawURLEncoding.EncodeToString(identity.Sum(nil))
}

func (s *liveKitSigner) grant(owner api.Scope, id string, now, expires time.Time) (liveKitRoom, string, string) {
	room := "lamp-" + id
	user, agent := s.participant(owner, id, "user"), s.participant(owner, id, "agent")
	return liveKitRoom{s.url, room, s.token(room, user, now, expires, []string{"microphone", "camera", "screen_share"}), agent}, s.token(room, agent, now, expires, []string{"microphone"}), user
}

func (s *liveKitSigner) token(room, participant string, now, expires time.Time, sources []string) string {
	body, _ := json.Marshal(map[string]any{"iss": s.key, "sub": participant, "nbf": now.Unix(), "exp": expires.Unix(),
		"video": map[string]any{"room": room, "roomJoin": true, "canPublish": true, "canSubscribe": true, "canPublishData": true, "canPublishSources": sources}})
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payload := header + "." + base64.RawURLEncoding.EncodeToString(body)
	mac := hmac.New(sha256.New, s.secret)
	mac.Write([]byte(payload))
	return payload + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
