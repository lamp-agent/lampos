// Package channels verifies IM provider requests and sends provider-specific replies.
package channels

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/api"
)

type Config struct {
	ID                    string `yaml:"id"`
	Provider              string `yaml:"provider"`
	AppID                 string `yaml:"app_id"`
	AgentID               string `yaml:"agent_id"`
	BaseURL               string `yaml:"base_url"`
	SecretEnv             string `yaml:"secret_env"`
	BotTokenEnv           string `yaml:"bot_token_env"`
	BotName               string `yaml:"bot_name"`
	BotID                 string `yaml:"bot_id"`
	WorkspaceID           string `yaml:"workspace_id"`
	EncryptKeyEnv         string `yaml:"encrypt_key_env"`
	AppSecretEnv          string `yaml:"app_secret_env"`
	ProviderAppID         string `yaml:"provider_app_id"`
	PhoneNumberID         string `yaml:"phone_number_id"`
	ReplySigningSecretEnv string `yaml:"reply_signing_secret_env"`
	// ProactiveNotifications sends a fixed notice to the verified room. No
	// caller-provided or model-generated text is included in that notice.
	ProactiveNotifications bool `yaml:"proactive_notifications"`
}

var (
	ErrUnauthorized = errors.New("invalid channel authentication")
	ErrInvalid      = errors.New("invalid channel message")
	ErrDelivery     = errors.New("channel provider rejected delivery")
)

type Target struct {
	Room, Thread, Credential string
	EmailTo                  string `json:",omitempty"`
	Subject                  string `json:",omitempty"`
	InReplyTo                string `json:",omitempty"`
}

type Message struct {
	ID, Room, Thread, ActorID, DisplayName, Text string
	EmailParentID                                string
	Direct, Trigger                              bool
	Target                                       Target
}

type Ingress struct {
	Message   *Message
	Messages  []Message // A provider batch, in delivery order.
	Approval  *ApprovalAction
	Response  any
	PlainText string
}

type Adapter interface {
	Decode(http.Header, []byte, time.Time) (Ingress, error)
	Reply(context.Context, *http.Client, Target, string, string) error
}

type replyPartKey struct{}

// WithReplyParts lets a durable delivery skip parts already acknowledged by
// the provider when a later part needs a retry.
func WithReplyParts(ctx context.Context, sendPart func(int, func() error) error) context.Context {
	return context.WithValue(ctx, replyPartKey{}, sendPart)
}

func sendReplyPart(ctx context.Context, part int, send func() error) error {
	if checkpoint, ok := ctx.Value(replyPartKey{}).(func(int, func() error) error); ok {
		return checkpoint(part, send)
	}
	return send()
}

func validID(s string) bool {
	if s == "" || len(s) > 64 || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	return strings.IndexFunc(s, func(r rune) bool { return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') }) == -1
}

func ValidPath(provider string) string {
	switch provider {
	case "telegram", "whatsapp":
		return "webhook"
	case "email":
		return "inbound"
	case "slack", "feishu":
		return "events"
	case "discord":
		return "interactions"
	default:
		return ""
	}
}

func Validate(config []Config) error {
	if len(config) > 256 {
		return errors.New("too many channel bindings")
	}
	seen := make(map[string]bool, len(config))
	for _, c := range config {
		if !validID(c.ID) || !validID(c.AppID) || !api.ValidAgentID(c.AgentID) || api.IsSystemAgentID(c.AgentID) || ValidPath(c.Provider) == "" || !validEnv(c.SecretEnv) || seen[c.ID] {
			return errors.New("invalid channel binding")
		}
		seen[c.ID] = true
		if c.ProactiveNotifications && (c.Provider == "discord" || c.Provider == "email") {
			return errors.New("proactive notifications require a stable chat destination")
		}
		if c.BaseURL != "" && !validBaseURL(c.BaseURL) {
			return errors.New("channel base URL requires HTTPS or loopback HTTP")
		}
		if c.Provider == "whatsapp" && (!whatsappNumber.MatchString(c.PhoneNumberID) || !validEnv(c.BotTokenEnv)) {
			return errors.New("WhatsApp requires phone_number_id and bot_token_env")
		}
		if c.Provider == "email" && (c.BaseURL == "" || !validEnv(c.BotTokenEnv)) {
			return errors.New("email requires a reply webhook base_url and bot_token_env")
		}
		for _, name := range []string{c.BotTokenEnv, c.EncryptKeyEnv, c.AppSecretEnv, c.ReplySigningSecretEnv} {
			if name != "" && !validEnv(name) {
				return errors.New("invalid channel environment reference")
			}
		}
	}
	return nil
}

func validBaseURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || len(raw) > 2048 || u.Hostname() == "" || u.User != nil || u.Fragment != "" || strings.ContainsAny(raw, "?#") {
		return false
	}
	return u.Scheme == "https" || u.Scheme == "http" && (strings.EqualFold(u.Hostname(), "localhost") || net.ParseIP(u.Hostname()).IsLoopback())
}

func validEnv(name string) bool {
	if name == "" || len(name) > 128 || name[0] >= '0' && name[0] <= '9' {
		return false
	}
	return strings.IndexFunc(name, func(r rune) bool {
		return !(r == '_' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
	}) == -1
}

func requireSecret(name string, getenv func(string) string) (string, error) {
	if !validEnv(name) {
		return "", errors.New("invalid channel environment reference")
	}
	value := getenv(name)
	if value == "" || len(value) > 4096 || strings.IndexFunc(value, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) }) >= 0 {
		return "", errors.New("invalid channel secret")
	}
	return value, nil
}

type credentialBinding struct {
	provider string
	digest   [32]byte
	scope    string
}

func NewRegistry(config []Config, getenv func(string) string) (map[string]Adapter, error) {
	if err := Validate(config); err != nil {
		return nil, err
	}
	registry := make(map[string]Adapter, len(config))
	bindings := make([]credentialBinding, 0, len(config))
	feishuKeys := make(map[[32]byte]bool)
	for _, c := range config {
		secretEnv, scope := c.SecretEnv, ""
		switch c.Provider {
		case "slack":
			scope = c.WorkspaceID
		case "whatsapp":
			scope = c.PhoneNumberID
			if c.AppSecretEnv != "" {
				secretEnv = c.AppSecretEnv
			}
		}
		secret, err := requireSecret(secretEnv, getenv)
		if err != nil {
			return nil, err
		}
		if c.Provider == "discord" {
			secret = strings.ToLower(secret) // The provider key is hex encoded.
		}
		binding := credentialBinding{provider: c.Provider, digest: sha256.Sum256([]byte(secret)), scope: scope}
		for _, previous := range bindings {
			if previous.provider == binding.provider && previous.digest == binding.digest &&
				(previous.scope == "" || scope == "" || previous.scope == scope) {
				return nil, errors.New("channel bindings share an unscoped ingress credential")
			}
		}
		bindings = append(bindings, binding)
		if c.Provider == "feishu" && c.EncryptKeyEnv != "" {
			key, err := requireSecret(c.EncryptKeyEnv, getenv)
			if err != nil {
				return nil, err
			}
			digest := sha256.Sum256([]byte(key))
			if feishuKeys[digest] {
				return nil, errors.New("Feishu channel bindings share an encryption key")
			}
			feishuKeys[digest] = true
		}
		if c.Provider != "email" {
			c.BaseURL = strings.TrimRight(c.BaseURL, "/")
		}
		var adapter Adapter
		switch c.Provider {
		case "telegram":
			adapter, err = newTelegram(c, getenv)
		case "slack":
			adapter, err = newSlack(c, getenv)
		case "discord":
			adapter, err = newDiscord(c, getenv)
		case "feishu":
			adapter, err = newFeishu(c, getenv)
		case "whatsapp":
			adapter, err = newWhatsApp(c, getenv)
		case "email":
			adapter, err = newEmail(c, getenv)
		}
		if err != nil {
			return nil, err
		}
		registry[c.ID] = adapter
	}
	return registry, nil
}

func validTimestamp(value string, now time.Time) bool {
	seconds, err := strconv.ParseInt(value, 10, 64)
	return err == nil && seconds >= now.Unix()-300 && seconds <= now.Unix()+300
}

// VerifySignature authenticates a webhook's original body with its single
// sha256=<hex> HMAC header.
func VerifySignature(headers http.Header, name, secret string, body []byte) bool {
	tag, ok := strings.CutPrefix(headers.Get(name), "sha256=")
	if len(headers.Values(name)) != 1 || secret == "" || !ok || len(tag) != sha256.Size*2 {
		return false
	}
	provided, err := hex.DecodeString(tag)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hmac.Equal(provided, mac.Sum(nil))
}

func postJSON(ctx context.Context, client *http.Client, endpoint, bearer string, payload, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return ErrDelivery
	}
	headers := http.Header{}
	if bearer != "" {
		headers.Set("Authorization", "Bearer "+bearer)
	}
	return postJSONHeaders(ctx, client, endpoint, headers, body, out)
}

func postJSONHeaders(ctx context.Context, client *http.Client, endpoint string, headers http.Header, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return ErrDelivery
	}
	req.Header = headers.Clone()
	req.Header.Set("Content-Type", "application/json")
	if client == nil {
		client = http.DefaultClient
	}
	safe := *client
	safe.Jar = nil
	safe.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, err := safe.Do(req)
	if err != nil {
		return ErrDelivery
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return ErrDelivery
	}
	if out != nil {
		dec := json.NewDecoder(io.LimitReader(res.Body, 256<<10))
		if err := dec.Decode(out); err != nil || dec.Decode(new(any)) != io.EOF {
			return ErrDelivery
		}
	}
	return nil
}
