package channels

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"
)

var (
	slackID        = regexp.MustCompile(`^[A-Za-z0-9]{1,64}$`)
	slackMessageTS = regexp.MustCompile(`^[0-9]{1,20}\.[0-9]{1,9}$`)
	slackText      = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")
)

type slack struct {
	baseURL     string
	secret      string
	botToken    string
	botID       string
	workspaceID string
}

func newSlack(c Config, getenv func(string) string) (Adapter, error) {
	secret, err := requireSecret(c.SecretEnv, getenv)
	if err != nil {
		return nil, errors.New("invalid Slack signing secret configuration")
	}
	token, err := requireSecret(c.BotTokenEnv, getenv)
	if err != nil || token == secret {
		return nil, errors.New("invalid Slack bot token configuration")
	}
	if c.BotID != "" && !slackID.MatchString(c.BotID) || c.WorkspaceID != "" && !slackID.MatchString(c.WorkspaceID) {
		return nil, errors.New("invalid Slack bot or workspace identity")
	}
	base := c.BaseURL
	if base == "" {
		base = "https://slack.com/api"
	}
	return &slack{baseURL: base, secret: secret, botToken: token, botID: c.BotID, workspaceID: c.WorkspaceID}, nil
}

type slackEnvelope struct {
	Type      string `json:"type"`
	Challenge string `json:"challenge"`
	EventID   string `json:"event_id"`
	TeamID    string `json:"team_id"`
	Event     struct {
		Type        string          `json:"type"`
		Subtype     string          `json:"subtype"`
		User        string          `json:"user"`
		BotID       string          `json:"bot_id"`
		BotProfile  json.RawMessage `json:"bot_profile"`
		AppID       string          `json:"app_id"`
		Text        string          `json:"text"`
		Channel     string          `json:"channel"`
		ChannelType string          `json:"channel_type"`
		TS          string          `json:"ts"`
		ThreadTS    string          `json:"thread_ts"`
	} `json:"event"`
}

func (a *slack) Decode(headers http.Header, body []byte, now time.Time) (Ingress, error) {
	if !a.validSignature(headers, body, now) {
		return Ingress{}, ErrUnauthorized
	}
	var envelope slackEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		return Ingress{}, ErrInvalid
	}
	if a.workspaceID != "" && envelope.TeamID != a.workspaceID && (envelope.Type != "url_verification" || envelope.TeamID != "") {
		return Ingress{}, ErrUnauthorized
	}
	if envelope.Type == "url_verification" {
		if envelope.Challenge == "" || len(envelope.Challenge) > 512 {
			return Ingress{}, ErrInvalid
		}
		return Ingress{PlainText: envelope.Challenge}, nil
	}
	e := envelope.Event
	if envelope.Type != "event_callback" || e.Type != "app_mention" && e.Type != "message" {
		return Ingress{}, nil
	}
	if e.Subtype != "" || e.BotID != "" || e.AppID != "" || (len(e.BotProfile) != 0 && string(e.BotProfile) != "null") || e.User == a.botID || strings.TrimSpace(e.Text) == "" {
		return Ingress{}, nil
	}
	if !slackID.MatchString(envelope.EventID) || !slackID.MatchString(e.Channel) || !slackID.MatchString(e.User) ||
		!slackMessageTS.MatchString(e.TS) || e.ThreadTS != "" && !slackMessageTS.MatchString(e.ThreadTS) {
		return Ingress{}, ErrInvalid
	}
	direct := e.ChannelType == "im" || strings.HasPrefix(e.Channel, "D")
	thread := e.ThreadTS
	if thread == "" && !direct {
		thread = e.TS
	}
	return Ingress{Message: &Message{
		ID: envelope.EventID, Room: e.Channel, Thread: e.ThreadTS, ActorID: e.User, DisplayName: e.User,
		Text: e.Text, Direct: direct, Trigger: direct || e.Type == "app_mention",
		Target: Target{Room: e.Channel, Thread: thread},
	}}, nil
}

func (a *slack) validSignature(headers http.Header, body []byte, now time.Time) bool {
	if len(headers.Values("X-Slack-Request-Timestamp")) != 1 || len(headers.Values("X-Slack-Signature")) != 1 {
		return false
	}
	timestamp := headers.Get("X-Slack-Request-Timestamp")
	value := headers.Get("X-Slack-Signature")
	if len(value) != len("v0=")+sha256.Size*2 || !strings.HasPrefix(value, "v0=") || !validTimestamp(timestamp, now) {
		return false
	}
	signature, err := hex.DecodeString(value[len("v0="):])
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(a.secret))
	mac.Write([]byte("v0:" + timestamp + ":"))
	mac.Write(body)
	return hmac.Equal(signature, mac.Sum(nil))
}

func (a *slack) Reply(ctx context.Context, client *http.Client, target Target, _ string, text string) error {
	if !slackID.MatchString(target.Room) || target.Thread != "" && !slackMessageTS.MatchString(target.Thread) || strings.TrimSpace(text) == "" {
		return ErrInvalid
	}
	message := struct {
		Channel     string `json:"channel"`
		ThreadTS    string `json:"thread_ts,omitempty"`
		Text        string `json:"text"`
		Parse       string `json:"parse"`
		Markdown    bool   `json:"mrkdwn"`
		UnfurlLinks bool   `json:"unfurl_links"`
		UnfurlMedia bool   `json:"unfurl_media"`
	}{Channel: target.Room, ThreadTS: target.Thread, Text: slackText.Replace(text), Parse: "none"}
	var result struct {
		OK bool `json:"ok"`
	}
	if err := postJSON(ctx, client, a.baseURL+"/chat.postMessage", a.botToken, message, &result); err != nil {
		return err
	}
	if !result.OK {
		return ErrDelivery
	}
	return nil
}
