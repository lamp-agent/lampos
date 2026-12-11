package channels

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"net/url"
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
	channelID   string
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
	return &slack{channelID: c.ID, baseURL: base, secret: secret, botToken: token, botID: c.BotID, workspaceID: c.WorkspaceID}, nil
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
	mediaType, _, _ := mime.ParseMediaType(headers.Get("Content-Type"))
	if mediaType == "application/x-www-form-urlencoded" {
		form, err := url.ParseQuery(string(body))
		if err != nil || len(form["payload"]) != 1 {
			return Ingress{}, ErrInvalid
		}
		return a.decodeAction([]byte(form.Get("payload")))
	}
	var envelope slackEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		return Ingress{}, ErrInvalid
	}
	if envelope.Type == "block_actions" {
		return a.decodeAction(body)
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

func (a *slack) decodeAction(payload []byte) (Ingress, error) {
	type identity struct {
		ID string `json:"id"`
	}
	var callback struct {
		Type                string `json:"type"`
		Team, Channel, User identity
		Container           struct {
			Channel string `json:"channel_id"`
			TS      string `json:"message_ts"`
		} `json:"container"`
		Message struct {
			TS     string `json:"ts"`
			Thread string `json:"thread_ts"`
		} `json:"message"`
		Actions []struct {
			Type  string `json:"type"`
			ID    string `json:"action_id"`
			Value string `json:"value"`
		} `json:"actions"`
	}
	if json.Unmarshal(payload, &callback) != nil || callback.Type != "block_actions" {
		return Ingress{}, ErrInvalid
	}
	if a.workspaceID != "" && callback.Team.ID != a.workspaceID {
		return Ingress{}, ErrUnauthorized
	}
	if len(callback.Actions) != 1 || callback.Actions[0].Type != "button" ||
		!slackID.MatchString(callback.Channel.ID) || !slackID.MatchString(callback.User.ID) || callback.User.ID == a.botID ||
		callback.Container.Channel != "" && callback.Container.Channel != callback.Channel.ID ||
		callback.Message.TS != "" && callback.Container.TS != "" && callback.Message.TS != callback.Container.TS {
		return Ingress{}, ErrInvalid
	}
	action := &ApprovalAction{ChannelID: a.channelID, ActorID: callback.User.ID, Room: callback.Channel.ID,
		Thread: callback.Message.Thread, MessageID: callback.Container.TS}
	if action.MessageID == "" {
		action.MessageID = callback.Message.TS
	}
	if !slackMessageTS.MatchString(action.MessageID) || action.Thread != "" && !slackMessageTS.MatchString(action.Thread) {
		return Ingress{}, ErrInvalid
	}
	if err := action.readButton(a.secret, callback.Actions[0].Value); err != nil {
		return Ingress{}, err
	}
	if callback.Actions[0].ID != strings.ToLower(action.Decision) {
		return Ingress{}, ErrInvalid
	}
	return Ingress{Approval: action}, nil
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
	return a.postMessage(ctx, client, target, text, nil)
}

func (a *slack) SendApproval(ctx context.Context, client *http.Client, target Target, _ string, p ApprovalPrompt) error {
	buttons, err := p.buttons(a.channelID, a.secret)
	if err != nil {
		return err
	}
	elements := make([]map[string]any, 0, len(buttons))
	for _, b := range buttons {
		elements = append(elements, map[string]any{
			"type": "button", "action_id": strings.ToLower(b.label), "value": b.value,
			"text": map[string]string{"type": "plain_text", "text": b.label},
		})
	}
	blocks := []map[string]any{
		{"type": "section", "text": map[string]string{"type": "plain_text", "text": p.Text}},
		{"type": "actions", "elements": elements},
	}
	return a.postMessage(ctx, client, target, p.Text, blocks)
}

func (a *slack) postMessage(ctx context.Context, client *http.Client, target Target, text string, blocks []map[string]any) error {
	if !slackID.MatchString(target.Room) || target.Thread != "" && !slackMessageTS.MatchString(target.Thread) || strings.TrimSpace(text) == "" {
		return ErrInvalid
	}
	message := struct {
		Channel     string           `json:"channel"`
		ThreadTS    string           `json:"thread_ts,omitempty"`
		Text        string           `json:"text"`
		Parse       string           `json:"parse"`
		Markdown    bool             `json:"mrkdwn"`
		UnfurlLinks bool             `json:"unfurl_links"`
		UnfurlMedia bool             `json:"unfurl_media"`
		Blocks      []map[string]any `json:"blocks,omitempty"`
	}{Channel: target.Room, ThreadTS: target.Thread, Text: slackText.Replace(text), Parse: "none", Blocks: blocks}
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
