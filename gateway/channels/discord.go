package channels

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf16"
)

type discordAdapter struct {
	baseURL, applicationID string
	publicKey              ed25519.PublicKey
}

func newDiscord(c Config, getenv func(string) string) (Adapter, error) {
	rawKey, err := requireSecret(c.SecretEnv, getenv)
	if err != nil {
		return nil, err
	}
	key, err := hex.DecodeString(rawKey)
	if err != nil || len(key) != ed25519.PublicKeySize || !discordSnowflake(c.BotID) {
		return nil, errors.New("discord requires an Ed25519 public key and application ID")
	}
	baseURL := c.BaseURL
	if baseURL == "" {
		baseURL = "https://discord.com/api/v10"
	}
	return &discordAdapter{baseURL: baseURL, applicationID: c.BotID, publicKey: ed25519.PublicKey(key)}, nil
}

type discordUser struct {
	ID       string `json:"id"`
	Username string `json:"username"`
	Bot      bool   `json:"bot"`
}

type discordOption struct {
	Value   json.RawMessage `json:"value"`
	Options []discordOption `json:"options"`
}

type discordInteraction struct {
	Type          int    `json:"type"`
	ID            string `json:"id"`
	ApplicationID string `json:"application_id"`
	GuildID       string `json:"guild_id"`
	ChannelID     string `json:"channel_id"`
	Token         string `json:"token"`
	Channel       struct {
		ID string `json:"id"`
	} `json:"channel"`
	User   discordUser `json:"user"`
	Member struct {
		User discordUser `json:"user"`
	} `json:"member"`
	Data struct {
		Type     int             `json:"type"`
		Name     string          `json:"name"`
		TargetID string          `json:"target_id"`
		Options  []discordOption `json:"options"`
		Resolved struct {
			Messages map[string]struct {
				Content string `json:"content"`
			} `json:"messages"`
		} `json:"resolved"`
	} `json:"data"`
}

type discordResponse struct {
	Type int `json:"type"`
}

func (a *discordAdapter) Decode(headers http.Header, body []byte, now time.Time) (Ingress, error) {
	timestamp := headers.Get("X-Signature-Timestamp")
	rawSignature := headers.Get("X-Signature-Ed25519")
	if len(headers.Values("X-Signature-Timestamp")) != 1 || len(headers.Values("X-Signature-Ed25519")) != 1 ||
		len(rawSignature) != 2*ed25519.SignatureSize || !validTimestamp(timestamp, now) {
		return Ingress{}, ErrUnauthorized
	}
	signature, err := hex.DecodeString(rawSignature)
	if err != nil || !ed25519.Verify(a.publicKey, append([]byte(timestamp), body...), signature) {
		return Ingress{}, ErrUnauthorized
	}
	var event discordInteraction
	if json.Unmarshal(body, &event) != nil {
		return Ingress{}, ErrInvalid
	}
	if event.ApplicationID != a.applicationID {
		return Ingress{}, ErrUnauthorized
	}
	if event.Type == 1 {
		return Ingress{Response: discordResponse{Type: 1}}, nil
	}
	if event.Type != 2 || (event.Data.Type != 1 && event.Data.Type != 3) {
		return Ingress{}, nil
	}
	actor := event.User
	if event.Member.User.ID != "" {
		actor = event.Member.User
	}
	if actor.Bot || actor.ID == a.applicationID {
		return Ingress{}, nil
	}
	room := event.ChannelID
	if room == "" {
		room = event.Channel.ID
	}
	if !discordSnowflake(room) || !discordSnowflake(event.ID) || !discordSnowflake(actor.ID) || !discordToken(event.Token) {
		return Ingress{}, ErrInvalid
	}
	prompt := event.Data.Name
	if event.Data.Type == 3 {
		selected, ok := event.Data.Resolved.Messages[event.Data.TargetID]
		if !ok {
			return Ingress{}, ErrInvalid
		}
		prompt += "\n" + selected.Content
	} else {
		var pieces []string
		discordOptions(event.Data.Options, &pieces, 0)
		if len(pieces) > 0 {
			prompt = strings.Join(pieces, " ")
		}
	}
	if strings.TrimSpace(prompt) == "" {
		return Ingress{}, ErrInvalid
	}
	return Ingress{
		Response: discordResponse{Type: 5},
		Message: &Message{
			ID: event.ID, Room: room, ActorID: actor.ID, DisplayName: actor.Username, Text: prompt,
			Direct: event.GuildID == "", Trigger: true, Target: Target{Room: room, Credential: event.Token},
		},
	}, nil
}

func discordOptions(options []discordOption, pieces *[]string, depth int) {
	if depth >= 3 {
		return
	}
	for _, option := range options {
		var value string
		if json.Unmarshal(option.Value, &value) == nil && value != "" {
			*pieces = append(*pieces, value)
		}
		discordOptions(option.Options, pieces, depth+1)
	}
}

func discordSnowflake(value string) bool {
	if len(value) == 0 || len(value) > 20 || value[0] == '0' {
		return false
	}
	for _, char := range value {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func discordToken(value string) bool {
	if len(value) == 0 || len(value) > 1024 {
		return false
	}
	for _, char := range value {
		if (char < 'a' || char > 'z') && (char < 'A' || char > 'Z') && (char < '0' || char > '9') && char != '-' && char != '_' && char != '.' {
			return false
		}
	}
	return value != "." && value != ".."
}

func (a *discordAdapter) Reply(ctx context.Context, client *http.Client, target Target, _ string, text string) error {
	if !discordToken(target.Credential) || strings.TrimSpace(text) == "" {
		return ErrInvalid
	}
	url := a.baseURL + "/webhooks/" + a.applicationID + "/" + target.Credential + "?wait=true"
	// Discord measures message length in UTF-16 code units and permits at most
	// five follow-ups for a user-installed app in servers without an install.
	chunks := discordReplyChunks(text)
	if len(chunks) > 5 {
		return errors.New("discord reply exceeds follow-up length limit")
	}
	for part, chunk := range chunks {
		payload := map[string]any{
			"content": chunk, "allowed_mentions": map[string]any{"parse": []string{}},
		}
		send := func() error { return postJSON(ctx, client, url, "", payload, nil) }
		if len(chunks) == 1 {
			return send()
		}
		if err := sendReplyPart(ctx, part, send); err != nil {
			return err
		}
	}
	return nil
}

func discordReplyChunks(text string) []string {
	var chunks []string
	start, units := 0, 0
	for index, char := range text {
		size := utf16.RuneLen(char)
		if units+size > 2000 {
			chunks = append(chunks, text[start:index])
			start, units = index, 0
		}
		units += size
	}
	return append(chunks, text[start:])
}
