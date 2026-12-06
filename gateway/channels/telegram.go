package channels

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"
)

var (
	telegramWebhookSecret = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)
	telegramBotToken      = regexp.MustCompile(`^[0-9]+:[A-Za-z0-9_-]{1,256}$`)
	telegramBotName       = regexp.MustCompile(`^[A-Za-z0-9_]{3,32}$`)
)

type telegram struct {
	baseURL  string
	secret   string
	botToken string
	botName  string
}

func newTelegram(c Config, getenv func(string) string) (Adapter, error) {
	secret, err := requireSecret(c.SecretEnv, getenv)
	if err != nil || !telegramWebhookSecret.MatchString(secret) {
		return nil, errors.New("invalid Telegram webhook secret configuration")
	}
	token, err := requireSecret(c.BotTokenEnv, getenv)
	if err != nil || len(token) > 280 || !telegramBotToken.MatchString(token) || token == secret {
		return nil, errors.New("invalid Telegram bot token configuration")
	}
	name := strings.TrimPrefix(c.BotName, "@")
	if !telegramBotName.MatchString(name) {
		return nil, errors.New("invalid Telegram bot username")
	}
	base := c.BaseURL
	if base == "" {
		base = "https://api.telegram.org"
	}
	return &telegram{baseURL: base, secret: secret, botToken: token, botName: "@" + name}, nil
}

type telegramEntity struct {
	Type   string `json:"type"`
	Offset int    `json:"offset"`
	Length int    `json:"length"`
}

type telegramUpdate struct {
	Message *struct {
		ID          int64            `json:"message_id"`
		Thread      int64            `json:"message_thread_id"`
		Text        string           `json:"text"`
		Caption     string           `json:"caption"`
		Entities    []telegramEntity `json:"entities"`
		CaptionTags []telegramEntity `json:"caption_entities"`
		SenderChat  json.RawMessage  `json:"sender_chat"`
		From        *struct {
			ID        int64  `json:"id"`
			Bot       bool   `json:"is_bot"`
			FirstName string `json:"first_name"`
			LastName  string `json:"last_name"`
		} `json:"from"`
		Chat struct {
			ID   int64  `json:"id"`
			Type string `json:"type"`
		} `json:"chat"`
	} `json:"message"`
}

func (a *telegram) Decode(headers http.Header, body []byte, _ time.Time) (Ingress, error) {
	if len(headers.Values("X-Telegram-Bot-Api-Secret-Token")) != 1 ||
		subtle.ConstantTimeCompare([]byte(headers.Get("X-Telegram-Bot-Api-Secret-Token")), []byte(a.secret)) != 1 {
		return Ingress{}, ErrUnauthorized
	}
	var update telegramUpdate
	if err := json.Unmarshal(body, &update); err != nil {
		return Ingress{}, ErrInvalid
	}
	m := update.Message
	if m == nil || m.From == nil || m.From.Bot || (len(m.SenderChat) != 0 && string(m.SenderChat) != "null") {
		return Ingress{}, nil
	}
	direct := m.Chat.Type == "private"
	if !direct && m.Chat.Type != "group" && m.Chat.Type != "supergroup" {
		return Ingress{}, nil
	}
	message, entities := m.Text, m.Entities
	if message == "" {
		message, entities = m.Caption, m.CaptionTags
	}
	if strings.TrimSpace(message) == "" {
		return Ingress{}, nil
	}
	if m.ID <= 0 || m.Chat.ID == 0 || m.From.ID <= 0 || m.Thread < 0 {
		return Ingress{}, ErrInvalid
	}
	room, actor := strconv.FormatInt(m.Chat.ID, 10), strconv.FormatInt(m.From.ID, 10)
	name := strings.TrimSpace(m.From.FirstName + " " + m.From.LastName)
	if name == "" || len(name) > 256 || strings.ContainsFunc(name, func(r rune) bool {
		return unicode.IsControl(r) || unicode.Is(unicode.Cf, r)
	}) {
		name = actor
	}
	thread := ""
	if m.Thread > 0 {
		thread = strconv.FormatInt(m.Thread, 10)
	}
	return Ingress{Message: &Message{
		ID: strconv.FormatInt(m.ID, 10), Room: room, Thread: thread, ActorID: actor,
		DisplayName: name, Text: message, Direct: direct, Trigger: direct || a.mentioned(message, entities),
		Target: Target{Room: room, Thread: thread},
	}}, nil
}

func (a *telegram) mentioned(text string, entities []telegramEntity) bool {
	if len(entities) == 0 {
		return false
	}
	// Telegram's entity offsets count UTF-16 code units, including surrogate pairs.
	units := utf16.Encode([]rune(text))
	for _, e := range entities {
		if e.Type != "mention" || e.Offset < 0 || e.Offset > len(units) || e.Length != len(a.botName) || e.Length > len(units)-e.Offset {
			continue
		}
		if strings.EqualFold(string(utf16.Decode(units[e.Offset:e.Offset+e.Length])), a.botName) {
			return true
		}
	}
	return false
}

type telegramReply struct {
	Chat   int64  `json:"chat_id"`
	Thread int64  `json:"message_thread_id,omitempty"`
	Text   string `json:"text"`
}

func (a *telegram) Reply(ctx context.Context, client *http.Client, target Target, _ string, text string) error {
	chat, err := strconv.ParseInt(target.Room, 10, 64)
	if err != nil || chat == 0 {
		return ErrInvalid
	}
	var thread int64
	if target.Thread != "" {
		thread, err = strconv.ParseInt(target.Thread, 10, 64)
		if err != nil || thread <= 0 {
			return ErrInvalid
		}
	}
	if strings.TrimSpace(text) == "" {
		return ErrInvalid
	}
	endpoint := a.baseURL + "/bot" + a.botToken + "/sendMessage"
	start, units, part := 0, 0, 0
	for at, r := range text {
		width := utf16.RuneLen(r)
		if units+width > 4096 {
			if err := sendReplyPart(ctx, part, func() error {
				return sendTelegramReply(ctx, client, endpoint, telegramReply{chat, thread, text[start:at]})
			}); err != nil {
				return err
			}
			part++
			start, units = at, 0
		}
		units += width
	}
	if part > 0 {
		return sendReplyPart(ctx, part, func() error {
			return sendTelegramReply(ctx, client, endpoint, telegramReply{chat, thread, text[start:]})
		})
	}
	return sendTelegramReply(ctx, client, endpoint, telegramReply{chat, thread, text[start:]})
}

func sendTelegramReply(ctx context.Context, client *http.Client, endpoint string, message telegramReply) error {
	var result struct {
		OK bool `json:"ok"`
	}
	if err := postJSON(ctx, client, endpoint, "", message, &result); err != nil {
		return err
	}
	if !result.OK {
		return ErrDelivery
	}
	return nil
}
