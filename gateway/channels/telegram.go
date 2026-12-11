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

	"github.com/lamp-agent/lampos/api"
)

var (
	telegramWebhookSecret = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)
	telegramBotToken      = regexp.MustCompile(`^[0-9]+:[A-Za-z0-9_-]{1,256}$`)
	telegramBotName       = regexp.MustCompile(`^[A-Za-z0-9_]{3,32}$`)
)

type telegram struct {
	channelID string
	baseURL   string
	secret    string
	botToken  string
	botName   string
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
	return &telegram{channelID: c.ID, baseURL: base, secret: secret, botToken: token, botName: "@" + name}, nil
}

type telegramEntity struct {
	Type   string `json:"type"`
	Offset int    `json:"offset"`
	Length int    `json:"length"`
}

type telegramUpdate struct {
	Message  *telegramMessage `json:"message"`
	Callback *struct {
		ID      string           `json:"id"`
		Data    string           `json:"data"`
		Message *telegramMessage `json:"message"`
		From    telegramUser     `json:"from"`
	} `json:"callback_query"`
}

type telegramUser struct {
	ID        int64  `json:"id"`
	Bot       bool   `json:"is_bot"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name"`
}

type telegramMessage struct {
	ID          int64            `json:"message_id"`
	Thread      int64            `json:"message_thread_id"`
	Text        string           `json:"text"`
	Caption     string           `json:"caption"`
	Entities    []telegramEntity `json:"entities"`
	CaptionTags []telegramEntity `json:"caption_entities"`
	SenderChat  json.RawMessage  `json:"sender_chat"`
	From        *telegramUser    `json:"from"`
	Chat        struct {
		ID   int64  `json:"id"`
		Type string `json:"type"`
	} `json:"chat"`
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
	if q := update.Callback; q != nil {
		m := q.Message
		if update.Message != nil || !api.ValidExternalID(q.ID) || q.From.ID <= 0 || q.From.Bot ||
			m == nil || m.ID <= 0 || m.Chat.ID == 0 || m.Thread < 0 ||
			m.Chat.Type != "private" && m.Chat.Type != "group" && m.Chat.Type != "supergroup" {
			return Ingress{}, ErrInvalid
		}
		action := &ApprovalAction{ChannelID: a.channelID, ActorID: strconv.FormatInt(q.From.ID, 10),
			MessageID: strconv.FormatInt(m.ID, 10), Room: strconv.FormatInt(m.Chat.ID, 10)}
		if m.Thread > 0 {
			action.Thread = strconv.FormatInt(m.Thread, 10)
		}
		if err := action.readButton(a.secret, q.Data); err != nil {
			return Ingress{}, err
		}
		return Ingress{Approval: action, Response: map[string]string{"method": "answerCallbackQuery", "callback_query_id": q.ID}}, nil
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
	Chat   int64           `json:"chat_id"`
	Thread int64           `json:"message_thread_id,omitempty"`
	Text   string          `json:"text"`
	Markup *telegramMarkup `json:"reply_markup,omitempty"`
}

type telegramMarkup struct {
	Keyboard [][]map[string]string `json:"inline_keyboard"`
}

func telegramMessageFor(target Target, text string) (telegramReply, error) {
	chat, err := strconv.ParseInt(target.Room, 10, 64)
	if err != nil || chat == 0 {
		return telegramReply{}, ErrInvalid
	}
	var thread int64
	if target.Thread != "" {
		thread, err = strconv.ParseInt(target.Thread, 10, 64)
		if err != nil || thread <= 0 {
			return telegramReply{}, ErrInvalid
		}
	}
	if strings.TrimSpace(text) == "" {
		return telegramReply{}, ErrInvalid
	}
	return telegramReply{Chat: chat, Thread: thread, Text: text}, nil
}

func (a *telegram) SendApproval(ctx context.Context, client *http.Client, target Target, _ string, p ApprovalPrompt) error {
	message, err := telegramMessageFor(target, p.Text)
	if err != nil {
		return err
	}
	buttons, err := p.buttons(a.channelID, a.secret)
	if err != nil {
		return err
	}
	row := make([]map[string]string, 0, len(buttons))
	for _, b := range buttons {
		row = append(row, map[string]string{"text": b.label, "callback_data": b.value})
	}
	message.Markup = &telegramMarkup{Keyboard: [][]map[string]string{row}}
	return sendTelegramReply(ctx, client, a.baseURL+"/bot"+a.botToken+"/sendMessage", message)
}

func (a *telegram) Reply(ctx context.Context, client *http.Client, target Target, _ string, text string) error {
	message, err := telegramMessageFor(target, text)
	if err != nil {
		return err
	}
	endpoint := a.baseURL + "/bot" + a.botToken + "/sendMessage"
	start, units, part := 0, 0, 0
	for at, r := range text {
		width := utf16.RuneLen(r)
		if units+width > 4096 {
			if err := sendReplyPart(ctx, part, func() error {
				message.Text = text[start:at]
				return sendTelegramReply(ctx, client, endpoint, message)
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
			message.Text = text[start:]
			return sendTelegramReply(ctx, client, endpoint, message)
		})
	}
	return sendTelegramReply(ctx, client, endpoint, message)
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
