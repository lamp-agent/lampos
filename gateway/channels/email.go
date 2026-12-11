package channels

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/mail"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

type emailAdapter struct {
	endpoint string
	secret   string
	token    string
}

func newEmail(c Config, getenv func(string) string) (Adapter, error) {
	if !validBaseURL(c.BaseURL) {
		return nil, errors.New("email requires a reply webhook URL")
	}
	secret, err := requireSecret(c.SecretEnv, getenv)
	if err != nil {
		return nil, err
	}
	token, err := requireSecret(c.BotTokenEnv, getenv)
	if err != nil || token == secret {
		return nil, errors.New("invalid email webhook bearer token")
	}
	return &emailAdapter{endpoint: c.BaseURL, secret: secret, token: token}, nil
}

type inboundEmail struct {
	MessageID string `json:"message_id"`
	From      string `json:"from"`
	FromName  string `json:"from_name"`
	To        string `json:"to"`
	Subject   string `json:"subject"`
	Text      string `json:"text"`
	InReplyTo string `json:"in_reply_to"`
	ThreadID  string `json:"thread_id"`
}

type emailReply struct {
	To        string `json:"to"`
	Subject   string `json:"subject"`
	InReplyTo string `json:"in_reply_to"`
	ThreadID  string `json:"thread_id"`
	Text      string `json:"text"`
}

func validMailHeader(s string) bool {
	return len(s) <= 998 && utf8.ValidString(s) && strings.IndexFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.Is(unicode.Cf, r)
	}) == -1
}

// mailbox accepts a single mailbox and keeps the local part case-sensitive.
func mailbox(raw string) (string, string, error) {
	if !validMailHeader(raw) {
		return "", "", ErrInvalid
	}
	a, err := mail.ParseAddress(raw)
	if err != nil || !api.ValidExternalID(a.Address) {
		return "", "", ErrInvalid
	}
	at := strings.LastIndexByte(a.Address, '@')
	if at <= 0 {
		return "", "", ErrInvalid
	}
	addr := mail.Address{Address: a.Address[:at+1] + strings.ToLower(a.Address[at+1:])}
	// Address.String quotes local parts where needed, inside angle brackets.
	formatted := strings.TrimSuffix(strings.TrimPrefix(addr.String(), "<"), ">")
	if !api.ValidExternalID(formatted) {
		return "", "", ErrInvalid
	}
	return formatted, a.Name, nil
}

func mailThread(m inboundEmail) string {
	if m.ThreadID != "" {
		return m.ThreadID
	}
	if m.InReplyTo != "" {
		return m.InReplyTo
	}
	subject := strings.ToLower(strings.Join(strings.Fields(m.Subject), " "))
	for {
		prefix, rest, ok := strings.Cut(subject, ":")
		if !ok || (prefix != "re" && prefix != "fw" && prefix != "fwd") {
			break
		}
		subject = strings.TrimSpace(rest)
	}
	if subject == "" {
		return m.MessageID
	}
	digest := sha256.Sum256([]byte(subject))
	return "subject-" + hex.EncodeToString(digest[:])
}

func (a *emailAdapter) Decode(headers http.Header, body []byte, _ time.Time) (Ingress, error) {
	if !VerifySignature(headers, "X-Lamp-Signature-256", a.secret, body) {
		return Ingress{}, ErrUnauthorized
	}
	var m inboundEmail
	if !utf8.Valid(body) || json.Unmarshal(body, &m) != nil || !api.ValidExternalID(m.MessageID) ||
		(m.ThreadID != "" && !api.ValidExternalID(m.ThreadID)) || (m.InReplyTo != "" && !api.ValidExternalID(m.InReplyTo)) ||
		!validMailHeader(m.Subject) || (m.FromName != "" && !api.ValidExternalID(m.FromName)) {
		return Ingress{}, ErrInvalid
	}
	from, name, err := mailbox(m.From)
	if err != nil {
		return Ingress{}, err
	}
	to, _, err := mailbox(m.To)
	if err != nil {
		return Ingress{}, err
	}
	if m.FromName != "" {
		name = m.FromName
	}
	if !api.ValidExternalID(name) {
		name = from
	}
	text := m.Text
	if strings.TrimSpace(text) == "" {
		text = strings.TrimSpace(m.Subject)
		if text == "" {
			return Ingress{}, ErrInvalid
		}
	}
	// Subject and provider thread IDs may repeat across mailboxes on a relay.
	pair := sha256.Sum256([]byte(from + "\x00" + to))
	room := hex.EncodeToString(pair[:])
	thread := mailThread(m)
	message := &Message{
		ID: m.MessageID, Room: room, Thread: thread, ActorID: from, DisplayName: name,
		Text: text, Direct: true, Trigger: true,
		Target: Target{Room: room, Thread: thread, EmailTo: from, Subject: strings.TrimSpace(m.Subject), InReplyTo: m.MessageID},
	}
	if m.ThreadID == "" {
		message.EmailParentID = m.InReplyTo
	}
	return Ingress{Message: message}, nil
}

func (a *emailAdapter) Reply(ctx context.Context, client *http.Client, target Target, eventID, text string) error {
	to, _, err := mailbox(target.EmailTo)
	if err != nil || to != target.EmailTo || !api.ValidExternalID(target.InReplyTo) || !api.ValidExternalID(target.Thread) ||
		!validMailHeader(target.Subject) || !api.ValidExternalID(eventID) || strings.TrimSpace(text) == "" {
		return ErrInvalid
	}
	subject := target.Subject
	if subject != "" && !strings.HasPrefix(strings.ToLower(subject), "re:") {
		subject = "Re: " + subject
	}
	body, err := json.Marshal(emailReply{To: to, Subject: subject, InReplyTo: target.InReplyTo, ThreadID: target.Thread, Text: text})
	if err != nil {
		return ErrDelivery
	}
	mac := hmac.New(sha256.New, []byte(a.secret))
	mac.Write(body)
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+a.token)
	headers.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	headers.Set("X-Lamp-Event-ID", eventID)
	return postJSONHeaders(ctx, client, a.endpoint, headers, body, nil)
}
