package channels

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
)

var whatsappNumber = regexp.MustCompile(`^[0-9]{1,32}$`)

type whatsapp struct {
	phoneID     string
	endpoint    string
	tokenDigest [sha256.Size]byte
	appSecret   string
	accessToken string
}

func newWhatsApp(c Config, getenv func(string) string) (*whatsapp, error) {
	if !whatsappNumber.MatchString(c.PhoneNumberID) {
		return nil, errors.New("invalid WhatsApp phone number ID")
	}
	verifyToken, err := requireSecret(c.SecretEnv, getenv)
	if err != nil {
		return nil, err
	}
	appSecret := verifyToken
	if c.AppSecretEnv != "" {
		appSecret, err = requireSecret(c.AppSecretEnv, getenv)
		if err != nil {
			return nil, err
		}
	}
	accessToken, err := requireSecret(c.BotTokenEnv, getenv)
	if err != nil || accessToken == verifyToken || accessToken == appSecret {
		return nil, errors.New("invalid WhatsApp access token configuration")
	}
	base := strings.TrimRight(c.BaseURL, "/")
	if base == "" {
		base = "https://graph.facebook.com"
	}
	return &whatsapp{
		phoneID: c.PhoneNumberID, endpoint: base + "/v21.0/" + c.PhoneNumberID + "/messages",
		tokenDigest: sha256.Sum256([]byte(verifyToken)), appSecret: appSecret, accessToken: accessToken,
	}, nil
}

func (a *whatsapp) VerifyChallenge(query url.Values) (string, error) {
	token := sha256.Sum256([]byte(query.Get("hub.verify_token")))
	if len(query["hub.mode"]) != 1 || query.Get("hub.mode") != "subscribe" ||
		len(query["hub.verify_token"]) != 1 || subtle.ConstantTimeCompare(token[:], a.tokenDigest[:]) != 1 {
		return "", ErrUnauthorized
	}
	challenge := query.Get("hub.challenge")
	if len(query["hub.challenge"]) != 1 || !api.ValidExternalID(challenge) {
		return "", ErrInvalid
	}
	return challenge, nil
}

type whatsappValue struct {
	Metadata struct {
		PhoneID string `json:"phone_number_id"`
		Display string `json:"display_phone_number"`
	} `json:"metadata"`
	Contacts []struct {
		ID      string `json:"wa_id"`
		Profile struct {
			Name string `json:"name"`
		} `json:"profile"`
	} `json:"contacts"`
	Messages []struct {
		ID   string `json:"id"`
		From string `json:"from"`
		Type string `json:"type"`
		Text struct {
			Body string `json:"body"`
		} `json:"text"`
	} `json:"messages"`
}

func (a *whatsapp) Decode(headers http.Header, body []byte, _ time.Time) (Ingress, error) {
	if !VerifySignature(headers, "X-Hub-Signature-256", a.appSecret, body) {
		return Ingress{}, ErrUnauthorized
	}
	var webhook struct {
		Object string `json:"object"`
		Entry  []struct {
			Changes []struct {
				Field string        `json:"field"`
				Value whatsappValue `json:"value"`
			} `json:"changes"`
		} `json:"entry"`
	}
	if err := json.Unmarshal(body, &webhook); err != nil {
		return Ingress{}, ErrInvalid
	}
	if webhook.Object != "whatsapp_business_account" {
		return Ingress{}, nil
	}
	var messages []Message
	for _, entry := range webhook.Entry {
		for _, change := range entry.Changes {
			if change.Field != "messages" || len(change.Value.Messages) == 0 {
				continue
			}
			if !whatsappNumber.MatchString(change.Value.Metadata.PhoneID) {
				return Ingress{}, ErrUnauthorized
			}
			if change.Value.Metadata.PhoneID != a.phoneID {
				continue
			}
			batch, err := change.Value.textMessages()
			if err != nil {
				return Ingress{}, err
			}
			messages = append(messages, batch...)
		}
	}
	if len(messages) == 1 {
		return Ingress{Message: &messages[0]}, nil
	}
	return Ingress{Messages: messages}, nil
}

func (v whatsappValue) textMessages() ([]Message, error) {
	names := make(map[string]string, len(v.Contacts))
	for _, c := range v.Contacts {
		if api.ValidExternalID(c.Profile.Name) {
			names[c.ID] = c.Profile.Name
		}
	}
	ownNumber := strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, v.Metadata.Display)
	var messages []Message
	for _, m := range v.Messages {
		if m.Type != "text" || strings.TrimSpace(m.Text.Body) == "" || (ownNumber != "" && m.From == ownNumber) {
			continue
		}
		if !whatsappNumber.MatchString(m.From) || !api.ValidExternalID(m.ID) {
			return nil, ErrInvalid
		}
		name := names[m.From]
		if name == "" {
			name = m.From
		}
		messages = append(messages, Message{
			ID: m.ID, Room: m.From, ActorID: m.From, DisplayName: name, Text: m.Text.Body,
			Direct: true, Trigger: true, Target: Target{Room: m.From, Thread: m.ID},
		})
	}
	return messages, nil
}

func (a *whatsapp) Reply(ctx context.Context, client *http.Client, target Target, _ string, text string) error {
	if !whatsappNumber.MatchString(target.Room) || strings.TrimSpace(text) == "" ||
		(target.Thread != "" && !api.ValidExternalID(target.Thread)) {
		return ErrInvalid
	}
	payload := struct {
		Product string            `json:"messaging_product"`
		To      string            `json:"to"`
		Type    string            `json:"type"`
		Text    map[string]string `json:"text"`
		Context map[string]string `json:"context,omitempty"`
	}{Product: "whatsapp", To: target.Room, Type: "text"}
	if target.Thread != "" {
		payload.Context = map[string]string{"message_id": target.Thread}
	}
	part := 0
	for chunk := range slices.Chunk([]rune(text), 4096) {
		payload.Text = map[string]string{"body": string(chunk)}
		if err := sendReplyPart(ctx, part, func() error {
			var ack struct {
				Messages []struct{ ID string } `json:"messages"`
			}
			if err := postJSON(ctx, client, a.endpoint, a.accessToken, payload, &ack); err != nil {
				return err
			}
			if len(ack.Messages) != 1 || !api.ValidExternalID(ack.Messages[0].ID) {
				return ErrDelivery
			}
			return nil
		}); err != nil {
			return err
		}
		part++
	}
	return nil
}
