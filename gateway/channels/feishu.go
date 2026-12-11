package channels

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type feishuAdapter struct {
	channelID                                                                 string
	baseURL, verificationToken, encryptKey, botID, appID, appSecret, botToken string
	tokenLock                                                                 chan struct{}
	cachedToken                                                               string
	refreshAt                                                                 time.Time
}

func newFeishu(c Config, getenv func(string) string) (Adapter, error) {
	verificationToken, err := requireSecret(c.SecretEnv, getenv)
	if err != nil {
		return nil, err
	}
	adapter := &feishuAdapter{
		channelID: c.ID, baseURL: c.BaseURL, verificationToken: verificationToken, botID: c.BotID, appID: c.ProviderAppID,
		tokenLock: make(chan struct{}, 1),
	}
	if adapter.baseURL == "" {
		adapter.baseURL = "https://open.feishu.cn"
	}
	if c.EncryptKeyEnv != "" {
		adapter.encryptKey, err = requireSecret(c.EncryptKeyEnv, getenv)
		if err != nil {
			return nil, err
		}
	}
	if c.BotTokenEnv != "" {
		adapter.botToken, err = requireSecret(c.BotTokenEnv, getenv)
	} else if c.ProviderAppID != "" {
		adapter.appSecret, err = requireSecret(c.AppSecretEnv, getenv)
	} else {
		return nil, errors.New("feishu requires a bot token or application credentials")
	}
	if err != nil {
		return nil, err
	}
	return adapter, nil
}

type feishuID struct {
	OpenID string `json:"open_id"`
}

type feishuEvent struct {
	Encrypt   string `json:"encrypt"`
	Type      string `json:"type"`
	Challenge string `json:"challenge"`
	Token     string `json:"token"`
	Header    struct {
		EventType string `json:"event_type"`
		Token     string `json:"token"`
		AppID     string `json:"app_id"`
	} `json:"header"`
	Event struct {
		Operator feishuID `json:"operator"`
		Action   struct {
			Tag   string `json:"tag"`
			Value struct {
				Approval string `json:"approval"`
			} `json:"value"`
		} `json:"action"`
		Context struct {
			MessageID string `json:"open_message_id"`
			Room      string `json:"open_chat_id"`
		} `json:"context"`
		Sender struct {
			Type string   `json:"sender_type"`
			ID   feishuID `json:"sender_id"`
		} `json:"sender"`
		Message struct {
			ID       string `json:"message_id"`
			ChatID   string `json:"chat_id"`
			ChatType string `json:"chat_type"`
			Type     string `json:"message_type"`
			Content  string `json:"content"`
			Mentions []struct {
				ID feishuID `json:"id"`
			} `json:"mentions"`
		} `json:"message"`
	} `json:"event"`
}

type feishuText struct {
	Text string `json:"text"`
}

func (a *feishuAdapter) Decode(headers http.Header, body []byte, now time.Time) (Ingress, error) {
	signature := headers.Get("X-Lark-Signature")
	verified := false
	if a.encryptKey != "" && len(headers.Values("X-Lark-Signature")) != 0 {
		if !a.verifySignature(headers, signature, body, now) {
			return Ingress{}, ErrUnauthorized
		}
		verified = true
	}
	var event feishuEvent
	if json.Unmarshal(body, &event) != nil {
		return Ingress{}, ErrInvalid
	}
	if event.Encrypt != "" {
		if a.encryptKey == "" {
			return Ingress{}, ErrUnauthorized
		}
		decoded, err := decryptFeishuEvent(a.encryptKey, event.Encrypt)
		if err != nil {
			return Ingress{}, ErrUnauthorized
		}
		event = feishuEvent{}
		if json.Unmarshal(decoded, &event) != nil {
			return Ingress{}, ErrUnauthorized
		}
	}
	if event.Type == "url_verification" {
		if !sameFeishuToken(event.Token, a.verificationToken) {
			return Ingress{}, ErrUnauthorized
		}
		if event.Challenge == "" {
			return Ingress{}, ErrInvalid
		}
		return Ingress{Response: map[string]string{"challenge": event.Challenge}}, nil
	}
	token := event.Header.Token
	if token == "" {
		token = event.Token
	}
	if a.encryptKey != "" && !verified {
		return Ingress{}, ErrUnauthorized
	}
	if (!verified || token != "") && !sameFeishuToken(token, a.verificationToken) {
		return Ingress{}, ErrUnauthorized
	}
	if a.appID != "" && event.Header.AppID != "" && event.Header.AppID != a.appID {
		return Ingress{}, ErrUnauthorized
	}
	if event.Header.EventType == "card.action.trigger" {
		if !verified || a.appID != "" && event.Header.AppID != a.appID {
			return Ingress{}, ErrUnauthorized
		}
		e := event.Event
		if e.Action.Tag != "button" || !api.ValidExternalID(e.Context.Room) || !api.ValidExternalID(e.Context.MessageID) ||
			!api.ValidExternalID(e.Operator.OpenID) || e.Operator.OpenID == a.botID {
			return Ingress{}, ErrInvalid
		}
		action := &ApprovalAction{ChannelID: a.channelID, ActorID: e.Operator.OpenID, Room: e.Context.Room, MessageID: e.Context.MessageID}
		if err := action.readButton(a.encryptKey, e.Action.Value.Approval); err != nil {
			return Ingress{}, err
		}
		return Ingress{Approval: action, Response: map[string]any{"toast": map[string]string{"type": "success", "content": "Decision recorded"}}}, nil
	}
	message, actor := event.Event.Message, event.Event.Sender
	if event.Header.EventType != "im.message.receive_v1" || actor.Type != "user" || actor.ID.OpenID == a.botID || message.Type != "text" {
		return Ingress{}, nil
	}
	if message.ChatID == "" || message.ID == "" || actor.ID.OpenID == "" || (message.ChatType != "p2p" && message.ChatType != "group") {
		return Ingress{}, ErrInvalid
	}
	var content feishuText
	if json.Unmarshal([]byte(message.Content), &content) != nil || strings.TrimSpace(content.Text) == "" {
		return Ingress{}, ErrInvalid
	}
	direct := message.ChatType == "p2p"
	mentioned := false
	for _, mention := range message.Mentions {
		if a.botID != "" && mention.ID.OpenID == a.botID {
			mentioned = true
			break
		}
	}
	return Ingress{Message: &Message{
		ID: message.ID, Room: message.ChatID, ActorID: actor.ID.OpenID, Text: content.Text,
		Direct: direct, Trigger: direct || mentioned, Target: Target{Room: message.ChatID},
	}}, nil
}

func (a *feishuAdapter) verifySignature(headers http.Header, signature string, body []byte, now time.Time) bool {
	stamp, nonce := headers.Get("X-Lark-Request-Timestamp"), headers.Get("X-Lark-Request-Nonce")
	if len(headers.Values("X-Lark-Signature")) != 1 || len(headers.Values("X-Lark-Request-Timestamp")) != 1 ||
		len(headers.Values("X-Lark-Request-Nonce")) != 1 || len(signature) != 2*sha256.Size || nonce == "" || !validTimestamp(stamp, now) {
		return false
	}
	received, err := hex.DecodeString(signature)
	if err != nil {
		return false
	}
	hash := sha256.New()
	hash.Write([]byte(stamp + nonce + a.encryptKey))
	hash.Write(body)
	return subtle.ConstantTimeCompare(received, hash.Sum(nil)) == 1
}

func sameFeishuToken(left, right string) bool {
	a, b := sha256.Sum256([]byte(left)), sha256.Sum256([]byte(right))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

func decryptFeishuEvent(key, encoded string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(raw) < 2*aes.BlockSize || len(raw)%aes.BlockSize != 0 {
		return nil, ErrInvalid
	}
	digest := sha256.Sum256([]byte(key))
	block, err := aes.NewCipher(digest[:])
	if err != nil {
		return nil, ErrInvalid
	}
	data := raw[aes.BlockSize:]
	cipher.NewCBCDecrypter(block, raw[:aes.BlockSize]).CryptBlocks(data, data)
	length := int(data[len(data)-1])
	// The URL verification challenge can be encrypted without a signature.
	// Check a full block of padding regardless of the decoded padding length.
	valid := subtle.ConstantTimeLessOrEq(1, length) & subtle.ConstantTimeLessOrEq(length, aes.BlockSize)
	for i := 1; i <= aes.BlockSize; i++ {
		required := subtle.ConstantTimeLessOrEq(i, length)
		match := subtle.ConstantTimeByteEq(data[len(data)-i], byte(length))
		valid &= (1 - required) | match
	}
	if valid != 1 {
		return nil, ErrInvalid
	}
	return data[:len(data)-length], nil
}

func (a *feishuAdapter) Reply(ctx context.Context, client *http.Client, target Target, eventID, text string) error {
	if strings.TrimSpace(text) == "" {
		return ErrInvalid
	}
	return a.postMessage(ctx, client, target, eventID, "text", feishuText{Text: text})
}

func (a *feishuAdapter) SendApproval(ctx context.Context, client *http.Client, target Target, eventID string, p ApprovalPrompt) error {
	buttons, err := p.buttons(a.channelID, a.encryptKey)
	if err != nil {
		return err
	}
	actions := make([]map[string]any, 0, len(buttons))
	for _, b := range buttons {
		actions = append(actions, map[string]any{
			"tag": "button", "text": map[string]string{"tag": "plain_text", "content": b.label},
			"value": map[string]string{"approval": b.value},
		})
	}
	card := map[string]any{"elements": []map[string]any{
		{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": p.Text}},
		{"tag": "action", "actions": actions},
	}}
	return a.postMessage(ctx, client, target, eventID, "interactive", card)
}

func (a *feishuAdapter) postMessage(ctx context.Context, client *http.Client, target Target, eventID, msgType string, message any) error {
	if target.Room == "" || eventID == "" {
		return ErrInvalid
	}
	token, err := a.accessToken(ctx, client)
	if err != nil {
		return err
	}
	content, err := json.Marshal(message)
	if err != nil {
		return ErrInvalid
	}
	// Use a stable Feishu request ID for retries of this outbox event.
	digest := sha256.Sum256([]byte(eventID))
	payload := map[string]string{
		"receive_id": target.Room, "msg_type": msgType, "content": string(content), "uuid": hex.EncodeToString(digest[:16]),
	}
	var response struct {
		Code *int `json:"code"`
	}
	if err := postJSON(ctx, client, a.baseURL+"/open-apis/im/v1/messages?receive_id_type=chat_id", token, payload, &response); err != nil {
		return err
	}
	if response.Code == nil || *response.Code != 0 {
		return errors.New("feishu rejected reply")
	}
	return nil
}

func (a *feishuAdapter) accessToken(ctx context.Context, client *http.Client) (string, error) {
	if a.botToken != "" {
		return a.botToken, nil
	}
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case a.tokenLock <- struct{}{}:
		defer func() { <-a.tokenLock }()
	}
	if a.cachedToken != "" && time.Now().Before(a.refreshAt) {
		return a.cachedToken, nil
	}
	var response struct {
		Code   *int   `json:"code"`
		Token  string `json:"tenant_access_token"`
		Expire int    `json:"expire"`
	}
	payload := map[string]string{"app_id": a.appID, "app_secret": a.appSecret}
	requestedAt := time.Now()
	if err := postJSON(ctx, client, a.baseURL+"/open-apis/auth/v3/tenant_access_token/internal", "", payload, &response); err != nil {
		return "", err
	}
	if response.Code == nil || *response.Code != 0 || response.Token == "" || len(response.Token) > 4096 ||
		strings.IndexFunc(response.Token, func(char rune) bool { return char < '!' || char > '~' }) >= 0 || response.Expire <= 0 || response.Expire > 7200 {
		return "", errors.New("feishu returned invalid tenant credentials")
	}
	a.cachedToken = response.Token
	lifetime := time.Duration(response.Expire) * time.Second
	a.refreshAt = requestedAt.Add(lifetime - min(time.Minute, lifetime/10))
	return a.cachedToken, nil
}
