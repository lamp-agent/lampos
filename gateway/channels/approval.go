package channels

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
)

// ApprovalAction combines the issued button's decision with identities from
// the authenticated provider envelope. The runtime authorizes the decision.
type ApprovalAction struct {
	ChannelID, Room, Thread, ActorID, MessageID string
	RunID, InteractionID, Decision              string
}

type ApprovalPrompt struct {
	RunID, InteractionID, Text string
	AllowApprove, AllowReject  bool
}

type ApprovalSender interface {
	SendApproval(context.Context, *http.Client, Target, string, ApprovalPrompt) error
}

// ApprovalDelivery is available only for bindings with authenticated button callbacks.
func ApprovalDelivery(adapter Adapter) (ApprovalSender, bool) {
	sender, ok := adapter.(ApprovalSender)
	if a, feishu := adapter.(*feishuAdapter); feishu && a.encryptKey == "" {
		return nil, false
	}
	return sender, ok
}

type approvalButton struct{ label, value string }

// Telegram limits callback_data to 64 bytes, and a client can supply forged
// data to its bot. Encode two UUIDs, a decision byte and a 120-bit MAC in
// exactly 64 base64url characters. All adapters use the same button contract.
func (p ApprovalPrompt) buttons(channel, key string) ([]approvalButton, error) {
	if strings.TrimSpace(p.Text) == "" || len(p.Text) > 3000 || !p.AllowApprove && !p.AllowReject || key == "" {
		return nil, ErrInvalid
	}
	var payload [33]byte
	for i, id := range []string{p.RunID, p.InteractionID} {
		if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
			return nil, ErrInvalid
		}
		raw, err := hex.DecodeString(strings.ReplaceAll(id, "-", ""))
		if err != nil || len(raw) != 16 {
			return nil, ErrInvalid
		}
		copy(payload[i*16:], raw)
	}
	var buttons []approvalButton
	for _, b := range []struct {
		enabled bool
		label   string
	}{{p.AllowApprove, "Approve"}, {p.AllowReject, "Reject"}} {
		if b.enabled {
			payload[32] = b.label[0]
			signed := append(payload[:], buttonMAC(channel, key, payload[:])...)
			buttons = append(buttons, approvalButton{b.label, base64.RawURLEncoding.EncodeToString(signed)})
		}
	}
	return buttons, nil
}

func buttonMAC(channel, key string, payload []byte) []byte {
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte("lampos/channel-approval/v1\x00" + channel + "\x00"))
	mac.Write(payload)
	return mac.Sum(nil)[:15]
}

func (a *ApprovalAction) readButton(key, value string) error {
	if len(value) != 64 || key == "" {
		return ErrInvalid
	}
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || len(raw) != 48 {
		return ErrInvalid
	}
	if !hmac.Equal(raw[33:], buttonMAC(a.ChannelID, key, raw[:33])) {
		return ErrUnauthorized
	}
	switch raw[32] {
	case 'A':
		a.Decision = "APPROVE"
	case 'R':
		a.Decision = "REJECT"
	default:
		return ErrInvalid
	}
	a.RunID, a.InteractionID = buttonUUID(raw[:16]), buttonUUID(raw[16:32])
	return nil
}

func buttonUUID(b []byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
