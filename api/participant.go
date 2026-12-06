package api

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// Participant identifies an external IM author. Actor type describes the
// speaker in the room and never grants a privileged model-message role.
type Participant struct {
	ActorID                  string `json:"actor_id"`
	DisplayName              string `json:"display_name"`
	ActorType                string `json:"actor_type"`
	ReplyToExternalMessageID string `json:"reply_to_external_message_id,omitempty"`
}

func ValidExternalID(s string) bool {
	return s != "" && len(s) <= 256 && strings.TrimSpace(s) == s && utf8.ValidString(s) &&
		strings.IndexFunc(s, func(r rune) bool { return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) }) < 0
}

func (p Participant) Validate() error {
	if !ValidExternalID(p.ActorID) || !ValidExternalID(p.DisplayName) ||
		(p.ReplyToExternalMessageID != "" && !ValidExternalID(p.ReplyToExternalMessageID)) ||
		(p.ActorType != "HUMAN" && p.ActorType != "AGENT" && p.ActorType != "SYSTEM") {
		return ErrInvalid
	}
	return nil
}
