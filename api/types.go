// Package api defines wire-independent identities shared across lamp components.
package api

import (
	"errors"
	"fmt"
	"unicode/utf8"
)

var ErrInvalid = errors.New("invalid input")
var ErrForbidden = errors.New("operation forbidden")
var ErrConflict = errors.New("conflict")
var ErrRunCanceled = errors.New("run canceled by owner")
var ErrQuotaExceeded = errors.New("quota exceeded")

// BriefingCheckpointVersion gates a restricted business event run from its
// first claim. A v1 worker ignores new input fields and must not acquire it.
const BriefingCheckpointVersion = 2

// Scope is derived from authenticated identity by the gateway.
type Scope struct {
	TenantID, UserID string
}

func (s Scope) Validate() error {
	if s.TenantID == "" || s.UserID == "" {
		return fmt.Errorf("%w: incomplete owner scope", ErrInvalid)
	}
	if !utf8.ValidString(s.TenantID) || !utf8.ValidString(s.UserID) {
		return fmt.Errorf("%w: owner identities must be UTF-8", ErrInvalid)
	}
	return nil
}

type Attachment struct {
	URI, MIME string
}

type Role string

const (
	User      Role = "user"
	Assistant Role = "assistant"
	System    Role = "system"
	Tool      Role = "tool"
)

type Modality string

const (
	Text        Modality = "TEXT"
	Image       Modality = "IMAGE"
	AudioCall   Modality = "AUDIO_CALL"
	VideoCall   Modality = "VIDEO_CALL"
	ToolUse     Modality = "TOOL"
	Summary     Modality = "COMPACTION_SUMMARY"
	SystemEvent Modality = "SYSTEM"
)
