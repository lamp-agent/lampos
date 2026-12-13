package app

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"mime"
	"net/url"
	"regexp"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/redaction"
	"github.com/lamp-agent/lampos/app/stream"
)

// The IM ledger persists a closed display contract. Do not embed an upstream
// event or map here. In particular, tool output and admission metadata are
// never a fallback for a missing answer.
type imMessage struct {
	MessageID     string       `json:"message_id"`
	Position      uint64       `json:"im_seq"`
	Display       string       `json:"display"`
	ID            string       `json:"id"`
	Session       string       `json:"session_id"`
	SourceSession string       `json:"source_session_id,omitempty"`
	Seq           uint64       `json:"seq_no"`
	Run           string       `json:"run_id,omitempty"`
	Subtype       string       `json:"subtype,omitempty"`
	Role          api.Role     `json:"role"`
	Modality      api.Modality `json:"modality"`
	Text          string       `json:"text,omitempty"`
	PersonalPulse bool         `json:"personal_pulse,omitempty"`
	Tool          *imTool      `json:"tool,omitempty"`
	Call          *imCall      `json:"call,omitempty"`
	Media         []imMedia    `json:"media,omitempty"`
}

type imCall struct {
	CallID string `json:"call_id"`
	TurnID string `json:"turn_id"`
	TTFA   *int64 `json:"ttfa_ms,omitempty"`
}

type imMedia struct {
	URI  string `json:"uri"`
	MIME string `json:"mime"`
}

type imTool struct {
	ToolCallID string                      `json:",omitempty"`
	ToolCalls  []struct{ ID, Name string } `json:",omitempty"`
}

var imIdentifier = regexp.MustCompile(`^[A-Za-z0-9._:+-]{1,256}$`)

func imID(v string) bool {
	return imIdentifier.MatchString(v) && redaction.RedactSecrets(v) == v && !stream.HasTransientCredential(v)
}

func imText(text string) string {
	safe := redaction.RedactSecrets(text)
	if stream.HasTransientCredential(safe) {
		return "[redacted]"
	}
	if safe == strings.TrimSpace(text) {
		return text // Preserve indentation in code and pasted user messages.
	}
	return safe
}

func imNarrative(id, answer string) string {
	lexer := stream.NewLexer(id)
	var text strings.Builder
	for _, t := range append(lexer.Feed([]byte(answer)), lexer.Finish()...) {
		if t.Type == stream.TextDelta {
			text.WriteString(t.Text)
		}
	}
	return imText(text.String())
}

func imAttachments(items []imMedia) []imMedia {
	safe := items[:0]
	for _, item := range items {
		u, err := url.Parse(item.URI)
		if err != nil || (u.Scheme != "s3" && u.Scheme != "artifact") || u.User != nil || u.Host == "" ||
			u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || stream.HasTransientCredential(u.Path) ||
			redaction.RedactSecrets(u.Host+u.Path) != u.Host+u.Path {
			continue
		}
		mediaType, _, err := mime.ParseMediaType(item.MIME)
		if err == nil && len(mediaType) <= 128 && redaction.RedactSecrets(mediaType) == mediaType {
			safe = append(safe, imMedia{URI: item.URI, MIME: mediaType})
		}
	}
	return safe
}

// toIM maps only public, committed facts. The canonical event id and position
// remain the anchors for completed stream turns and timeline operations.
// im_seq is assigned by the app when appending the message.
func toIM(o principal, raw fields) (imMessage, bool, error) {
	var m imMessage
	display, err := json.Marshal(displayHistory(raw))
	if err != nil || json.Unmarshal(display, &m) != nil || m.Session != o.session || !imID(m.ID) || m.Seq == 0 ||
		(m.SourceSession != "" && !imID(m.SourceSession)) {
		return imMessage{}, false, api.ErrInvalid
	}
	if !imID(m.Run) {
		m.Run = ""
	}
	if m.Subtype != "STEER" {
		m.Subtype = ""
	}
	if m.Call != nil && (!imID(m.Call.CallID) || !imID(m.Call.TurnID)) {
		m.Call = nil
	}
	if m.Call != nil && m.Call.TTFA != nil && *m.Call.TTFA < 0 {
		m.Call.TTFA = nil
	}
	if m.SourceSession != "" && m.SourceSession != m.Session {
		m.Media = nil
	}
	m.Media = imAttachments(m.Media)
	switch {
	case m.Modality == api.ToolUse && (m.Role == api.Assistant || m.Role == api.Tool) && m.Tool != nil:
		m.Display = "activity"
		m.Text, m.Call, m.Media = "", nil, nil
		if !imID(m.Tool.ToolCallID) {
			m.Tool.ToolCallID = ""
		}
		calls := m.Tool.ToolCalls[:0]
		for _, call := range m.Tool.ToolCalls {
			if imID(call.ID) && imID(call.Name) {
				calls = append(calls, call)
			}
		}
		m.Tool.ToolCalls = calls
		if len(calls) == 0 && m.Tool.ToolCallID == "" {
			return m, false, nil
		}
	case m.Role != api.User && m.Role != api.Assistant:
		return m, false, nil
	case m.PersonalPulse:
		m.Display, m.Text = "pulse", imText(m.Text)
	case m.Modality == api.AudioCall || m.Modality == api.VideoCall:
		m.Display, m.Text = "voice", imText(m.Text)
	case m.Modality == api.Text || m.Modality == api.Image:
		m.Display = "text"
		if len(m.Media) > 0 || m.Modality == api.Image {
			m.Display = "media"
		}
		if m.Role == api.Assistant && m.Call == nil {
			// Ordinary assistant text is omitted from the legacy /events
			// projection. Parse the immutable answer for a plain fallback.
			var answer string
			if err = json.Unmarshal(raw["text"], &answer); err == nil {
				m.Text = imNarrative(m.ID, answer)
			}
		} else {
			m.Text = imText(m.Text)
		}
	default:
		return m, false, nil
	}
	stable := sha256.Sum256([]byte(strings.Join([]string{o.key(), o.im.dot, o.agent, m.SourceSession, m.ID}, "\x00")))
	m.MessageID = "lm_" + hex.EncodeToString(stable[:16])
	return m, true, nil
}
