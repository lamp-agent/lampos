package evolution

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// CanonicalEventPayload accepts a single synthetic event. Reject duplicate
// keys and malformed Unicode before decoding. Never round an order number or
// timestamp through float64, even in nested objects.
func CanonicalEventPayload(raw string) (string, error) {
	const limit = 4096
	if !validFixtureObject(raw, limit) {
		return "", api.ErrInvalid
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var body map[string]any
	if decoder.Decode(&body) != nil {
		return "", api.ErrInvalid
	}
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if encoder.Encode(body) != nil || buf.Len()-1 > limit {
		return "", api.ErrInvalid
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

// ValidEventDecision validates a measured decision on a completed event
// trial. An absent observation is never proof of suppression.
func ValidEventDecision(value string) bool {
	return value == "publish" || value == "suppress"
}
