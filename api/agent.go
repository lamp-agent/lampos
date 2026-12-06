package api

import (
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
)

const DefaultAgentID = "dot-default"

var agentSlug = regexp.MustCompile("^[a-z][a-z0-9]*(-[a-z0-9]+)*$")

// ValidAgentID is also safe for a portable workspace directory component.
func ValidAgentID(id string) bool {
	if len(id) > 64 {
		return false
	}
	id = strings.TrimPrefix(id, "sys.")
	if !agentSlug.MatchString(id) {
		return false
	}
	switch id {
	case "aux", "con", "nul", "prn":
		return false
	}
	return len(id) != 4 || id[3] < '0' || id[3] > '9' || !strings.HasPrefix(id, "com") && !strings.HasPrefix(id, "lpt")
}

// NormalizeAgentRef requires an explicit agent name and positive blueprint revision.
func NormalizeAgentRef(id string, version int) (string, int, error) {
	if !ValidAgentID(id) || version < 1 {
		return "", 0, ErrInvalid
	}
	return id, version, nil
}

// IsSystemAgentID accepts only a canonical system ID, never a channel or pin.
func IsSystemAgentID(id string) bool {
	return strings.HasPrefix(id, "sys.") && ValidAgentID(id)
}

// ParseAgentReference parses a handoff target. Only platform specialists have
// channels. A zero pin follows the current release, a positive pin is immutable.
func ParseAgentReference(ref string) (id string, pin int, err error) {
	id, channel, hasChannel := strings.Cut(ref, "@")
	if !ValidAgentID(id) || hasChannel && !IsSystemAgentID(id) {
		return "", 0, ErrInvalid
	}
	if !hasChannel || channel == "stable" {
		return id, 0, nil
	}
	digits, ok := strings.CutPrefix(channel, "v")
	n, e := strconv.ParseUint(digits, 10, 31)
	if !ok || e != nil || n == 0 || digits != strconv.FormatUint(n, 10) {
		return "", 0, ErrInvalid
	}
	return id, int(n), nil
}

type DelegationContract struct {
	InputSchema      json.RawMessage `json:"input_schema"`
	OutputSchema     json.RawMessage `json:"output_schema"`
	MaxSummaryTokens int             `json:"max_summary_tokens"`
}
