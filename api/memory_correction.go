package api

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"
)

// MemoryCorrection is a conditional edit. The owner and item ID come from
// the authenticated route. Scope, Agent, salience and kind cannot be changed.
type MemoryCorrection struct {
	ExpectedRevision string `json:"expected_revision"`
	Fact             string `json:"fact"`
}

var memoryRevision = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (c MemoryCorrection) Valid() bool {
	return memoryRevision.MatchString(c.ExpectedRevision) && len(c.Fact) <= 2048 && utf8.ValidString(c.Fact) &&
		strings.TrimSpace(c.Fact) != "" && !strings.ContainsRune(c.Fact, 0)
}

// Require a single unambiguous value for both the precondition and its edit.
func (c *MemoryCorrection) UnmarshalJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return ErrInvalid
	}
	var v MemoryCorrection
	for d.More() {
		k, err := d.Token()
		if err != nil {
			return ErrInvalid
		}
		var s string
		if d.Decode(&s) != nil || s == "" {
			return ErrInvalid
		}
		switch {
		case k == "expected_revision" && v.ExpectedRevision == "":
			v.ExpectedRevision = s
		case k == "fact" && v.Fact == "":
			v.Fact = s
		default:
			return ErrInvalid
		}
	}
	if t, err := d.Token(); err != nil || t != json.Delim('}') || !utf8.Valid(raw) || !json.Valid(raw) || !v.Valid() {
		return ErrInvalid
	}
	*c = v
	return nil
}
