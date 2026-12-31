// Package specialist checks specialist results and prepares bounded summaries.
// It has no access to credentials, storage, tools, or the run lease.
package specialist

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

// Synthesis is the only successful specialist result exposed to a
// coordinator. DetailArtifactURI comes from a host receipt in that parent's
// namespace. It is never an address supplied by the model.
type Synthesis struct {
	Status            string   `json:"status"`
	Confidence        float64  `json:"confidence"`
	ExecutiveSummary  string   `json:"executive_summary"`
	Citations         []string `json:"citations"`
	DetailArtifactURI string   `json:"detail_artifact_uri"`
}

const MaxSummaryBytes = 4096

var ErrOutput = fmt.Errorf("%w: invalid specialist output", api.ErrInvalid)

// UniqueJSON checks for duplicate keys even inside nested computational evidence.
func UniqueJSON(raw string) bool {
	if !utf8.ValidString(raw) || !json.Valid([]byte(raw)) {
		return false
	}
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	var value func() bool
	value = func() bool {
		t, err := d.Token()
		if err != nil {
			return false
		}
		delim, ok := t.(json.Delim)
		if !ok {
			return true
		}
		if delim != '{' && delim != '[' {
			return false
		}
		var keys map[string]bool
		if delim == '{' {
			keys = map[string]bool{}
		}
		for d.More() {
			if keys != nil {
				t, e := d.Token()
				k, ok := t.(string)
				if e != nil || !ok || keys[k] {
					return false
				}
				keys[k] = true
			}
			if !value() {
				return false
			}
		}
		_, err = d.Token()
		return err == nil
	}
	if !value() {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}

// fields rejects case aliases and nulls, which encoding/json otherwise accepts
// for some destinations. All listed keys are required except the optional one.
func fields(raw string, dest map[string]any, optional string) bool {
	if !UniqueJSON(raw) {
		return false
	}
	var object map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &object) != nil || object == nil {
		return false
	}
	for key, data := range object {
		target, ok := dest[key]
		if !ok || string(data) == "null" || json.Unmarshal(data, target) != nil {
			return false
		}
	}
	for key := range dest {
		if key != optional && object[key] == nil {
			return false
		}
	}
	return true
}

func (s *Synthesis) read(raw, extra string, target *string, optional string) bool {
	if !fields(raw, map[string]any{
		"status": &s.Status, "confidence": &s.Confidence,
		"executive_summary": &s.ExecutiveSummary, "citations": &s.Citations,
		extra: target,
	}, optional) {
		return false
	}
	if s.Confidence < 0 || s.Confidence > 1 || strings.TrimSpace(s.Status) == "" ||
		strings.TrimSpace(s.ExecutiveSummary) == "" || s.Citations == nil || len(s.Citations) > 16 {
		return false
	}
	for _, cite := range s.Citations {
		if strings.TrimSpace(cite) == "" {
			return false
		}
	}
	return true
}

// ModelAnswer is for responses that already passed the pinned Agent schema.
// Only the host can attach an artifact URI after storing the detail.
func ModelAnswer(raw string) (Synthesis, string, error) {
	var answer Synthesis
	var detail string
	if !answer.read(raw, "detail", &detail, "detail") {
		return Synthesis{}, "", ErrOutput
	}
	return answer, detail, nil
}

// Receipt reads a host-produced summary. The detail field of a model
// response cannot substitute for the host's explicit URI (possibly empty).
func Receipt(text string) (*Synthesis, error) {
	var answer Synthesis
	if len(text) > MaxSummaryBytes || !answer.read(text, "detail_artifact_uri", &answer.DetailArtifactURI, "") {
		return nil, ErrOutput
	}
	if _, ok := api.ParseArtifactURI(answer.DetailArtifactURI); !ok && answer.DetailArtifactURI != "" {
		return nil, ErrOutput
	}
	return &answer, nil
}

// Compact counts the serialized object, including escaping, metadata and citations.
// A UTF-8 byte per token is the same conservative bound used for core memory.
// Retain a prefix of complete citations and clip only at code point boundaries.
func (answer Synthesis) Compact(limit int) (string, error) {
	encoded := func() string { b, _ := json.Marshal(answer); return string(b) }
	if full := encoded(); len(full) <= limit {
		return full, nil
	}
	original := answer.ExecutiveSummary
	answer.ExecutiveSummary = "…"
	for len(answer.Citations) > 0 && len(encoded())+min(128, len(original)) > limit {
		answer.Citations = answer.Citations[:len(answer.Citations)-1]
	}
	if len(encoded()) > limit {
		return "", ErrOutput
	}
	answer.ExecutiveSummary = original
	if full := encoded(); len(full) <= limit {
		return full, nil
	}
	if len(original) > limit {
		original = original[:limit]
		for !utf8.ValidString(original) {
			original = original[:len(original)-1]
		}
	}
	runes := []rune(original)
	low, high := 0, len(runes)
	for low < high {
		mid := (low + high + 1) / 2
		answer.ExecutiveSummary = string(runes[:mid]) + "…"
		if len(encoded()) <= limit {
			low = mid
		} else {
			high = mid - 1
		}
	}
	if low == 0 {
		return "", ErrOutput
	}
	answer.ExecutiveSummary = string(runes[:low]) + "…"
	return encoded(), nil
}
