// Package ifc tracks the provenance of model inputs and enforces run-scoped
// information flow policy independently of the model's response.
package ifc

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/lamp-agent/lampos/api"
)

type TrustLevel = api.TrustLevel

const (
	TrustedSystem     = api.TrustedSystem
	TrustedOwner      = api.TrustedOwner
	UntrustedExternal = api.UntrustedExternal

	MaxTrustedDomains = 128
	maxSources        = 32
	maxSearchHashes   = 128
)

// State is a snapshot for one run. It records only bounded source labels,
// authorized hostnames and hashes, never the text that caused the transition.
type State struct {
	IsTainted       bool     `json:"is_tainted"`
	TaintedAtStep   int      `json:"tainted_at_step"`
	TaintSources    []string `json:"taint_sources"`
	TrustedDomains  []string `json:"trusted_domains"`
	SearchURLHashes []string `json:"search_url_hashes"`
	BoundaryNonce   string   `json:"boundary_nonce"`
}

func NewState() (State, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return State{}, fmt.Errorf("generate IFC boundary: %w", err)
	}
	return State{
		BoundaryNonce: hex.EncodeToString(nonce[:]),
		TaintSources:  []string{}, TrustedDomains: []string{}, SearchURLHashes: []string{},
	}, nil
}

func (s State) Clone() State {
	// The durable JSON contract represents every collection as an array.
	s.TaintSources = append([]string{}, s.TaintSources...)
	s.TrustedDomains = append([]string{}, s.TrustedDomains...)
	s.SearchURLHashes = append([]string{}, s.SearchURLHashes...)
	return s
}

var sourceName = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,96}$`)

func validHex(value string, n int) bool {
	if len(value) != n {
		return false
	}
	for i := range value {
		c := value[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func (s State) Validate() error {
	if !validHex(s.BoundaryNonce, 32) || s.TaintedAtStep < 0 ||
		s.IsTainted != (len(s.TaintSources) > 0) || !s.IsTainted && (s.TaintedAtStep != 0 || len(s.SearchURLHashes) != 0) ||
		len(s.TaintSources) > maxSources || len(s.TrustedDomains) > MaxTrustedDomains || len(s.SearchURLHashes) > maxSearchHashes {
		return api.ErrInvalid
	}
	for i, source := range s.TaintSources {
		if !sourceName.MatchString(source) || slices.Contains(s.TaintSources[:i], source) {
			return api.ErrInvalid
		}
	}
	for i, domain := range s.TrustedDomains {
		if normalized, ok := NormalizeDomain(domain); !ok || normalized != domain || slices.Contains(s.TrustedDomains[:i], domain) {
			return api.ErrInvalid
		}
	}
	for i, hash := range s.SearchURLHashes {
		if !validHex(hash, 64) || slices.Contains(s.SearchURLHashes[:i], hash) {
			return api.ErrInvalid
		}
	}
	return nil
}

func appendUnique(values []string, value string, limit int) []string {
	if len(values) >= limit || slices.Contains(values, value) {
		return values
	}
	return append(values, value)
}

// Merge combines fenced writes from independent tools. A stale clean snapshot
// cannot clear taint, change its first step, or widen a frozen domain list.
func (s State) Merge(update State) (State, error) {
	if err := s.Validate(); err != nil {
		return State{}, err
	}
	if err := update.Validate(); err != nil {
		return State{}, err
	}
	if s.BoundaryNonce != update.BoundaryNonce {
		return State{}, api.ErrConflict
	}
	out := s.Clone()
	for _, domain := range update.TrustedDomains {
		if s.IsTainted && !slices.Contains(s.TrustedDomains, domain) {
			return State{}, api.ErrForbidden
		}
		out.TrustedDomains = appendUnique(out.TrustedDomains, domain, MaxTrustedDomains)
	}
	for _, source := range update.TaintSources {
		out.Taint(update.TaintedAtStep, source)
	}
	for _, hash := range update.SearchURLHashes {
		out.SearchURLHashes = appendUnique(out.SearchURLHashes, hash, maxSearchHashes)
	}
	return out, nil
}

func (s *State) Taint(step int, source string) {
	if !s.IsTainted {
		s.IsTainted = true
		s.TaintedAtStep = max(step, 0)
	}
	if !sourceName.MatchString(source) {
		source = "external"
	}
	s.TaintSources = appendUnique(s.TaintSources, source, maxSources)
}

// Seed accepts only owner-authored text and configured names. Once any
// external material has arrived, even a later replay cannot widen this set.
func (s *State) Seed(ownerPrompts, domains []string) {
	if s.IsTainted {
		return
	}
	for _, raw := range domains {
		if domain, ok := NormalizeDomain(raw); ok {
			s.TrustedDomains = appendUnique(s.TrustedDomains, domain, MaxTrustedDomains)
		}
	}
	for _, prompt := range ownerPrompts {
		for token := range strings.FieldsFuncSeq(prompt, ownerSeparator) {
			if len(s.TrustedDomains) == MaxTrustedDomains {
				return
			}
			// Parse the whole token once. A host embedded in an email, URL
			// query, path or userinfo does not constitute a second grant.
			token = strings.TrimRight(token, ".,!?;")
			if !strings.Contains(token, ".") || len(token) > 4096 {
				continue
			}
			if !strings.Contains(token, "://") {
				token = "https://" + token
			}
			if domain, ok := webHost(token); ok {
				s.TrustedDomains = appendUnique(s.TrustedDomains, domain, MaxTrustedDomains)
			}
		}
	}
}

func ownerSeparator(r rune) bool {
	return unicode.IsSpace(r) || strings.ContainsRune("<>()[]{}\"'`，。！？、；：“”‘’（）【】", r)
}
