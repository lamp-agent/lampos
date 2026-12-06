package api

import (
	"slices"
	"strings"
)

func ValidConnectorProvider(provider string) bool {
	switch provider {
	case "github", "google", "notion", "slack", "linear":
		return true
	}
	return false
}

// NormalizeConnectorScopes validates RFC 6749 scope tokens. Commas are
// reserved for provider-specific wire delimiters.
func NormalizeConnectorScopes(scopes []string) ([]string, error) {
	if len(scopes) > 128 {
		return nil, ErrInvalid
	}
	for _, s := range scopes {
		if s == "" || len(s) > 255 || strings.ContainsAny(s, "\"\\,") ||
			strings.IndexFunc(s, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
			return nil, ErrInvalid
		}
	}
	out := make([]string, len(scopes))
	copy(out, scopes)
	slices.Sort(out)
	return slices.Compact(out), nil
}
