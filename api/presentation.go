package api

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// ValidResponseDirectives checks the neutral API's optional per-run text field.
func ValidResponseDirectives(s string) bool {
	return len(s) <= 8192 && utf8.ValidString(s) && strings.IndexFunc(s, func(r rune) bool {
		return unicode.IsControl(r) && r != '\r' && r != '\n' && r != '\t'
	}) < 0
}
