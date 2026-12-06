package ifc

import "strings"

// Wrap keeps the per-run boundary outside all untrusted data. The source is
// a platform label, never a URL, a participant name or an arbitrary tag.
func (s State) Wrap(source, payload string) string {
	if !validHex(s.BoundaryNonce, 32) {
		return "[untrusted content unavailable]"
	}
	if !sourceName.MatchString(source) || strings.Contains(source, s.BoundaryNonce) {
		source = "external"
	}
	tag := "lamp_untrusted_data_" + s.BoundaryNonce
	payload = strings.ReplaceAll(payload, s.BoundaryNonce, "[boundary]")
	return "<" + tag + " source=\"" + source + "\">\n" + payload + "\n</" + tag + ">"
}
