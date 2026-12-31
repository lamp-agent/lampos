package mutator

import "strings"

const (
	guidanceOpen     = "\n\n<rsi>\n"
	guidanceClose    = "\n</rsi>"
	maxGuidanceBytes = 4096
	maxLegacyBytes   = 8192
)

func reservedTag(v string) bool {
	return strings.Contains(v, "<rsi>") || strings.Contains(v, "</rsi>")
}

// A single, deliberately marked terminal section is editable. An owner can
// freeze an old prompt by removing its markers. A malformed section or any
// text after the closing tag makes the entire prompt immutable.
func splitGuidance(prompt string) (prefix, section string, valid bool) {
	if !reservedTag(prompt) {
		return prompt, "", true
	}
	before, tail, found := strings.Cut(prompt, guidanceOpen)
	guidance, closed := strings.CutSuffix(tail, guidanceClose)
	if !found || !closed || strings.TrimSpace(before) == "" || reservedTag(before) || reservedTag(guidance) ||
		!textOK(guidance, maxGuidanceBytes) || strings.TrimSpace(guidance) != guidance {
		return prompt, "", false
	}
	return before, guidance, true
}

func splitCurrentGuidance(original, previous string) (prefix, current string, ok bool) {
	if previous == "" {
		return splitGuidance(original)
	}
	prefix, ok = strings.CutSuffix(original, "\n\n"+previous)
	if !ok || strings.TrimSpace(prefix) == "" || reservedTag(original) || !textOK(previous, maxLegacyBytes) {
		return original, "", false
	}
	return prefix, previous, true
}

func applyGuidance(original, previous, appendText string, replacement *string) (string, string) {
	prefix, current, ok := splitCurrentGuidance(original, previous)
	if !ok {
		return "", "ambiguous_guidance_section"
	}
	if replacement == nil {
		if current != "" || !textOK(appendText, maxLegacyBytes) || reservedTag(appendText) || len(original)+2+len(appendText) > 64<<10 {
			return "", "invalid_prompt_append"
		}
		return original + "\n\n" + appendText, ""
	}
	v := *replacement
	if appendText != "" || reservedTag(v) || strings.TrimSpace(v) != v || strings.TrimSpace(prefix) == "" {
		return "", "invalid_prompt_guidance"
	}
	if v == current {
		return "", "unchanged_prompt_guidance"
	}
	if v == "" {
		return prefix, ""
	}
	if !textOK(v, maxGuidanceBytes) || len(prefix)+len(guidanceOpen)+len(v)+len(guidanceClose) > 64<<10 {
		return "", "invalid_prompt_guidance"
	}
	return prefix + guidanceOpen + v + guidanceClose, ""
}
