package hands

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// PreviewReceipt is safe to persist. Opening the preview requires a separate
// authenticated exchange against the committed journal entry.
type PreviewReceipt struct {
	SandboxID  string `json:"sandbox_id"`
	Port       int    `json:"port"`
	Label      string `json:"label"`
	Visibility string `json:"visibility"`
}

func ValidPreviewLabel(s string) bool {
	return utf8.ValidString(s) && len(s) > 0 && len(s) <= 128 &&
		strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) < 0
}

// PersonalTool reports tools that require an enabled personal computer.
func PersonalTool(name string) bool {
	return name == "expose_port" || name == "list_ports" || strings.HasPrefix(name, "computer_") || strings.HasPrefix(name, "computer.")
}
