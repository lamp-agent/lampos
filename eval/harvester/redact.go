package harvester

import (
	"regexp"

	"github.com/lamp-agent/lampos/api/redaction"
)

var identityWord = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// RedactSecretsAndPII applies the shared baseline before domain-specific rules.
func RedactSecretsAndPII(text string) string {
	return redaction.RedactSecretsAndPII(text)
}
