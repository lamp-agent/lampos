// Package redaction removes credentials and personal identifiers from free text.
package redaction

import (
	"regexp"
	"strings"
)

// Apply broad containers before their components. Removing an entire signed
// URL or cookie header prevents an uncommon parameter name leaking a token.
var secrets = []*regexp.Regexp{
	regexp.MustCompile(`(?is)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`),
	regexp.MustCompile(`(?im)\b(?:set-cookie|cookie|authorization|proxy-authorization)\s*:\s*[^\r\n]+`),
	regexp.MustCompile(`(?i)\b(?:https?|wss?|s3|artifact|postgres(?:ql)?|mysql|rediss?)://[^\s<>"'，。]+`),
	regexp.MustCompile(`(?i)\bdata:[\w.+/-]+(?:;[\w=+-]+)*,[^\s"'<>]+`),
	regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+[a-z0-9._~+/=-]+`),
	regexp.MustCompile(`(?i)["']?(?:[a-z0-9_-]*(?:api[_-]?key|access[_-]?token|refresh[_-]?token|client[_-]?secret|secret[_-]?key|password|passwd)|token|secret)["']?\s*[:=]\s*(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s,;&}\]]+)`),
	regexp.MustCompile(`(?i)(?:密码|口令|密钥|令牌)\s*[:：=]\s*[^\s,，。;；]+`),
	regexp.MustCompile(`\b(?:sk[-_]|rk_live_|gh[pousr]_|github_pat_|xox[baprs]-|AKIA|ASIA)[A-Za-z0-9_-]{8,}\b`),
	regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b`),
}

var personalIdentifiers = []*regexp.Regexp{
	regexp.MustCompile(`(?i)[a-z0-9.!#$%&'*+/=?^_{}|~-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)+`),
	regexp.MustCompile(`(?i)\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b`),
	regexp.MustCompile(`\b[1-9][0-9]{16}[0-9Xx]\b`),
	regexp.MustCompile(`(?:\+?86[- .]?)?1[3-9][0-9]{9}\b|\b[0-9]{3}-[0-9]{2}-[0-9]{4}\b`),
	regexp.MustCompile(`(?:\+?[0-9]{1,3}[- .]?)?\(?[0-9]{3}\)?[- .]?[0-9]{3}[- .]?[0-9]{4}\b`),
	regexp.MustCompile(`\+[1-9](?:[ .()-]*[0-9]){8,14}\b`),
}

// RedactSecretsAndPII masks common credentials and personal identifiers in
// free text. Callers may apply stricter domain-specific redactions.
func RedactSecretsAndPII(text string) string {
	text = RedactSecrets(text)
	for _, p := range personalIdentifiers {
		text = p.ReplaceAllLiteralString(text, "[redacted]")
	}
	return text
}

// RedactSecrets retains personal identifiers for local debugging.
func RedactSecrets(text string) string {
	for _, p := range secrets {
		text = p.ReplaceAllLiteralString(text, "[redacted]")
	}
	return strings.TrimSpace(text)
}
