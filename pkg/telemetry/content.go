package telemetry

import (
	"crypto/sha256"
	"encoding/binary"
	"regexp"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api/redaction"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Suppress the sensitive line and its continuation. A pretty-printed JSON
// header array or wrapped credential can span several lines.
var secretLine = regexp.MustCompile(`(?im)^.*\b(?:authorization|cookie|x-lamp-[a-z0-9-]+|x-api-key|x-auth-token|_?(?:csrf|xsrf)(?:[_-]?token)?|api[_-]?key|access[_-]?token|refresh[_-]?token|session[_-]?token|client[_-]?secret|password|passwd|token|secret)\b[\\"' \t]*[:=](?s:.*)`)

// Content is the sole opt-in path for free text. Dropping oversized values
// avoids both unbounded redaction work and splitting credentials at a cutoff.
func Content(span trace.Span, key, value string) {
	p := active.Load()
	if !p.captureFor(span) {
		return
	}
	if len(value) > MaxContentBytes || !utf8.ValidString(value) {
		return
	}
	value = secretLine.ReplaceAllLiteralString(value, "[redacted]")
	value = shortKey.ReplaceAllLiteralString(value, "[redacted]")
	if p.capture.mode == "FULL_DEV" {
		value = redaction.RedactSecrets(value)
	} else {
		value = redaction.RedactSecretsAndPII(value)
	}
	span.SetAttributes(attribute.String(key, value))
}

var shortKey = regexp.MustCompile("(?i)\\b(?:sk[-_]|rk_live_|gh[pousr]_|github_pat_|xox[baprs]-|AKIA|ASIA)[a-z0-9_.-]+")

type capturePolicy struct {
	mode           string
	ratio          float64
	apps, sessions map[string]struct{}
}

func (c Config) capturePolicy() capturePolicy {
	index := func(ids []string) map[string]struct{} {
		keys := make(map[string]struct{}, len(ids))
		for _, id := range ids {
			keys[id] = struct{}{}
		}
		return keys
	}
	return capturePolicy{mode: c.ContentCaptureMode, ratio: c.ContentSampleRatio, apps: index(c.DebugAppIDs), sessions: index(c.DebugSessionIDs)}
}
func (c capturePolicy) enabled() bool {
	return c.mode == "FULL_DEV" || c.mode == "REDACTED_SAMPLED" && (c.ratio > 0 || len(c.apps)+len(c.sessions) > 0)
}

// CaptureFor lets callers avoid assembling free text unless this recording
// span was selected. Content applies the same check again at the write boundary.
func CaptureFor(span trace.Span) bool { return active.Load().captureFor(span) }
func (p *Provider) captureFor(span trace.Span) bool {
	if defcon.Current() >= defcon.ShedLuxury || p == nil || !p.capture.enabled() || span == nil || !span.IsRecording() || span.TracerProvider() != p.traces {
		return false
	}
	c := p.capture
	if c.mode == "FULL_DEV" || c.ratio == 1 {
		return true
	}
	if c.ratio > 0 {
		// Stable across all spans of a trace, including service boundaries.
		id := span.SpanContext().TraceID()
		// Mix the entire ID so time-prefixed remote IDs sample uniformly.
		digest := sha256.Sum256(id[:])
		if float64(binary.BigEndian.Uint64(digest[:8])>>11) < c.ratio*(1<<53) {
			return true
		}
	}
	if len(c.apps)+len(c.sessions) == 0 {
		return false
	}
	scope := spanCorrelation(span)
	_, app := c.apps[scope.AppID]
	_, session := c.sessions[scope.SessionID]
	return app || session
}
