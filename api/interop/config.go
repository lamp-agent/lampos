// Package interop defines the exposure policy shared by MCP and A2A.
package interop

import (
	"errors"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	TrustedDelegate   = "TRUSTED_DELEGATE"
	UntrustedExternal = "UNTRUSTED_EXTERNAL"
	DefaultRPM        = 60
	MaxRPM            = 10000
)

type Prompt struct {
	Name        string `json:"name" yaml:"name"`
	Description string `json:"description" yaml:"description"`
	Template    string `json:"template" yaml:"template"`
}

type Config struct {
	MCPServerEnabled         bool     `json:"mcp_server_enabled" yaml:"mcp_server_enabled"`
	A2AEnabled               bool     `json:"a2a_enabled" yaml:"a2a_enabled"`
	ExternalCallerTrustLevel string   `json:"external_caller_trust_level" yaml:"external_caller_trust_level"`
	ExposedSkillsSummary     []string `json:"exposed_skills_summary" yaml:"exposed_skills_summary"`
	RateLimitRPM             int      `json:"rate_limit_rpm" yaml:"rate_limit_rpm"`
	Prompts                  []Prompt `json:"prompts" yaml:"prompts"`
}

var (
	promptName = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	errInvalid = errors.New("invalid interoperability configuration")
)

func validText(s string, max int, multiline bool) bool {
	return len(s) <= max && utf8.ValidString(s) && strings.TrimSpace(s) != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) && !(multiline && (r == '\n' || r == '\r' || r == '\t'))
	})
}

// Normalize returns a validated, independent snapshot. The zero value is
// always closed and has the least privileged caller trust.
func (c Config) Normalize() (Config, error) {
	if c.ExternalCallerTrustLevel == "" {
		c.ExternalCallerTrustLevel = UntrustedExternal
	}
	if c.RateLimitRPM == 0 {
		c.RateLimitRPM = DefaultRPM
	}
	if (c.ExternalCallerTrustLevel != TrustedDelegate && c.ExternalCallerTrustLevel != UntrustedExternal) ||
		c.RateLimitRPM < 1 || c.RateLimitRPM > MaxRPM || len(c.ExposedSkillsSummary) > 32 || len(c.Prompts) > 16 {
		return Config{}, errInvalid
	}
	for i, text := range c.ExposedSkillsSummary {
		if !validText(text, 256, false) || slices.Contains(c.ExposedSkillsSummary[:i], text) {
			return Config{}, errInvalid
		}
	}
	for i, p := range c.Prompts {
		if !promptName.MatchString(p.Name) || !validText(p.Description, 256, false) || !validText(p.Template, 4096, true) ||
			slices.ContainsFunc(c.Prompts[:i], func(prev Prompt) bool { return prev.Name == p.Name }) {
			return Config{}, errInvalid
		}
	}
	c.ExposedSkillsSummary = append([]string{}, c.ExposedSkillsSummary...)
	c.Prompts = append([]Prompt{}, c.Prompts...)
	return c, nil
}

// Narrow combines two normalized policies. The caller cannot replace a
// creator's starter template by reusing its name with new content.
func (c Config) Narrow(app Config) Config {
	c.MCPServerEnabled = c.MCPServerEnabled && app.MCPServerEnabled
	c.A2AEnabled = c.A2AEnabled && app.A2AEnabled
	if app.ExternalCallerTrustLevel != TrustedDelegate {
		c.ExternalCallerTrustLevel = UntrustedExternal
	}
	c.RateLimitRPM = min(c.RateLimitRPM, app.RateLimitRPM)
	c.ExposedSkillsSummary = slices.DeleteFunc(slices.Clone(c.ExposedSkillsSummary), func(s string) bool {
		return !slices.Contains(app.ExposedSkillsSummary, s)
	})
	c.Prompts = slices.DeleteFunc(slices.Clone(c.Prompts), func(p Prompt) bool {
		return !slices.Contains(app.Prompts, p)
	})
	return c
}
