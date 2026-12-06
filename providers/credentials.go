package providers

import "errors"

// ValidateCredentials checks each endpoint reachable through a selected role,
// including the three independently authenticated legs of composed speech.
func (c Config) ValidateCredentials(names []string, getenv func(string) string) error {
	seen := make(map[string]bool)
	pending := append([]string(nil), names...)
	for len(pending) > 0 {
		name := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if seen[name] {
			continue
		}
		seen[name] = true
		e, exists := c.Endpoints[name]
		if !exists {
			return errors.New("unknown provider endpoint in configured route")
		}
		if err := e.ValidateCredential(getenv); err != nil {
			return err
		}
		if e.Protocol == "composed-sts" || e.Protocol == "composed_sts" {
			pending = append(pending, e.ASR, e.Chat, e.TTS)
		}
	}
	return nil
}
