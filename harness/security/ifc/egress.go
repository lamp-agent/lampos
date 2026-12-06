package ifc

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/url"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// NormalizeDomain accepts exact DNS names only. The separate network policy
// still checks resolution and address ranges at connection time.
func NormalizeDomain(raw string) (string, bool) {
	if len(raw) < 4 || len(raw) > 253 {
		return "", false
	}
	labels := strings.Split(raw, ".")
	last := labels[len(labels)-1]
	if len(labels) < 2 || len(last) < 2 || last[0] >= '0' && last[0] <= '9' {
		return "", false
	}
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", false
		}
		for i := range label {
			c := label[i]
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
				return "", false
			}
		}
	}
	return strings.ToLower(raw), true
}

func webHost(raw string) (string, bool) {
	if len(raw) > 4096 || strings.Contains(raw, "\\") || strings.IndexFunc(raw, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	}) >= 0 {
		return "", false
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Opaque != "" || u.Scheme != "http" && u.Scheme != "https" {
		return "", false
	}
	// Reject ambiguous authorities and nonstandard ports. A domain grant does
	// not authorize other network services on the same host.
	host := u.Hostname()
	if u.Host != host && !(u.Scheme == "https" && u.Host == host+":443" || u.Scheme == "http" && u.Host == host+":80") {
		return "", false
	}
	return NormalizeDomain(host)
}

func urlHash(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// object preserves exact field spelling and rejects duplicate JSON keys. A
// downstream service must not be able to select a different destination.
func object(raw string) (map[string]json.RawMessage, bool) {
	if len(raw) > 256<<10 || !utf8.ValidString(raw) {
		return nil, false
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	if open, err := decoder.Token(); err != nil || open != json.Delim('{') {
		return nil, false
	}
	fields := make(map[string]json.RawMessage)
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok || fields[key] != nil {
			return nil, false
		}
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return nil, false
		}
		fields[key] = value
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') || decoder.Decode(new(any)) != io.EOF {
		return nil, false
	}
	return fields, true
}

// RememberSearch is called only for the built-in web_search's original,
// successful result. URLs in snippets, titles and other tools convey no trust.
func (s *State) RememberSearch(output string) {
	if !s.IsTainted || len(s.SearchURLHashes) >= maxSearchHashes {
		return
	}
	fields, ok := object(output)
	var rows []json.RawMessage
	if !ok || len(fields) != 1 || json.Unmarshal(fields["results"], &rows) != nil || len(rows) > 10 {
		return
	}
	for _, row := range rows {
		if raw, valid := searchResultURL(row); valid {
			s.SearchURLHashes = appendUnique(s.SearchURLHashes, urlHash(raw), maxSearchHashes)
		}
	}
}

func searchResultURL(row json.RawMessage) (string, bool) {
	fields, ok := object(string(row))
	if !ok {
		return "", false
	}
	for key := range fields {
		switch key {
		case "url", "title", "snippet", "domain", "published_at", "score":
		default:
			return "", false
		}
	}
	var raw string
	if json.Unmarshal(fields["url"], &raw) != nil {
		return "", false
	}
	_, ok = webHost(raw)
	return raw, ok
}

func (s State) allowsURL(raw string, directRead bool) bool {
	host, ok := webHost(raw)
	if !ok {
		return false
	}
	return slices.Contains(s.TrustedDomains, host) || directRead && slices.Contains(s.SearchURLHashes, urlHash(raw))
}

// RiskyEgress recognizes built-in network operations. Registered remote tools
// have arbitrary names and are checked separately by RiskyRemoteEgress.
func (s State) RiskyEgress(toolName, arguments string) bool {
	if !s.IsTainted {
		return false
	}
	switch toolName {
	case "web_fetch", "browser_navigate", "computer_browser_navigate":
		fields, ok := object(arguments)
		var target string
		return !ok || len(fields) != 1 || json.Unmarshal(fields["url"], &target) != nil || !s.allowsURL(target, true)
	case "computer_exec", "computer_terminal", "edge_exec", "edge_shell", "shell", "shell_command", "run_shell_command":
		return s.riskyCommand(arguments)
	case "edge_exec_command", "computer_desktop_action":
		// The executable runs on the paired device. Its name and argv cannot
		// establish which destinations it will contact. A desktop action can
		// operate any visible application with equally opaque destinations.
		return true
	case "HTTP_WEBHOOK", "http_webhook":
		return s.RiskyRemoteEgress(arguments)
	}
	return false
}

// Literal local utilities and a single explicit read have a deterministic
// destination. Shell programs, interpreters and transfer options require
// review because resolving them would mean executing untrusted code.
func (s State) riskyCommand(arguments string) bool {
	fields, ok := object(arguments)
	var command string
	var args []string
	if !ok || json.Unmarshal(fields["command"], &command) != nil || strings.TrimSpace(command) == "" {
		return true
	}
	if encoded, present := fields["args"]; present && json.Unmarshal(encoded, &args) != nil {
		return true
	}
	switch command {
	case "pwd", "ls", "whoami", "date", "cat", "echo", "printf", "head", "tail", "wc", "stat", "read_file", "directory_exists":
		return false
	case "curl", "wget":
		return len(args) != 1 || !s.allowsURL(args[0], true)
	}
	return true
}

// RiskyRemoteEgress walks dynamic destination parameters without treating a
// registered service's fixed URL as authority to forward data elsewhere.
func (s State) RiskyRemoteEgress(arguments string) bool {
	if !s.IsTainted {
		return false
	}
	fields, ok := object(arguments)
	return !ok || s.riskyFields(fields, 0)
}

func (s State) riskyFields(fields map[string]json.RawMessage, depth int) bool {
	for key, raw := range fields {
		name := strings.ToLower(strings.ReplaceAll(key, "-", "_"))
		destination := strings.HasSuffix(name, "url") || strings.HasSuffix(name, "uri") ||
			strings.HasSuffix(name, "urls") || strings.HasSuffix(name, "uris") ||
			name == "host" || name == "hostname" || name == "domain" || name == "endpoint" || name == "callback" || name == "destination"
		if s.riskyValue(raw, destination, depth+1) {
			return true
		}
	}
	return false
}

func (s State) riskyValue(raw json.RawMessage, destination bool, depth int) bool {
	if depth > 16 || len(raw) == 0 {
		return true
	}
	switch raw[0] {
	case '{':
		fields, ok := object(string(raw))
		return destination || !ok || s.riskyFields(fields, depth)
	case '[':
		var elements []json.RawMessage
		if json.Unmarshal(raw, &elements) != nil {
			return true
		}
		for _, item := range elements {
			if s.riskyValue(item, destination, depth+1) {
				return true
			}
		}
		return false
	case '"':
		var value string
		if json.Unmarshal(raw, &value) != nil {
			return true
		}
		if strings.Contains(value, "://") || strings.HasPrefix(strings.TrimSpace(value), "//") {
			return !s.allowsURL(value, false)
		}
		if destination {
			host, ok := NormalizeDomain(value)
			return !ok || !slices.Contains(s.TrustedDomains, host)
		}
		return false
	}
	return destination
}
