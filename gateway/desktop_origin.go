package gateway

import (
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// Browser origins contain only scheme and authority. No operator-supplied
// value is interpreted as a wildcard pattern.
func browserOrigin(raw string) (string, error) {
	invalid := errors.New("workbench_origin must be an exact HTTP or HTTPS origin")
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Path != "" ||
		strings.ContainsAny(raw, "*?#\\%") || strings.HasSuffix(u.Host, ":") {
		return "", invalid
	}
	host := strings.ToLower(u.Hostname())
	if strings.ContainsAny(u.Host, "[]") && (net.ParseIP(host) == nil || !strings.Contains(host, ":")) {
		return "", invalid
	}
	port := u.Port()
	if port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return "", invalid
		}
		if (u.Scheme == "http" && n == 80) || (u.Scheme == "https" && n == 443) {
			port = ""
		} else {
			port = strconv.Itoa(n)
		}
	}
	if port != "" {
		host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return u.Scheme + "://" + host, nil
}

func (s *service) desktopOrigins(r *http.Request) []string {
	values := r.Header.Values("Origin")
	if len(values) != 1 {
		return nil
	}
	origin, err := browserOrigin(values[0])
	if err != nil {
		return nil
	}
	if s.config.WorkbenchOrigin != "" {
		if origin != s.config.WorkbenchOrigin {
			return nil
		}
	} else if (origin != "http://127.0.0.1:3000" && origin != "http://localhost:3000") || !s.localLogin(r) {
		return nil
	}
	// The WS library interprets [ as a glob. Quote literal IPv6 brackets.
	return []string{strings.ReplaceAll(values[0], "[", "\\[")}
}
