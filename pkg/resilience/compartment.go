// Package resilience implements controls at the authenticated drill boundary.
package resilience

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

const (
	ChaosTokenHeader   = "X-Lamp-Chaos-Token"
	DrillRunHeader     = "X-Lamp-Drill-Run"
	TrafficClassHeader = "X-Lamp-Traffic-Class"
)

var ErrChaosOnRealUserForbidden = traffic.ErrChaosOnRealUserForbidden

// MarkedRequest detects a reserved header by presence. Even a blank or
// repeated marker must take the guarded path at the public boundary.
func MarkedRequest(h http.Header) bool {
	for key := range h {
		if strings.EqualFold(key, ChaosTokenHeader) || strings.EqualFold(key, DrillRunHeader) || strings.EqualFold(key, TrafficClassHeader) {
			return true
		}
	}
	return false
}

// MarkedQuery rejects reserved controls in a URL. Check the key independently
// of its value so a malformed, duplicate or empty value cannot hide a marker.
func MarkedQuery(u *url.URL) bool {
	if u == nil || u.RawQuery == "" {
		return false
	}
	for part := range strings.FieldsFuncSeq(u.RawQuery, func(r rune) bool { return r == '&' || r == ';' }) {
		key, _, _ := strings.Cut(part, "=")
		key, err := url.QueryUnescape(key)
		if err == nil && (strings.EqualFold(key, "traffic_class") || strings.EqualFold(key, "chaos_token") || strings.EqualFold(key, "drill_run")) {
			return true
		}
	}
	return false
}

// InspectRequest rejects incompatible owner, application and headers. Its
// caller derives the owner and app from authenticated credentials and verifies
// the returned token against the compartment before authorizing any drill.
func InspectRequest(owner api.Scope, app string, headers http.Header) (traffic.Compartment, string, error) {
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil || app != c.AppID {
		return traffic.Compartment{}, "", ErrChaosOnRealUserForbidden
	}
	token, hasToken, validToken := uniqueHeader(headers, ChaosTokenHeader)
	drill, hasDrill, validDrill := uniqueHeader(headers, DrillRunHeader)
	class, hasClass, validClass := uniqueHeader(headers, TrafficClassHeader)
	if !validToken || !validDrill || !validClass {
		return traffic.Compartment{}, "", ErrChaosOnRealUserForbidden
	}
	if hasClass && !(class == string(c.Class) || c.Class == traffic.DrillShadow && class == "drill-shadow" || c.Class == traffic.Live && class == "live") {
		return traffic.Compartment{}, "", ErrChaosOnRealUserForbidden
	}
	if hasDrill && (c.Class != traffic.DrillShadow || drill != c.DrillID) || hasToken && c.Class != traffic.DrillShadow {
		return traffic.Compartment{}, "", ErrChaosOnRealUserForbidden
	}
	return c, token, nil
}

// A duplicated, blank or comma-joined security header is ambiguous. Iterate
// case-insensitively even for direct handlers and tests constructing Headers.
func uniqueHeader(h http.Header, name string) (string, bool, bool) {
	var value string
	found := false
	for key, values := range h {
		if !strings.EqualFold(key, name) {
			continue
		}
		if found || len(values) != 1 || values[0] == "" || strings.TrimSpace(values[0]) != values[0] || strings.ContainsAny(values[0], ",\r\n") {
			return "", true, false
		}
		value, found = values[0], true
	}
	return value, found, true
}
