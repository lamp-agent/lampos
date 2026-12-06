package hands

import (
	"regexp"
	"strings"
)

var workspaceSessionID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)

// ValidSessionID reports whether id can name a portable session directory
// on each supported host, including Windows device-name restrictions.
func ValidSessionID(id string) bool {
	if !workspaceSessionID.MatchString(id) {
		return false
	}
	upper := strings.ToUpper(id)
	switch upper {
	case "AUX", "CON", "NUL", "PRN":
		return false
	}
	return len(upper) != 4 || upper[3] < '0' || upper[3] > '9' || upper[:3] != "COM" && upper[:3] != "LPT"
}
