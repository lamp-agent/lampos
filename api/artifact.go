package api

import (
	"regexp"
	"strings"
)

var artifactID = regexp.MustCompile("^[a-f0-9]{8}-[a-f0-9]{4}-8[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$")

// ParseArtifactURI accepts canonical content references issued by the artifact store.
func ParseArtifactURI(uri string) (string, bool) {
	id, ok := strings.CutPrefix(uri, "artifact://")
	if !ok || !artifactID.MatchString(id) {
		return "", false
	}
	return id, true
}
