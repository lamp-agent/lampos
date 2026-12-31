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

// DownloadName uses only the immutable ID and a supported stored type.
// A model's title or a workstation path cannot choose a local extension.
func DownloadName(id, mime string) (string, bool) {
	if !artifactID.MatchString(id) {
		return "", false
	}
	ext, ok := downloadTypes[mime]
	if !ok {
		return "", false
	}
	return "LampOS-" + id + "." + ext, true
}

var downloadTypes = map[string]string{
	"application/pdf": "pdf", "text/csv": "csv", "application/zip": "zip",
	"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "xlsx",
	"image/png": "png", "image/jpeg": "jpg", "image/webp": "webp", "image/gif": "gif", "image/avif": "avif",
	"audio/mpeg": "mp3", "audio/mp4": "m4a", "audio/wav": "wav", "audio/x-wav": "wav",
	"audio/webm": "webm", "audio/ogg": "ogg", "audio/flac": "flac", "audio/aac": "aac",
	"video/mp4": "mp4", "video/webm": "webm", "video/ogg": "ogv", "video/quicktime": "mov",
}

const (
	MaxDownloadBytes = 128 << 20
	MaxDownloadPart  = 256 << 10
)
