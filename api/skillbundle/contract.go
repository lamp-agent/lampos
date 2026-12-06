// Package skillbundle defines the immutable skill archive shared by publishers and sandbox hosts.
package skillbundle

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	MaxCompressed = 20 << 20
	MaxExpanded   = 16 << 20
	MaxFile       = 1 << 20
	MaxFiles      = 512
	MediaType     = "application/gzip"
	// GrantPrefix names exact bundle execution grants in signed passports.
	GrantPrefix = "skill_bundle:"
)

// GrantMount returns the exact lane:name of a canonical bundle capability.
// Only the trusted new-run delegation path compares mounts across revisions.
func GrantMount(scope string) (string, bool) {
	rest, ok := strings.CutPrefix(scope, GrantPrefix)
	if !ok {
		return "", false
	}
	lane, rest, ok := strings.Cut(rest, ":")
	if !ok || (lane != "worker" && lane != "personal_computer") {
		return "", false
	}
	name, hash, ok := strings.Cut(rest, ":")
	if !ok || len(hash) != 64 || !ValidName(name) || !ValidDigest("sha256:"+hash) {
		return "", false
	}
	return lane + ":" + name, true
}

var errInvalid = errors.New("invalid skill bundle")
var skillName = regexp.MustCompile("^[a-z0-9]+(-[a-z0-9]+)*$")

func ValidName(s string) bool { return len(s) <= 64 && skillName.MatchString(s) }

func Digest(data []byte) string {
	h := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(h[:])
}

func ValidDigest(s string) bool {
	v, ok := strings.CutPrefix(s, "sha256:")
	if !ok || len(v) != 64 {
		return false
	}
	for _, c := range v {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func ObjectKey(digest string) (string, error) {
	if !ValidDigest(digest) {
		return "", errInvalid
	}
	return "skills/bundles/" + digest[7:] + ".tar.gz", nil
}

// ValidPath accepts portable file paths in the three declared resource locations.
func ValidPath(p string) bool {
	if !fs.ValidPath(p) || len(p) > 255 || !(p == "SKILL.md" || strings.HasPrefix(p, "scripts/") || strings.HasPrefix(p, "references/")) {
		return false
	}
	for component := range strings.SplitSeq(p, "/") {
		if strings.HasPrefix(component, ".") || strings.HasSuffix(component, ".") || strings.HasSuffix(component, " ") || strings.ContainsAny(component, "\\:*?\"<>|") {
			return false
		}
		for _, c := range component {
			if c < 32 || c == 127 {
				return false
			}
		}
		base, _, _ := strings.Cut(strings.ToUpper(component), ".")
		base = strings.TrimRight(base, " ")
		if slices.Contains([]string{"CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"}, base) {
			return false
		}
		if strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT") {
			if slices.Contains([]string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "\u00b9", "\u00b2", "\u00b3"}, base[3:]) {
				return false
			}
		}
	}
	return true
}

type pathEntry struct {
	name string
	file bool
}
type pathSet map[string]pathEntry

func (paths pathSet) add(name string) error {
	if !ValidPath(name) {
		return errInvalid
	}
	for p := name; p != "."; p = path.Dir(p) {
		key := strings.ToLower(p)
		file := p == name
		if prior, ok := paths[key]; ok {
			if prior.name != p || prior.file || file {
				return fmt.Errorf("%w: ambiguous file or directory", errInvalid)
			}
		} else {
			paths[key] = pathEntry{p, file}
		}
	}
	return nil
}

// ValidatePaths checks names before writing files on case-sensitive or case-insensitive hosts.
func ValidatePaths(names []string) error {
	if len(names) == 0 || len(names) > MaxFiles {
		return errInvalid
	}
	paths := pathSet{}
	for _, name := range names {
		if err := paths.add(name); err != nil {
			return err
		}
	}
	if !paths["skill.md"].file {
		return fmt.Errorf("%w: missing guide", errInvalid)
	}
	return nil
}

func Mode(p string) int64 {
	if strings.HasPrefix(p, "scripts/") {
		return 0555
	}
	return 0444
}

func ValidEnv(env map[string]string) bool {
	if len(env) > 16 {
		return false
	}
	for k, v := range env {
		suffix, ok := strings.CutPrefix(k, "LAMP_SKILL_")
		if !ok || suffix == "" || len(k) > 64 || k == "LAMP_SKILL_TEMP_DIR" || len(v) > 2048 || strings.IndexByte(v, 0) >= 0 || !utf8.ValidString(v) {
			return false
		}
		for _, c := range suffix {
			if !(c == '_' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9') {
				return false
			}
		}
	}
	return true
}
