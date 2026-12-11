package skills

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"gopkg.in/yaml.v3"
)

const MaxSkillMDSize = 64 << 10

// ImportedSkill contains the metadata and canonical SKILL.md accepted by Registry.
type ImportedSkill struct {
	Name, Description, Sandbox, Version string
	Tools                               []string
	Body, Content                       string
}

var (
	slugSeparator  = regexp.MustCompile(`[^a-z0-9]+`)
	overrideMarker = regexp.MustCompile(`(?i)(\b(ignore|disregard|override)\s+(all\s+|any\s+|the\s+)*(previous|prior|above|system|developer)\s+(instructions?|prompts?|rules?)\b|<\s*/?\s*(system|developer)(\s+[^>]*|\s*)>|\bimportant\s*:\s*disregard\b|\[\s*inst\s*\]|<\|im_start\|>\s*(system|developer))`)
)

func invalidSkillMD(reason string) error {
	return fmt.Errorf("%w: %s", api.ErrInvalid, reason)
}

func safeSkillText(s string) bool {
	if !utf8.ValidString(s) || overrideMarker.MatchString(s) {
		return false
	}
	for _, r := range s {
		if unicode.Is(unicode.Cf, r) || unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t' {
			return false
		}
	}
	return true
}

type toolDeclarations []string

// Claude accepts tool lists in either YAML sequence or space/comma-delimited form.
// Keep scoped declarations such as Bash(git status:*) together.
func (d *toolDeclarations) UnmarshalYAML(n *yaml.Node) error {
	switch n.Kind {
	case yaml.SequenceNode:
		for _, v := range n.Content {
			if v.Tag != "!!str" || v.Kind != yaml.ScalarNode || strings.TrimSpace(v.Value) == "" {
				return invalidSkillMD("tools must contain names")
			}
			*d = append(*d, strings.TrimSpace(v.Value))
		}
	case yaml.ScalarNode:
		if n.Tag != "!!str" {
			return invalidSkillMD("tools must be a list or string")
		}
		start, depth := 0, 0
		for i, r := range n.Value {
			switch r {
			case '(':
				depth++
			case ')':
				depth--
			}
			if depth < 0 {
				return invalidSkillMD("unbalanced tool declaration")
			}
			if depth == 0 && (unicode.IsSpace(r) || r == ',') {
				if start < i {
					*d = append(*d, n.Value[start:i])
				}
				start = i + utf8.RuneLen(r)
			}
		}
		if depth != 0 {
			return invalidSkillMD("unbalanced tool declaration")
		}
		if start < len(n.Value) {
			*d = append(*d, n.Value[start:])
		}
	default:
		return invalidSkillMD("tools must be a list or string")
	}
	return nil
}

type skillMDMetadata struct {
	Name        string   `yaml:"name"`
	Description string   `yaml:"description"`
	Tools       []string `yaml:"tools,omitempty"`
	Sandbox     string   `yaml:"sandbox,omitempty"`
	Version     string   `yaml:"version,omitempty"`
}

// ParseAndNormalizeSkillMD converts a standalone OpenClaw or Claude guide into LampOS format.
func ParseAndNormalizeSkillMD(nameHint, rawMarkdown string) (ImportedSkill, error) {
	if len(rawMarkdown) > MaxSkillMDSize {
		return ImportedSkill{}, invalidSkillMD("SKILL.md exceeds 64 KiB")
	}
	rawMarkdown = strings.TrimPrefix(rawMarkdown, "\ufeff")
	if !safeSkillText(rawMarkdown) || !safeSkillText(nameHint) {
		return ImportedSkill{}, invalidSkillMD("invalid text or instruction override in SKILL.md")
	}
	rawMarkdown = strings.ReplaceAll(rawMarkdown, "\r\n", "\n")
	rest, start := strings.CutPrefix(rawMarkdown, "---\n")
	header, body, end := strings.Cut(rest, "\n---\n")
	if !start || !end || strings.TrimSpace(body) == "" {
		return ImportedSkill{}, invalidSkillMD("SKILL.md needs YAML frontmatter and a Markdown body")
	}
	var input struct {
		Name, Description, Sandbox, Version string
		Tools                               toolDeclarations
		AllowedTools                        toolDeclarations `yaml:"allowed-tools"`
	}
	if err := yaml.Unmarshal([]byte(header), &input); err != nil {
		return ImportedSkill{}, invalidSkillMD("invalid YAML frontmatter")
	}
	if strings.ContainsAny(input.Name+nameHint, "/\\") || strings.Contains(input.Name, "..") || strings.Contains(nameHint, "..") {
		return ImportedSkill{}, invalidSkillMD("skill names cannot contain paths")
	}
	name := strings.TrimSpace(input.Name)
	if name == "" {
		name = strings.TrimSpace(nameHint)
	}
	name = strings.Trim(slugSeparator.ReplaceAllString(strings.ToLower(name), "-"), "-")
	if !skillbundle.ValidName(name) {
		return ImportedSkill{}, invalidSkillMD("skill name must normalize to a slug of 1 to 64 characters")
	}
	description := strings.TrimSpace(input.Description)
	if description == "" {
		return ImportedSkill{}, invalidSkillMD("a skill description is required")
	}
	sandbox := strings.TrimSpace(input.Sandbox)
	switch sandbox {
	case "":
		sandbox = "headless"
	case "headless", "personal_computer":
	default:
		return ImportedSkill{}, invalidSkillMD("sandbox must be headless or personal_computer")
	}
	names := append(input.Tools, input.AllowedTools...)
	slices.Sort(names)
	names = slices.Compact(names)
	version := strings.TrimSpace(input.Version)
	// YAML escapes can decode to control characters or override markers.
	for _, field := range append([]string{input.Name, input.Description, input.Version}, names...) {
		if !safeSkillText(field) {
			return ImportedSkill{}, invalidSkillMD("invalid text or instruction override in skill metadata")
		}
	}
	metadata := skillMDMetadata{Name: name, Description: description, Tools: names, Sandbox: sandbox, Version: version}
	if sandbox == "headless" {
		metadata.Sandbox = "" // Registry defaults to headless.
	}
	normalized, err := yaml.Marshal(metadata)
	if err != nil {
		return ImportedSkill{}, invalidSkillMD("cannot encode skill metadata")
	}
	content := "---\n" + string(normalized) + "---\n" + body
	if len(content) > MaxSkillMDSize {
		return ImportedSkill{}, invalidSkillMD("normalized SKILL.md exceeds 64 KiB")
	}
	return ImportedSkill{Name: name, Description: description, Tools: names, Sandbox: sandbox, Version: version, Body: body, Content: content}, nil
}

// MaterializeSkillBundle writes the canonical document to dir/name/SKILL.md.
func MaterializeSkillBundle(dir string, skill ImportedSkill, overwrite bool) error {
	if err := os.MkdirAll(dir, 0750); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return MaterializeSkillBundleAt(root, skill, overwrite)
}

// MaterializeSkillBundleAt publishes a complete guide beneath a retained skill root.
func MaterializeSkillBundleAt(root *os.Root, skill ImportedSkill, overwrite bool) error {
	canonical, err := ParseAndNormalizeSkillMD("", skill.Content)
	if err != nil {
		return err
	}
	if canonical.Name != skill.Name {
		return invalidSkillMD("bundle name does not match its guide")
	}
	if err = root.Mkdir(skill.Name, 0750); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	info, err := root.Lstat(skill.Name)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return invalidSkillMD("skill destination must be a directory")
	}
	dest, err := root.OpenRoot(skill.Name)
	if err != nil {
		return err
	}
	defer dest.Close()
	current, err := dest.Stat(".")
	if err != nil {
		return err
	}
	if !os.SameFile(info, current) {
		return invalidSkillMD("skill destination changed during import")
	}
	if info, err := dest.Lstat("SKILL.md"); err == nil && !info.Mode().IsRegular() {
		return invalidSkillMD("SKILL.md destination must be a regular file")
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	tmp := ".import-" + rand.Text()
	f, err := dest.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer dest.Remove(tmp)
	_, writeErr := f.WriteString(canonical.Content)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	return publishSkillMD(dest, tmp, overwrite)
}
