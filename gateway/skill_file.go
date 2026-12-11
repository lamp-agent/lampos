package gateway

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/lamp-agent/lampos/harness/skills"
)

// ImportSkillFile is the local lampd entry point for importing a guide into skills_dir.
func ImportSkillFile(source, destination string, overwrite bool) (string, error) {
	info, err := os.Stat(source)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		source = filepath.Join(source, "SKILL.md")
		info, err = os.Stat(source)
		if err != nil {
			return "", err
		}
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("skill source must be a regular file")
	}
	f, err := os.Open(source)
	if err != nil {
		return "", err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, skills.MaxSkillMDSize+1))
	if err != nil {
		return "", err
	}
	hint := strings.TrimSuffix(filepath.Base(source), filepath.Ext(source))
	if strings.EqualFold(filepath.Base(source), "SKILL.md") {
		absolute, err := filepath.Abs(source)
		if err != nil {
			return "", err
		}
		hint = filepath.Base(filepath.Dir(absolute))
	}
	skill, err := skills.ParseAndNormalizeSkillMD(hint, string(raw))
	if err != nil {
		return "", err
	}
	if err = skills.MaterializeSkillBundle(destination, skill, overwrite); err != nil {
		return "", err
	}
	return filepath.Join(destination, skill.Name, "SKILL.md"), nil
}
