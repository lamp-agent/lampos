package registry

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/providers"
)

func TestSystemSkillPinsSurviveLocalCatalogChanges(t *testing.T) {
	ctx := t.Context()
	seeds, err := Builtins()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prepareSeeds(seeds); err != nil {
		t.Fatal(err)
	}
	// An edit to one of these packages must deliberately publish a new version.
	expected := map[string]string{
		reportSkill:    "sha256:13c4e5925eae7ea6d2d6a0c77be683f1de8f048f235a75f3900ac5f75ba0b9d5",
		inventorySkill: "sha256:302dc806d8cb0ae2df5b3e383aaad034bc8bf582b4b9deef697a0ef166d03673",
	}
	store := skillbundle.NewMemory()
	root := t.TempDir()
	catalog, err := skills.NewWithPackages(ctx, root, nil, store, BuiltinSkillPackages())
	if err != nil {
		t.Fatal(err)
	}
	for _, seed := range seeds {
		for _, mount := range seed.Version.MountedSkills {
			if digest, old := expected[mount.SkillName]; old && mount.BundleDigest != digest {
				t.Fatalf("%s@%d has an unexpected bundle %s", seed.Definition.ID, seed.Version.Version, mount.BundleDigest)
			}
			r, err := store.OpenBundle(ctx, mount.BundleDigest)
			if err != nil {
				t.Fatal(err)
			}
			name, err := skillbundle.ReadManifest(ctx, mount.BundleDigest, r, func(_ string, _ int64, src io.Reader) error {
				_, err := io.Copy(io.Discard, src)
				return err
			})
			r.Close()
			if err != nil || name != mount.SkillName {
				t.Fatalf("pin %s resolves to %q: %v", mount.BundleDigest, name, err)
			}
			delete(expected, mount.SkillName)
		}
	}
	if len(expected) != 0 {
		t.Fatal("missing system skill pins", expected)
	}
	dir := filepath.Join(root, reportSkill)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte("---\nname: "+reportSkill+"\ndescription: Local report\n---\nLocal reporting guide."), 0600); err != nil {
		t.Fatal(err)
	}
	if err := catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	local := catalog.Catalog([]string{reportSkill})
	if len(local) != 1 || local[0].Description != "Local report" {
		t.Fatal("existing deployment catalog was overwritten", local)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if err := catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	digest, err := catalog.ScriptDigest(ctx, []string{reportSkill}, providers.ToolCall{Name: "run_skill_script", Arguments: `{"skill":"lamp-research-report","script":"scripts/report.py"}`})
	if err != nil || digest != seeds[1].Version.MountedSkills[0].BundleDigest {
		t.Fatal("refresh did not restore the system skill", digest, err)
	}
}

func TestSystemSeedRevisionValidation(t *testing.T) {
	for _, pair := range [][2]int{{-1, 0}, {0, -1}, {1, 2}} {
		seed := Seed{Definition: Definition{ID: "release", Visibility: System, Archetype: TaskSpecialist, LatestVersion: pair[0]}, Version: Version{Version: pair[1], SystemPrompt: "content"}}
		if _, err := prepareSeeds([]Seed{seed}); !errors.Is(err, api.ErrInvalid) {
			t.Errorf("accepted revision pair %v: %v", pair, err)
		}
	}
}
