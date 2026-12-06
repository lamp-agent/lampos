package swebench

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/dop251/goja"
	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strings"
)

// The miniature uses a private Git index and never checks out or executes a
// host program from a patch. Its arithmetic JavaScript runs in a fresh VM.
var miniFiles = []string{"src/scale.js", "tests.json"}

const miniCommit = "ea1fd6705ee72064afd90ac4d5145ff2412ffe46"

func miniRef() wire.SWERef {
	return wire.SWERef{InstanceID: "lamp__scale-1", Repo: "lamp/scale", BaseCommit: miniCommit}
}

var allowedFunction = regexp.MustCompile(`^function twice\(n\) \{\n  return n [+*-] (?:n|-?[0-9]{1,4});\n\}\n?$`)

type index struct{ root, bin string }

func (ix index) git(ctx context.Context, data string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, ix.bin, append([]string{"-c", "core.autocrlf=false", "-c", "core.hooksPath=" + os.DevNull, "-c", "core.attributesFile=" + os.DevNull}, args...)...)
	cmd.Dir = ix.root
	cmd.Stdin = strings.NewReader(data)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_ATTR_NOSYSTEM=1", "GIT_AUTHOR_NAME=LAMP", "GIT_AUTHOR_EMAIL=suite@localhost", "GIT_COMMITTER_NAME=LAMP", "GIT_COMMITTER_EMAIL=suite@localhost", "GIT_AUTHOR_DATE=2000-01-01T00:00:00+00:00", "GIT_COMMITTER_DATE=2000-01-01T00:00:00+00:00", "LC_ALL=C"}
	if runtime.GOOS == "windows" {
		cmd.Env = append(cmd.Env, "SYSTEMROOT="+os.Getenv("SystemRoot"))
	}
	b, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("miniature Git %s: %w", args[0], err)
	}
	return string(b), nil
}
func (ix index) seed(ctx context.Context) (string, error) {
	if _, err := ix.git(ctx, "", "init", "--bare", "--quiet", "--object-format=sha1", "--template="); err != nil {
		return "", err
	}
	for _, p := range miniFiles {
		data, err := samples.ReadFile("testdata/repo/" + p)
		if err != nil {
			return "", err
		}
		blob, err := ix.git(ctx, strings.ReplaceAll(string(data), "\r\n", "\n"), "hash-object", "-w", "--stdin")
		if err != nil {
			return "", err
		}
		if _, err = ix.git(ctx, "", "update-index", "--add", "--cacheinfo", "100644,"+strings.TrimSpace(blob)+","+p); err != nil {
			return "", err
		}
	}
	tree, err := ix.git(ctx, "", "write-tree")
	if err != nil {
		return "", err
	}
	commit, err := ix.git(ctx, "", "commit-tree", strings.TrimSpace(tree), "-m", "SWE-bench miniature base")
	return strings.TrimSpace(commit), err
}
func miniOperation(ctx context.Context, q wire.SWERequest) (wire.SWEResult, error) {
	var result wire.SWEResult
	if q.SWERef != miniRef() || q.Validate() != nil {
		return result, api.ErrInvalid
	}
	bin, err := exec.LookPath("git")
	if err != nil {
		return result, fmt.Errorf("miniature requires Git: %w", err)
	}
	dir, err := os.MkdirTemp("", "lamp-swe-")
	if err != nil {
		return result, err
	}
	defer os.RemoveAll(dir)
	ix := index{root: dir, bin: bin}
	commit, err := ix.seed(ctx)
	if err != nil {
		return result, err
	}
	if commit != miniCommit {
		return result, fmt.Errorf("SWE miniature base commit mismatch: %s", commit)
	}
	if q.Patch != "" {
		if _, err = ix.git(ctx, q.Patch, "apply", "--cached", "--whitespace=nowarn", "-"); err != nil {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			return wire.SWEResult{InvalidPatch: true}, nil
		}
		paths, err := ix.git(ctx, "", "diff", "--cached", "--name-status", "-z", commit)
		if err != nil {
			return result, err
		}
		if paths != "M\x00src/scale.js\x00" {
			return wire.SWEResult{InvalidPatch: true}, nil
		}
		mode, err := ix.git(ctx, "", "ls-files", "--stage", "--", "src/scale.js")
		if err != nil {
			return result, err
		}
		if !strings.HasPrefix(mode, "100644 ") {
			return wire.SWEResult{InvalidPatch: true}, nil
		}
	}
	if q.Operation == "diff" {
		diff, err := ix.git(ctx, "", "diff", "--cached", "--no-ext-diff", "--no-textconv", "--binary", commit)
		return wire.SWEResult{Text: diff}, err
	}
	if q.Operation != "verify" {
		return result, api.ErrInvalid
	}
	// The only test patch interpreted locally belongs to the compiled fixture.
	rows, err := (Loader{}).Load(ctx, "")
	if err != nil {
		return result, err
	}
	raw, err := json.Marshal(q.Oracle)
	if err != nil || !bytes.Equal(raw, rows[0].Expected) {
		return result, api.ErrForbidden
	}
	if _, err = ix.git(ctx, q.Oracle.TestPatch, "apply", "--cached", "--whitespace=nowarn", "-"); err != nil {
		return result, err
	}
	source, err := ix.git(ctx, "", "show", ":src/scale.js")
	if err != nil {
		return result, err
	}
	tests, err := ix.git(ctx, "", "show", ":tests.json")
	if err != nil {
		return result, err
	}
	var examples map[string][2]int
	if err := json.Unmarshal([]byte(tests), &examples); err != nil {
		return result, err
	}
	result.Tests = map[string]string{}
	for name := range examples {
		result.Tests[name] = "FAILED"
	}
	// Only this finite scalar expression language can reach the fixture VM.
	if !allowedFunction.MatchString(source) {
		return result, nil
	}
	vm := goja.New()
	if _, err = vm.RunString(source); err != nil {
		return result, err
	}
	fn, ok := goja.AssertFunction(vm.Get("twice"))
	if !ok {
		return result, api.ErrInvalid
	}
	for name, v := range examples {
		got, err := fn(goja.Undefined(), vm.ToValue(v[0]))
		if err == nil && got.ToInteger() == int64(v[1]) {
			result.Tests[name] = "PASSED"
		}
	}
	return result, nil
}
