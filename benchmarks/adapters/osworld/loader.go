// Package osworld translates supported desktop tasks to typed, isolated Hands
// operations. Dataset programs and evaluator scripts are never executed.
package osworld

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
)

//go:embed testdata
var builtin embed.FS

type Loader struct{}

type taskInput struct {
	Instruction string            `json:"instruction"`
	Files       map[string]string `json:"files,omitempty"`
	Directories []string          `json:"directories,omitempty"`
	Page        string            `json:"page,omitempty"`
	App         string            `json:"app,omitempty"`
	Open        string            `json:"open,omitempty"`
	Unsupported string            `json:"unsupported,omitempty"`
}

type setupStep struct {
	Type       string          `json:"type"`
	Parameters json.RawMessage `json:"parameters"`
}
type evaluator struct {
	Func   string `json:"func"`
	Result struct {
		Type, Path, Selector string
		Command              json.RawMessage
		Shell                bool
	} `json:"result"`
	Expected struct {
		Type  string
		Rules struct {
			Expected json.RawMessage `json:"expected"`
		}
	} `json:"expected"`
	Options    map[string]json.RawMessage `json:"options"`
	Postconfig []json.RawMessage          `json:"postconfig"`
}

func boundedFile(files fs.FS, name string, limit int) ([]byte, error) {
	info, err := fs.Stat(files, name)
	if err != nil || !info.Mode().IsRegular() || info.Size() > int64(limit) {
		return nil, errors.New("invalid dataset file size or type")
	}
	f, err := files.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() > int64(limit) {
		return nil, errors.New("invalid dataset file size or type")
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil || len(data) > limit {
		return nil, errors.New("cannot read bounded dataset file")
	}
	return data, nil
}

func (Loader) Load(ctx context.Context, dir string) ([]eval.Case, error) {
	var files fs.FS
	if dir == "" {
		files, _ = fs.Sub(builtin, "testdata")
	} else {
		root, err := os.OpenRoot(dir)
		if err != nil {
			return nil, err
		}
		defer root.Close()
		files = root.FS()
	}
	base := "."
	for _, sub := range []string{"evaluation_examples/examples", "examples"} {
		if info, err := fs.Stat(files, sub); err == nil && info.IsDir() {
			base = sub
			break
		}
	}
	manifest, err := loadManifest(files, base)
	if err != nil {
		return nil, err
	}
	var out []eval.Case
	seen := map[string]bool{}
	err = fs.WalkDir(files, base, func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "assets" || strings.HasPrefix(d.Name(), ".") && name != "." {
				return fs.SkipDir
			}
			return nil
		}
		if path.Ext(name) != ".json" || d.Type()&fs.ModeSymlink != 0 {
			return nil
		}
		listedID, listed := manifest[name]
		if manifest != nil && !listed {
			return nil
		}
		raw, err := boundedFile(files, name, 2<<20)
		if err != nil {
			return err
		}
		var task struct {
			ID, Instruction string
			Config          []setupStep
			Evaluator       json.RawMessage
		}
		if err := json.Unmarshal(raw, &task); err != nil {
			return fmt.Errorf("decode OSWorld task %s: %w", name, err)
		}
		if task.ID == "" || strings.TrimSpace(task.Instruction) == "" || len(task.Evaluator) == 0 {
			return fmt.Errorf("incomplete OSWorld task %s", name)
		}
		if listed && task.ID != listedID {
			return fmt.Errorf("OSWorld task does not match manifest at %s", name)
		}
		if seen[task.ID] {
			return fmt.Errorf("duplicate OSWorld task ID %s", task.ID)
		}
		seen[task.ID] = true
		in := taskInput{Instruction: task.Instruction, Files: map[string]string{}}
		// Retain unsupported cases in full-corpus reports, with an explicit
		// execution error instead of credit for a check we could not run.
		appCategory := path.Base(path.Dir(name))
		if app := unprovisionedApplication(appCategory); app != "" {
			err = fmt.Errorf("%s is unprovisioned in the minimal desktop image", app)
		} else {
			err = applySetup(files, task.Config, &in)
		}
		var probes []graders.Probe
		if err == nil {
			probes, err = makeProbes(task.Evaluator)
		}
		if err != nil {
			in.Unsupported = err.Error()
		}
		input, _ := json.Marshal(in)
		oracle, _ := json.Marshal(map[string]any{"probes": probes, "binary_score": true})
		category := "desktop"
		if listed {
			category = path.Base(path.Dir(name))
		} else if in.Page != "" {
			category = "browser"
		} else if in.App != "" {
			category = "application"
		}
		out = append(out, eval.Case{ID: task.ID, Revision: 1, Category: category, Grader: "sandbox-state", Input: input, Expected: oracle})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if manifest != nil && len(out) != len(manifest) {
		return nil, errors.New("OSWorld manifest references missing task files")
	}
	if len(out) == 0 {
		return nil, errors.New("OSWorld dataset contains no tasks")
	}
	return out, nil
}

func loadManifest(files fs.FS, base string) (map[string]string, error) {
	if base == "." {
		return nil, nil
	}
	name := path.Join(path.Dir(base), "test_all.json")
	if _, err := fs.Stat(files, name); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	raw, err := boundedFile(files, name, 2<<20)
	if err != nil {
		return nil, err
	}
	var categories map[string][]string
	if err = json.Unmarshal(raw, &categories); err != nil {
		return nil, fmt.Errorf("decode OSWorld manifest: %w", err)
	}
	listed := map[string]string{}
	for category, ids := range categories {
		if !hands.ValidEvalPath(category) || strings.Contains(category, "/") {
			return nil, errors.New("invalid OSWorld manifest category")
		}
		for _, id := range ids {
			if !hands.ValidEvalPath(id) || strings.Contains(id, "/") {
				return nil, errors.New("invalid OSWorld manifest task ID")
			}
			p := path.Join(base, category, id+".json")
			if _, duplicate := listed[p]; duplicate {
				return nil, errors.New("duplicate OSWorld manifest entry")
			}
			listed[p] = id
		}
	}
	return listed, nil
}

func guestPath(p string) (string, error) {
	p = strings.TrimPrefix(p, "~/")
	for _, root := range []string{"/home/user/", "/home/oai/share/", "/home/lamp/workspace/"} {
		if strings.HasPrefix(p, root) {
			p = strings.TrimPrefix(p, root)
			break
		}
	}
	if !hands.ValidEvalPath(p) {
		return "", errors.New("unsupported OSWorld workspace path")
	}
	return p, nil
}

// The upstream desktop recipe uses literal shell/Python command strings.
// Recognize the supported shapes as data; containers receive only path values.
const desktopName = `[A-Za-z0-9_-][A-Za-z0-9_.-]{0,63}`

var makeDesktopDir = regexp.MustCompile(`^(?:echo \{CLIENT_PASSWORD\} \| sudo -S )?mkdir ~/Desktop/(` + desktopName + `)$`)

var focusDesktop = []string{"python", "-c", "import pyautogui; import time; pyautogui.click({SCREEN_WIDTH_HALF}, {SCREEN_HEIGHT_HALF}); time.sleep(0.5);"}

func applySetup(files fs.FS, steps []setupStep, in *taskInput) error {
	if len(steps) > 64 {
		return errors.New("OSWorld setup has too many steps")
	}
	total := 0
	for _, step := range steps {
		switch step.Type {
		case "upload_file":
			var p struct {
				Files []struct {
					LocalPath string `json:"local_path"`
					Path      string `json:"path"`
				} `json:"files"`
			}
			if decodeStrict(step.Parameters, &p) != nil || len(p.Files) == 0 {
				return errors.New("unsupported OSWorld upload setup")
			}
			for _, f := range p.Files {
				dest, err := guestPath(f.Path)
				if err != nil {
					return err
				}
				if !hands.ValidEvalPath(f.LocalPath) {
					return errors.New("invalid mounted asset path")
				}
				data, err := boundedFile(files, f.LocalPath, hands.MaxEvalFileBytes)
				if err != nil || !utf8.Valid(data) {
					return errors.New("required mounted UTF-8 asset is unavailable")
				}
				total += len(data)
				if total > hands.MaxEvalBytes || len(in.Files) >= hands.MaxEvalFiles {
					return errors.New("OSWorld assets exceed sandbox limits")
				}
				in.Files[dest] = string(data)
			}
		case "execute":
			var p struct {
				Command json.RawMessage
				Shell   bool
			}
			if decodeStrict(step.Parameters, &p) != nil {
				return errors.New("unsupported OSWorld setup command")
			}
			if p.Shell {
				var literal string
				if json.Unmarshal(p.Command, &literal) == nil {
					if m := makeDesktopDir.FindStringSubmatch(literal); m != nil {
						if err := stageDirectory(in, path.Join("Desktop", m[1])); err != nil {
							return err
						}
						continue
					}
				}
				return errors.New("unsupported OSWorld shell setup")
			}
			var argv []string
			if json.Unmarshal(p.Command, &argv) != nil {
				return errors.New("unsupported OSWorld setup command")
			}
			// On an otherwise empty desktop the upstream center click only
			// gives it focus. There is no foreground application in this lane.
			if slices.Equal(argv, focusDesktop) && in.Page == "" && in.App == "" && len(in.Directories) > 0 && len(in.Files) == 0 {
				continue
			}
			if len(argv) != 2 || (argv[0] != "touch" && argv[0] != "mkdir") {
				return errors.New("unsupported OSWorld setup command")
			}
			dest, err := guestPath(argv[1])
			if err != nil {
				return err
			}
			if argv[0] == "mkdir" {
				if err := stageDirectory(in, dest); err != nil {
					return err
				}
			} else if _, exists := in.Files[dest]; !exists {
				if len(in.Files) >= hands.MaxEvalFiles {
					return errors.New("OSWorld files exceed sandbox limits")
				}
				in.Files[dest] = ""
			}
		case "open":
			var p struct{ Path string }
			if decodeStrict(step.Parameters, &p) != nil {
				return errors.New("unsupported OSWorld open setup")
			}
			dest, err := guestPath(p.Path)
			if err != nil {
				return err
			}
			app := ""
			switch {
			case slices.Contains(in.Directories, dest):
				app = "file_manager"
			case slices.Contains([]string{".html", ".htm"}, strings.ToLower(path.Ext(dest))):
				app = "browser"
			case slices.Contains([]string{".txt", ".md", ".csv", ".log"}, strings.ToLower(path.Ext(dest))):
				app = "text_editor"
			}
			if app == "" {
				return errors.New("OSWorld open requires a staged directory, static HTML page, or text document")
			}
			if err := openStaged(in, app, dest); err != nil {
				return err
			}
		case "launch":
			if err := launchStaged(in, step.Parameters); err != nil {
				return err
			}
		default:
			return errors.New("unsupported OSWorld setup step")
		}
	}
	return nil
}

func stageDirectory(in *taskInput, dir string) error {
	if !hands.ValidEvalDirectory(dir) || len(in.Directories) >= hands.MaxEvalDirectories {
		return errors.New("OSWorld directories exceed sandbox limits")
	}
	if !slices.Contains(in.Directories, dir) {
		in.Directories = append(in.Directories, dir)
	}
	return nil
}

func openStaged(in *taskInput, app, dest string) error {
	if in.App != "" || in.Page != "" {
		return errors.New("multiple foreground OSWorld applications are unsupported")
	}
	if app == "file_manager" {
		if dest != "" && !slices.Contains(in.Directories, dest) {
			return errors.New("OSWorld file manager requires a staged directory")
		}
		in.App, in.Open = app, dest
		return nil
	}
	_, staged := in.Files[dest]
	if app == "browser" {
		if !staged || !slices.Contains([]string{".html", ".htm"}, strings.ToLower(path.Ext(dest))) {
			return errors.New("OSWorld browser requires a staged static HTML page")
		}
		in.Page = dest
		return nil
	}
	if dest != "" && !staged {
		return errors.New("OSWorld text editor requires a staged file")
	}
	in.App, in.Open = app, dest
	return nil
}

func launchStaged(in *taskInput, raw json.RawMessage) error {
	var p struct{ Command []string }
	if decodeStrict(raw, &p) != nil || len(p.Command) == 0 || len(p.Command) > 2 {
		return errors.New("unsupported OSWorld launch setup")
	}
	var app string
	program := strings.TrimPrefix(p.Command[0], "/usr/bin/")
	if unavailable := unprovisionedApplication(program); unavailable != "" {
		return fmt.Errorf("%s is unprovisioned in the minimal desktop image", unavailable)
	}
	switch program {
	case "thunar":
		app = "file_manager"
	case "mousepad":
		app = "text_editor"
	case "chromium", "chromium-browser", "google-chrome":
		app = "browser"
	default:
		return errors.New("unsupported OSWorld launcher")
	}
	var dest string
	if len(p.Command) == 2 {
		var err error
		dest, err = guestPath(p.Command[1])
		if err != nil {
			return err
		}
	}
	return openStaged(in, app, dest)
}

func unprovisionedApplication(name string) string {
	switch name {
	case "libreoffice", "libreoffice_calc", "libreoffice_impress", "libreoffice_writer", "soffice", "lowriter", "localc", "loimpress":
		return "LibreOffice"
	case "gimp":
		return "GIMP"
	case "inkscape":
		return "Inkscape"
	case "vlc":
		return "VLC"
	case "thunderbird":
		return "Thunderbird"
	case "code", "vs_code":
		return "Visual Studio Code"
	}
	return ""
}

func decodeStrict(raw json.RawMessage, v any) error {
	if !json.Valid(raw) {
		return errors.New("invalid OSWorld JSON")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(v)
}

const literalMessage = `([A-Za-z][A-Za-z0-9 .,!?_-]{0,99})`

var dirPredicates = regexp.MustCompile(`^\[ -d ~/Desktop/(` + desktopName + `) \] && \[ ! -d ~/Desktop/(` + desktopName + `) \] && echo '` + literalMessage + `' \|\| echo '` + literalMessage + `'$`)

func makeProbes(raw json.RawMessage) ([]graders.Probe, error) {
	var v evaluator
	if decodeStrict(raw, &v) != nil || v.Func != "exact_match" || len(v.Postconfig) > 0 || len(v.Options) > 0 || v.Expected.Type != "rule" {
		return nil, errors.New("unsupported OSWorld evaluator or post-configuration")
	}
	if v.Result.Type == "vm_command_line" && v.Result.Shell && v.Result.Path == "" && v.Result.Selector == "" {
		var command, want string
		if json.Unmarshal(v.Result.Command, &command) == nil && json.Unmarshal(v.Expected.Rules.Expected, &want) == nil {
			m := dirPredicates.FindStringSubmatch(command)
			if m != nil && m[1] != m[2] && m[3] != m[4] && want == m[3]+"\n" {
				present, absent := true, false
				return []graders.Probe{
					{Kind: "directory_exists", Path: path.Join("Desktop", m[1]), Exists: &present},
					{Kind: "directory_exists", Path: path.Join("Desktop", m[2]), Exists: &absent},
				}, nil
			}
		}
		return nil, errors.New("unsupported OSWorld directory predicate")
	}
	p, err := makeSimpleProbe(v)
	if err != nil {
		return nil, err
	}
	return []graders.Probe{p}, nil
}

func makeSimpleProbe(v evaluator) (p graders.Probe, err error) {
	var command []string
	if len(v.Result.Command) != 0 && json.Unmarshal(v.Result.Command, &command) != nil {
		return p, errors.New("unsupported OSWorld command getter")
	}
	switch v.Result.Type {
	case "vm_command_line":
		if v.Result.Shell || len(command) != 2 || command[0] != "cat" {
			return p, errors.New("unsupported OSWorld command getter")
		}
		p.Kind = "file_text"
		p.Path, err = guestPath(command[1])
	case "command_exit":
		if v.Result.Shell || len(command) != 3 || command[0] != "test" || command[1] != "-f" {
			return p, errors.New("unsupported OSWorld exit-code getter")
		}
		p.Kind = "command_exit"
		p.Path, err = guestPath(command[2])
	case "file_exists", "directory_exists", "file_sha256", "file_text":
		p.Kind = v.Result.Type
		p.Path, err = guestPath(v.Result.Path)
	case "dom_text", "dom_exists":
		p.Kind = v.Result.Type
		p.Selector = v.Result.Selector
	default:
		return p, errors.New("unsupported OSWorld result getter")
	}
	if err != nil {
		return p, err
	}
	if (hands.ProbeRequest{Kind: p.Kind, Path: p.Path, Selector: p.Selector}).Validate() != nil {
		return p, errors.New("invalid OSWorld getter operands")
	}
	expected := v.Expected.Rules.Expected
	if len(expected) == 0 || bytes.Equal(bytes.TrimSpace(expected), []byte("null")) {
		return p, errors.New("missing OSWorld rule oracle")
	}
	if p.Kind == "command_exit" {
		err = json.Unmarshal(expected, &p.ExitCode)
		if err == nil && (p.ExitCode == nil || *p.ExitCode < 0 || *p.ExitCode > 1) {
			return p, errors.New("invalid predicate exit status")
		}
	} else if strings.HasSuffix(p.Kind, "_exists") {
		err = json.Unmarshal(expected, &p.Exists)
	} else {
		err = json.Unmarshal(expected, &p.Value)
	}
	if err != nil {
		return p, errors.New("unsupported OSWorld rule type")
	}
	return p, nil
}
