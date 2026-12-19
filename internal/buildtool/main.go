// Command buildtool runs the repository's multi-command Make targets on
// Windows, macOS and Linux using the installed Go toolchain.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

// A passing Agent grade alone does not attest that the separate BFF rendered
// a canvas card. Require its measured skeleton and the hydrated-slot grade.
func checkCanvasView(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var report struct {
		Variants []struct {
			Trials []struct {
				CaseID  string `json:"case_id"`
				Grade   struct{ Criteria map[string]float64 }
				Episode struct {
					Metrics struct {
						Skeleton *float64 `json:"bff_first_skeleton_ms"`
					}
				}
			}
		}
	}
	if err := json.Unmarshal(data, &report); err != nil {
		return err
	}
	for _, variant := range report.Variants {
		for _, trial := range variant.Trials {
			if trial.CaseID == "coedit-release-canvas" && trial.Grade.Criteria["canvas_view_hydrated"] == 1 && trial.Episode.Metrics.Skeleton != nil {
				return nil
			}
		}
	}
	return fmt.Errorf("missing measured canvas skeleton or hydrated canvas grade in BFF report")
}

func run(env []string, command string, args ...string) error {
	cmd := exec.Command(command, args...)
	cmd.Env, cmd.Stdout, cmd.Stderr = env, os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s %s: %w", command, strings.Join(args, " "), err)
	}
	return nil
}

func execute(target, dir string) error {
	switch target {
	case "eval-smoke":
		program := filepath.Join(dir, "lamp-eval")
		if runtime.GOOS == "windows" {
			program += ".exe"
		}
		if err := run(nil, "go", "build", "-o", dir+string(os.PathSeparator), "./cmd/lamp-eval", "./cmd/lamp-app"); err != nil {
			return err
		}
		// Smoke runs always exercise the bundled fixture even on a workstation
		// that also has credentials for a remote evaluation cluster.
		var env []string
		for _, v := range os.Environ() {
			if !strings.HasPrefix(strings.ToUpper(v), "LAMP_EVAL_") {
				env = append(env, v)
			}
		}
		store := filepath.Join(dir, "reports")
		candidate := filepath.Join(dir, "candidate.json")
		if err := run(env, program, "run", "--suite", "lamp-personal-bench", "--require-pass", "--store-dir", store, "--out-json", candidate); err != nil {
			return err
		}
		if err := run(env, program, "gate", "--baseline", filepath.Join("benchmarks", "lamp-personal-bench", "ci-baseline.json"), "--candidate", candidate, "--max-pass-drop", "0", "--require-security", "1"); err != nil {
			return err
		}
		view := filepath.Join(dir, "bff.json")
		if err := run(env, program, "run", "--suite", "lamp-personal-bench", "--track", "plan_swarm_rewind_and_canvas", "--mode", "bff", "--require-pass", "--store-dir", store, "--out-json", view); err != nil {
			return err
		}
		if err := checkCanvasView(view); err != nil {
			return err
		}
		for _, suite := range []string{"gaia", "taubench", "longmemeval", "osworld", "swebench"} {
			if err := run(env, program, "run", "--suite", suite, "--require-pass", "--store-dir", store); err != nil {
				return err
			}
		}
	case "cross-build":
		for _, platform := range []string{"windows/amd64", "darwin/amd64", "darwin/arm64", "linux/amd64", "linux/arm64"} {
			system, arch, _ := strings.Cut(platform, "/")
			env := append(os.Environ(), "CGO_ENABLED=0", "GOOS="+system, "GOARCH="+arch)
			out := filepath.Join(dir, system+"-"+arch)
			if err := os.Mkdir(out, 0700); err != nil {
				return err
			}
			if err := run(env, "go", "build", "-o", out+string(os.PathSeparator), "./cmd/..."); err != nil {
				return err
			}
			// Compile the remaining packages without linking the commands again.
			if err := run(env, "go", "build", "./api/...", "./app/...", "./benchmarks/...", "./computer/...",
				"./deploy/...", "./eval/...", "./evolution/...", "./gateway/...", "./harness/...", "./internal/...",
				"./pkg/...", "./providers/...", "./realtime/...", "./scheduler/..."); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("unknown build target %q", target)
	}
	return nil
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: buildtool eval-smoke|cross-build")
		os.Exit(2)
	}
	dir, err := os.MkdirTemp("", "lamp-build-")
	if err == nil {
		err = execute(os.Args[1], dir)
		if cleanupErr := os.RemoveAll(dir); err == nil {
			err = cleanupErr
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
