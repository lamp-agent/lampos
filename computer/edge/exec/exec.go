// Package edgeexec runs an explicitly approved command on the paired device.
// Callers own the mount opt-in, passport, and approval checks. The workspace
// descriptor scopes the starting directory. The child runs as the device user.
package edgeexec

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

type Result struct {
	Stdout, Stderr                   []byte
	StdoutTruncated, StderrTruncated bool
	ExitCode                         int
}

type capture struct {
	data      []byte
	truncated bool
}

func (c *capture) Write(p []byte) (int, error) {
	n := min(len(p), edge.MaxExecOutputBytes-len(c.data))
	c.data = append(c.data, p[:n]...)
	c.truncated = c.truncated || n < len(p)
	return len(p), nil
}

// Run uses an argv vector, a pinned workspace directory, a minimal environment
// and a bounded process lifetime. A nonzero program exit is a successful
// observation and is reported in ExitCode. Restriction or startup errors do
// not expose local filesystem details in the device response.
func Run(ctx context.Context, root *os.Root, argv []string, cwd string, timeout time.Duration) (Result, error) {
	if root == nil || timeout < 0 || timeout > time.Duration(edge.MaxExecTimeoutSeconds)*time.Second ||
		!edge.ValidCommand(argv, cwd, int(timeout/time.Second)) {
		return Result{}, api.ErrInvalid
	}
	if timeout == 0 {
		timeout = time.Duration(edge.DefaultExecTimeoutSeconds) * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	dir, err := openDirectory(root, cwd)
	if err != nil {
		return Result{}, api.ErrForbidden
	}
	defer dir.Close()

	program, env, err := executable(argv[0])
	if err != nil {
		return Result{}, err
	}
	var stdout, stderr capture
	code, err := run(ctx, dir, program, argv, env, &stdout, &stderr)
	if err != nil {
		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		return Result{}, api.ErrForbidden
	}
	return Result{Stdout: stdout.data, Stderr: stderr.data, ExitCode: code,
		StdoutTruncated: stdout.truncated, StderrTruncated: stderr.truncated}, nil
}

// Resolve one component at a time under its verified parent's handle. An
// in-workspace symlink must not disguise a protected cwd such as .git.
func openDirectory(root *os.Root, cwd string) (*os.File, error) {
	parent, err := root.OpenRoot(".")
	if err != nil {
		return nil, err
	}
	defer func() { parent.Close() }()
	for part := range strings.SplitSeq(cwd, "/") {
		if part == "." {
			continue
		}
		info, err := parent.Lstat(part)
		if err != nil || !info.IsDir() || info.Mode()&(fs.ModeSymlink|fs.ModeIrregular) != 0 {
			return nil, api.ErrForbidden
		}
		child, err := parent.OpenRoot(part)
		if err != nil {
			return nil, err
		}
		parent.Close()
		parent = child
		mounted, err := parent.Stat(".")
		if err != nil || !os.SameFile(info, mounted) {
			return nil, api.ErrForbidden
		}
	}
	return parent.Open(".")
}

// Bare program names resolve only in device system directories. An explicitly
// named absolute executable is part of the approved argv. Never search the
// workspace or inherit the daemon's PATH/PATHEXT.
func resolve(name string, dirs []string) (string, error) {
	if !filepath.IsAbs(name) && (filepath.Base(name) != name || name == "." || name == "..") {
		return "", api.ErrInvalid
	}
	paths := []string{name}
	if !filepath.IsAbs(name) {
		paths = make([]string, 0, len(dirs))
		for _, dir := range dirs {
			paths = append(paths, filepath.Join(dir, name))
		}
	}
	for _, candidate := range paths {
		resolved, err := filepath.EvalSymlinks(candidate)
		if err != nil {
			continue
		}
		if shell(name) || shell(resolved) {
			return "", api.ErrForbidden
		}
		info, err := os.Stat(resolved)
		if err == nil && info.Mode().IsRegular() && runnable(resolved, info) {
			return resolved, nil
		}
	}
	return "", fs.ErrNotExist
}

func shell(name string) bool {
	base := strings.ToLower(filepath.Base(name))
	switch strings.TrimSuffix(base, ".exe") {
	case "sh", "ash", "bash", "dash", "ksh", "zsh", "fish", "csh", "tcsh",
		"cmd", "command.com", "powershell", "pwsh":
		return true
	}
	return false
}
