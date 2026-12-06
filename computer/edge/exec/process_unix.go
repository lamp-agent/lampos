//go:build linux || darwin

package edgeexec

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

func executable(name string) (string, []string, error) {
	const path = "/usr/local/bin:/usr/bin:/bin"
	program, err := resolve(name, strings.Split(path, ":"))
	return program, []string{"LANG=C", "PATH=" + path}, err
}

func runnable(_ string, info fs.FileInfo) bool { return info.Mode().Perm()&0111 != 0 }

func run(ctx context.Context, dir *os.File, program string, argv, env []string, stdout, stderr *capture) (int, error) {
	cmd := exec.Command(program, argv[1:]...)
	cmd.Args[0] = argv[0]
	cmd.Env = env
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = time.Second
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := start(dir, cmd); err != nil {
		return 0, err
	}

	// Observe exit without reaping the leader. Its PID/PGID stays allocated
	// until Wait, so cleanup cannot signal an unrelated, recycled group.
	exited := make(chan error, 1)
	go func() { exited <- observeExit(cmd.Process.Pid) }()
	var observeErr error
	select {
	case observeErr = <-exited:
	case <-ctx.Done():
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Process.Kill()
		observeErr = <-exited
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	if observeErr != nil {
		_ = cmd.Process.Kill()
	}
	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if observeErr != nil {
		return 0, observeErr
	}
	var exit *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exit) {
		return 0, waitErr
	}
	return cmd.ProcessState.ExitCode(), nil
}
