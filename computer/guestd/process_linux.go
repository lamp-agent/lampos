//go:build linux

package guestd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/security"
)

func checkJobDirectory(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !fi.IsDir() || fi.Mode().Perm()&0077 != 0 || !ok || st.Uid != uint32(os.Geteuid()) {
		return errors.New("guest job state requires a private daemon-owned directory")
	}
	return nil
}

func lockJobStore(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func syncJobDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func prepareJobProcess(ctx context.Context, workspace string, argv []string) (*exec.Cmd, error) {
	if os.Geteuid() != 0 {
		return nil, fmt.Errorf("%w: guestd requires distinct daemon and job credentials", api.ErrForbidden)
	}
	program := argv[0]
	switch {
	case filepath.IsAbs(program):
	case strings.Contains(program, "/"):
		if !filepath.IsLocal(program) {
			return nil, api.ErrInvalid
		}
		program = filepath.Join(workspace, program)
	default:
		program = filepath.Join("/usr/bin", program)
		if _, err := os.Stat(program); errors.Is(err, os.ErrNotExist) {
			program = filepath.Join("/bin", argv[0])
		}
	}
	cmd := exec.CommandContext(ctx, program, argv[1:]...)
	cmd.Dir = workspace
	cmd.Env = security.GuestBaseEnvironment()
	if env, ok := ctx.Value(egressEnvKey{}).([]string); ok {
		cmd.Env = append(cmd.Env, env...)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid:    true,
		Pdeathsig:  syscall.SIGKILL,
		Credential: &syscall.Credential{Uid: 1000, Gid: 1000, Groups: []uint32{}},
	}
	cmd.Cancel = func() error { return signalJobGroup(cmd) }
	cmd.WaitDelay = 500 * time.Millisecond
	return cmd, nil
}

func signalJobGroup(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return os.ErrProcessDone
	}
	err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}

// no_new_privs is inherited across fork and exec. Apply it on a dedicated OS
// thread which the Go runtime discards when this goroutine exits. This also
// keeps the parent thread for Linux Pdeathsig alive for the command's lifetime.
func runJobProcess(cmd *exec.Cmd) error {
	result := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		const prSetNoNewPrivs = 38
		if _, _, errno := syscall.RawSyscall6(syscall.SYS_PRCTL, prSetNoNewPrivs, 1, 0, 0, 0, 0); errno != 0 {
			result <- errno
			return
		}
		if err := cmd.Start(); err != nil {
			result <- err
			return
		}
		err := cmd.Wait()
		_ = signalJobGroup(cmd)
		result <- err
	}()
	return <-result
}
