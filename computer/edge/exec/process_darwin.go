package edgeexec

import (
	"errors"
	"os"
	"os/exec"
	"runtime"

	"golang.org/x/sys/unix"
)

func start(dir *os.File, cmd *exec.Cmd) error {
	// fork inherits the calling thread's cwd. Restrict this change to a
	// locked, short-lived thread so concurrent commands keep their own cwd.
	started := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		if err := unix.PthreadFchdir(int(dir.Fd())); err != nil {
			runtime.UnlockOSThread()
			started <- err
			return
		}
		err := cmd.Start()
		if unix.PthreadFchdir(-1) == nil {
			runtime.UnlockOSThread()
		}
		started <- err
	}()
	return <-started
}

func observeExit(pid int) error {
	kq, err := unix.Kqueue()
	if err != nil {
		return err
	}
	defer unix.Close(kq)
	unix.CloseOnExec(kq)
	change := unix.Kevent_t{Ident: uint64(pid), Filter: unix.EVFILT_PROC, Fflags: unix.NOTE_EXIT, Flags: unix.EV_ADD | unix.EV_ONESHOT}
	var events [1]unix.Kevent_t
	for {
		n, err := unix.Kevent(kq, []unix.Kevent_t{change}, events[:], nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if errors.Is(err, unix.ESRCH) {
			return nil
		}
		if err != nil {
			return err
		}
		if n == 1 && events[0].Flags&unix.EV_ERROR != 0 && events[0].Data != int64(unix.ESRCH) {
			return unix.Errno(events[0].Data)
		}
		return nil
	}
}
