//go:build linux

package guestd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"golang.org/x/sys/unix"
)

// Detached session processes and the browser may write independently of a
// guest job. Only PID 1 in the dedicated VM/container may enumerate and stop
// all sandbox-user threads. A guestd crash tears down this PID namespace.
func quiesceGuestUsers(ctx context.Context) (func(), error) {
	if os.Getpid() != 1 || os.Geteuid() != 0 {
		return nil, api.ErrForbidden
	}
	return suspendWorkspaceWriters(ctx, func() ([]int, error) {
		all, err := os.ReadDir("/proc")
		if err != nil {
			return nil, err
		}
		var pids []int
		for _, entry := range all {
			if pid, err := strconv.Atoi(entry.Name()); err == nil && pid > 1 {
				pids = append(pids, pid)
			}
		}
		return pids, nil
	})
}

func procStatus(name string) (guestUser, stopped bool, err error) {
	raw, err := os.ReadFile(name)
	if err != nil {
		return false, false, err
	}
	var foundUID, foundState bool
	for line := range strings.SplitSeq(string(raw), "\n") {
		key, value, _ := strings.Cut(line, ":")
		switch key {
		case "Uid":
			ids := strings.Fields(value)
			if len(ids) == 4 {
				foundUID = true
				for _, id := range ids {
					guestUser = guestUser || id == "1000"
				}
			}
		case "State":
			if state := strings.TrimSpace(value); len(state) > 0 {
				stopped = strings.ContainsRune("TtZX", rune(state[0]))
				foundState = true
			}
		}
	}
	if !foundUID || !foundState {
		return false, false, api.ErrConflict
	}
	return guestUser, stopped, nil
}

func vanished(err error) bool { return errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH) }

func suspendWorkspaceWriters(ctx context.Context, list func() ([]int, error)) (func(), error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	held := make(map[int]int)
	resume := func() {
		for _, fd := range held {
			_ = unix.PidfdSendSignal(fd, unix.SIGCONT, nil, 0)
			_ = unix.Close(fd)
		}
	}
	complete := false
	defer func() {
		if !complete {
			resume()
		}
	}()
	for quiet := 0; quiet < 2; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		quiet++
		pids, err := list()
		if err != nil {
			return nil, err
		}
		for _, pid := range pids {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			path := filepath.Join("/proc", strconv.Itoa(pid))
			fd, present := held[pid]
			if !present {
				fd, err = unix.PidfdOpen(pid, 0)
				if vanished(err) {
					continue
				}
				if err != nil {
					return nil, err
				}
			}
			user, stopped, err := procStatus(filepath.Join(path, "status"))
			if err != nil || !user {
				if !present {
					_ = unix.Close(fd)
				}
				if err != nil && !vanished(err) {
					return nil, err
				}
				continue
			}
			if !stopped {
				if !present {
					err = unix.PidfdSendSignal(fd, unix.SIGSTOP, nil, 0)
					if err != nil {
						_ = unix.Close(fd)
						if vanished(err) {
							continue
						}
						return nil, err
					}
					held[pid] = fd
				}
				quiet = 0
				continue
			}
			if !present {
				_ = unix.Close(fd)
			}
			threads, err := os.ReadDir(filepath.Join(path, "task"))
			if vanished(err) {
				continue
			}
			if err != nil {
				return nil, err
			}
			for _, thread := range threads {
				_, stopped, err = procStatus(filepath.Join(path, "task", thread.Name(), "status"))
				if vanished(err) {
					continue
				}
				if err != nil {
					return nil, err
				}
				if !stopped {
					quiet = 0
					break
				}
			}
		}
		if quiet < 2 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	complete = true
	return resume, nil
}
