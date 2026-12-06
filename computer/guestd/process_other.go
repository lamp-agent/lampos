//go:build !linux

package guestd

import (
	"context"
	"errors"
	"os"
	"os/exec"
)

// The guest agent and its credential boundary run in a Linux container or
// microVM. Windows and macOS controllers use the HTTP/2 client.
var errGuestLinux = errors.New("guest job execution requires a Linux guest")

func checkJobDirectory(string) error        { return errGuestLinux }
func lockJobStore(string) (*os.File, error) { return nil, errGuestLinux }
func syncJobDir(string) error               { return errGuestLinux }
func prepareJobProcess(context.Context, string, []string) (*exec.Cmd, error) {
	return nil, errGuestLinux
}
func runJobProcess(*exec.Cmd) error { return errGuestLinux }
