package guestd

import (
	"context"
	"os"
)

// RunDesktop starts the image-owned entrypoint with the same unprivileged
// identity as sandbox jobs. No CLI argument can specify an executable.
func RunDesktop(ctx context.Context, workspace string, isolated bool) error {
	cmd, err := prepareJobProcess(ctx, workspace, []string{"/usr/local/bin/lamp-desktop-start"})
	if err != nil {
		return err
	}
	cmd.Env = append(cmd.Env, "DISPLAY=:1", "XDG_RUNTIME_DIR=/tmp/lamp-xdg", "XDG_CACHE_HOME=/tmp/lamp-cache", "XDG_CONFIG_HOME=/tmp/lamp-config")
	if isolated {
		cmd.Env = append(cmd.Env, "LAMP_GUEST_DESKTOP_ISOLATED=1")
	}
	cmd.Stderr = os.Stderr
	return runJobProcess(cmd)
}
