// Command lamp-guestd serves a single provisioned sandbox instance.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"strconv"

	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func env(k, fallback string) string {
	if value := os.Getenv(k); value != "" {
		return value
	}
	return fallback
}
func loadToken() (string, error) {
	path := os.Getenv("LAMP_GUEST_TOKEN_FILE")
	token := os.Getenv("LAMP_GUEST_TOKEN")
	if path == "" {
		return token, nil
	}
	if token != "" {
		return "", errors.New("choose one guest token source")
	}
	i, err := os.Lstat(path)
	if err != nil {
		return "", errors.New("cannot inspect guest token file")
	}
	if !i.Mode().IsRegular() || i.Mode().Perm()&0077 != 0 || !rootOwned(i) || i.Size() > 1025 {
		return "", errors.New("guest token file must be private")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(i, opened) {
		return "", errors.New("guest token file changed")
	}
	b, err := io.ReadAll(io.LimitReader(f, 1026))
	if err != nil {
		return "", err
	}
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	return string(b), nil
}
func run(ctx context.Context) error {
	listen := flag.String("listen", env("LAMP_GUEST_LISTEN", "unix:/run/lamp/guest.sock"), "instance-private unix:, tcp: or vsock: listener")
	instance := flag.String("instance", os.Getenv("LAMP_GUEST_INSTANCE"), "provisioned sandbox identity")
	diskID := flag.String("disk-id", os.Getenv("LAMP_GUEST_DISK_ID"), "logical owner-bound persistent workspace identity")
	workspace := flag.String("workspace", env("LAMP_GUEST_WORKSPACE", "/home/lamp/workspace"), "sandbox workspace mount")
	state := flag.String("state-dir", env("LAMP_GUEST_STATE_DIR", "/home/lamp/.lamp-state"), "private persistent guest receipts")
	browser := flag.String("browser-url", os.Getenv("LAMP_GUEST_BROWSER_URL"), "guest loopback Chromium debugger")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	if runtime.GOOS != "linux" {
		return errors.New("the guest daemon runs inside a Linux sandbox")
	}
	if _, err := lifecycle.Window(0, os.Getenv); err != nil {
		return err
	}
	token, err := loadToken()
	if err != nil {
		return err
	}
	quota, err := strconv.ParseInt(env("LAMP_GUEST_QUOTA_BYTES", "1073741824"), 10, 64)
	if err != nil || quota <= 0 {
		return errors.New("invalid guest workspace quota")
	}
	desktop := os.Getenv("LAMP_GUEST_DESKTOP_START")
	if desktop != "" && desktop != "/usr/local/bin/lamp-desktop-start" {
		return errors.New("unrecognized desktop entrypoint")
	}
	skills := os.Getenv("LAMP_GUEST_SKILL_DIR")
	if skills != "" && skills != "/opt/lamp/skills" {
		return errors.New("unrecognized guest skill directory")
	}
	filtered := os.Getenv("LAMP_GUEST_FILTERED_EGRESS")
	if filtered != "" && filtered != "0" && filtered != "1" {
		return errors.New("invalid guest filtered egress setting")
	}
	stopTelemetry, err := telemetry.StartService(ctx, "lamp-guestd", telemetry.Config{})
	if err != nil {
		return err
	}
	defer stopTelemetry()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if filtered == "1" {
		var closeRelay func()
		ctx, closeRelay, err = guestd.WithFilteredEgress(ctx)
		if err != nil {
			return err
		}
		defer closeRelay()
	}
	s, err := guestd.New(ctx, guestd.Config{InstanceID: *instance, DiskID: *diskID, Token: token, Workspace: *workspace, StateDir: *state, BrowserURL: *browser, WorkspaceQuotaBytes: quota, EnableExec: true, EnableDesktop: desktop != "", SkillDir: skills, QuiesceGuestUsers: true})
	if err != nil {
		return err
	}
	defer s.Close()
	l, err := guestd.Listen(*listen, os.Getenv("LAMP_GUEST_PRIVATE_NETWORK") == "1")
	if err != nil {
		return err
	}
	defer l.Close()
	if desktop != "" {
		done := make(chan struct{})
		defer func() {
			cancel(nil)
			<-done
		}()
		go func() {
			defer close(done)
			err := guestd.RunDesktop(ctx, *workspace, os.Getenv("LAMP_GUEST_DESKTOP_ISOLATED") == "1")
			if ctx.Err() == nil {
				if err == nil {
					err = errors.New("unexpected exit")
				}
				cancel(fmt.Errorf("desktop supervisor stopped: %w", err))
			}
		}()
	}
	err = s.ServeContext(ctx, l)
	if cause := context.Cause(ctx); cause != nil && cause != context.Canceled {
		return cause
	}
	return err
}
func main() {
	telemetry.InstallLogging()
	ctx, stop := lifecycle.ProcessContext()
	defer stop()
	if len(os.Args) == 2 && os.Args[1] == "--snapshot-stdio" {
		if err := guestd.SnapshotVolume(ctx, os.Stdin, os.Stdout); err != nil {
			os.Exit(guestd.SnapshotVolumeExitCode(err))
		}
		return
	}
	if err := run(ctx); err != nil {
		slog.Error("guest service stopped", "error", err)
		os.Exit(1)
	}
}
