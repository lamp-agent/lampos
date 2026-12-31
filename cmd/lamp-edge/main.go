// lamp-edge pairs this workstation and shares one workspace with device-local permissions.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"

	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const usage = `Usage:
  lamp-edge --version
  lamp-edge login --gateway https://gateway.example.org [--device-name NAME]
  lamp-edge up --workspace DIR [--alias NAME] [--allow-write] [--allow-exec] [--allow-preview-ports PORTS]
  lamp-edge checkpoint --workspace DIR --session ID [--alias NAME] [--request ID]
  lamp-edge restore --workspace DIR --session ID --request ID [--alias NAME] [--approve-sha256 HASH]
  lamp-edge restore --workspace DIR --session ID --mutation CHECKPOINT_ID [--alias NAME] [--approve-sha256 HASH]
  lamp-edge logout

Approve the displayed code in your signed-in workbench. The device key stays
in this OS user's private configuration directory. "up" runs in the foreground,
shares files read-only by default and reconnects until canceled with Ctrl+C.
--allow-write enables edits with local safety checkpoints. --allow-exec enables
individually approved commands with your OS user's permissions. --allow-preview-ports
accepts comma-separated loopback ports for authenticated web previews.
For local HTTP, pass --insecure-loopback to login and up. To re-pair after
revocation or a server signing-key change, stop up with Ctrl+C, revoke the
old device in Local devices, run lamp-edge logout, then login again.
Logout removes the local device credential and pinned server keys.
Stop up before running either timeline command. A checkpoint stores file bytes
in the private device profile and publishes a manifest digest and change counts.
Restore captures a safety checkpoint and displays the exact target and command hash.
Review the local plan, then repeat the command with --approve-sha256 HASH to apply it.
`

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Println("LampOS v" + lifecycle.ReleaseVersion)
		return
	}
	telemetry.InstallLogging()
	identity.SetKeyRotationObserver(telemetry.AuditKeyRotation)
	ctx, stop := lifecycle.ProcessContext()
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stderr); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "lamp-edge:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Fprint(out, usage)
		return nil
	}
	stopTelemetry, err := telemetry.StartService(ctx, "lamp-edge", telemetry.Config{})
	if err != nil {
		return err
	}
	defer stopTelemetry()
	dir, err := stateDirectory()
	if err != nil {
		return err
	}
	f := flag.NewFlagSet("lamp-edge "+args[0], flag.ContinueOnError)
	f.SetOutput(out)
	switch args[0] {
	case "checkpoint", "restore":
		path := f.String("workspace", "", "previously registered workspace directory")
		alias := f.String("alias", "", "registered mount alias")
		session := f.String("session", "", "native session ID bound to the mount")
		op := f.String("request", "", "rewind operation ID or reusable checkpoint ID")
		var approval, mutation string
		if args[0] == "restore" {
			f.StringVar(&approval, "approve-sha256", "", "apply the reviewed local restore command")
			f.StringVar(&mutation, "mutation", "", "restore the file captured in a local edit checkpoint")
		}
		local := f.Bool("insecure-loopback", false, "allow local-development HTTP")
		if err = f.Parse(args[1:]); err != nil {
			return err
		}
		if f.NArg() != 0 || *path == "" || *session == "" {
			return errors.New("supply --workspace and --session")
		}
		if args[0] == "restore" && (*op == "") == (mutation == "") {
			return errors.New("choose exactly one of --request or --mutation for restore")
		}
		if mutation != "" {
			return localSnapshot(ctx, dir, restoreMutation, *path, *alias, *session, mutation, approval, *local, httpClient(), out)
		}
		return localSnapshot(ctx, dir, args[0], *path, *alias, *session, *op, approval, *local, httpClient(), out)
	case "logout":
		if err = f.Parse(args[1:]); err != nil {
			return err
		}
		if f.NArg() != 0 {
			return errors.New("logout accepts no arguments")
		}
		return logout(dir, out)
	case "login":
		local := f.Bool("insecure-loopback", false, "allow HTTP only to a literal loopback address or localhost")
		gateway := f.String("gateway", "", "HTTPS gateway origin")
		name := f.String("device-name", runtime.GOOS+" workstation", "device label shown to the approving user")
		if err = f.Parse(args[1:]); err != nil {
			return err
		}
		if f.NArg() != 0 || *gateway == "" {
			return errors.New("login requires --gateway ORIGIN and no positional arguments")
		}
		return login(ctx, dir, *gateway, *name, *local, httpClient(), out)
	case "up":
		local := f.Bool("insecure-loopback", false, "allow HTTP only to a literal loopback address or localhost")
		path := f.String("workspace", "", "directory to share while this process runs")
		alias := f.String("alias", "", "stable mount alias (default: workspace directory name)")
		policy := f.String("exec-policy", "", "legacy read_only policy")
		write := f.Bool("allow-write", false, "permit scoped writes and deletes with local checkpoints")
		execute := f.Bool("allow-exec", false, "run commands individually approved in the workbench with this OS user's permissions")
		ports := f.String("allow-preview-ports", "", "comma-separated ports on 127.0.0.1 to expose as authenticated web previews")
		if err = f.Parse(args[1:]); err != nil {
			return err
		}
		if f.NArg() != 0 || *path == "" {
			return errors.New("up requires --workspace DIR and no positional arguments")
		}
		caps, err := mountCapabilities(*write, *execute, *ports)
		if err != nil {
			return err
		}
		return up(ctx, dir, *path, *alias, *policy, caps, *local, httpClient(), out)
	default:
		return errors.New("unknown command; see lamp-edge --help")
	}
}
