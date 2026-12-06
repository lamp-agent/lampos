package hands

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

const sessionHelper = "/opt/lamp/session.py"

func (d *Docker) checkedWorkspaceVolume(ctx context.Context, r Resource) (string, error) {
	if err := d.admitEnvelope(r); err != nil {
		return "", err
	}
	if r.Lane != wire.PersonalLane || r.OwnerKey == "" {
		return "", api.ErrForbidden
	}
	name := r.ID + "-workspace"
	raw, err := d.ctl(ctx, "volume", "inspect", "--format", "{{json .}}", name)
	if err != nil {
		return "", err
	}
	var v struct {
		Name, Driver    string
		Labels, Options map[string]string
	}
	if json.Unmarshal([]byte(raw), &v) != nil || v.Name != name || v.Driver != "local" || len(v.Options) != 0 || v.Labels[labelHost] != r.Host || v.Labels[labelOwner] != r.OwnerKey {
		return "", api.ErrForbidden
	}
	return name, nil
}

// Only this fixed-purpose image helper can initialize, assign or remove
// workspace directories. Its capabilities are absent from the workload container.
func (d *Docker) workspaceHelper(ctx context.Context, r Resource, action string, args ...string) error {
	var capabilities []string
	switch action {
	case "--initialize-personal":
		if len(args) != 0 {
			return api.ErrInvalid
		}
		capabilities = []string{"CHOWN", "FOWNER", "DAC_OVERRIDE"}
	case "--create-personal":
		if len(args) != 5 || validateSession(args[0], args[3], args[4]) != nil || !api.ValidAgentID(args[1]) {
			return api.ErrInvalid
		}
		capabilities = []string{"CHOWN"}
	case "--purge-personal":
		if len(args) != 1 || !wire.ValidSessionID(args[0]) {
			return api.ErrInvalid
		}
		capabilities = []string{"FOWNER", "DAC_OVERRIDE"}
	default:
		return api.ErrInvalid
	}
	volume, err := d.checkedWorkspaceVolume(ctx, r)
	if err != nil {
		return err
	}
	call := []string{"run", "--rm", "--network", "none", "--read-only", "--user", "0:0", "--cap-drop", "ALL"}
	for _, capability := range capabilities {
		call = append(call, "--cap-add", capability)
	}
	call = append(call, "--security-opt", "no-new-privileges=true", "--pids-limit", "12", "--memory", "96m", "--cpus", "1", "--workdir", "/", "--mount", "type=volume,src="+volume+",dst="+Workspace, "--entrypoint", "timeout", d.cfg.DesktopImage, "--kill-after=2s", "60s", "python3", "-I", sessionHelper, action)
	result, err := d.command(ctx, nil, 1024, append(call, args...)...)
	if err != nil {
		return err
	}
	if result.ExitCode != 0 {
		return fmt.Errorf("%w: workspace helper %s returned %d", ErrUnavailable, action, result.ExitCode)
	}
	return nil
}

type executionScope struct {
	session, kind, title, agent string
	version                     int
}

func (d *Docker) executeScoped(ctx context.Context, r Resource, data []byte, limit int, scope executionScope, argv []string) (wire.Result, error) {
	agent, version, err := api.NormalizeAgentRef(scope.agent, scope.version)
	if err != nil {
		return wire.Result{}, BeforeDispatch(err)
	}
	identity := []string{scope.session, agent, strconv.Itoa(version)}
	metadata := []string{scope.session, agent, strconv.Itoa(version), scope.kind, scope.title}
	if err := validateSession(scope.session, scope.kind, scope.title); err != nil {
		return wire.Result{}, BeforeDispatch(err)
	}
	if r.Lane != wire.PersonalLane {
		command := append([]string{"python3", "-I", sessionHelper, "--scope-worker"}, metadata...)
		command = append(command, argv...)
		return d.execute(ctx, r, data, limit, command...)
	}
	i, ok, err := d.inspect(ctx, r)
	if err != nil {
		return wire.Result{}, BeforeDispatch(err)
	}
	if !ok || !i.State.Running || i.State.Paused {
		return wire.Result{}, BeforeDispatch(ErrUnavailable)
	}
	// The existing uid-0 process has no capabilities. It updates only the
	// root-owned index. Assigning a new directory needs the isolated helper.
	deadline, ok := ctx.Deadline()
	if !ok {
		return wire.Result{}, BeforeDispatch(api.ErrInvalid)
	}
	seconds := time.Until(deadline).Seconds()
	if seconds <= 0 {
		return wire.Result{}, BeforeDispatch(context.DeadlineExceeded)
	}
	prepare := []string{"exec", "--user", "0:0", "--workdir", "/", i.ID, "timeout", "--kill-after=1s", fmt.Sprintf("%.3fs", seconds), "python3", "-I", sessionHelper, "--prepare-personal"}
	res, err := d.command(ctx, nil, 1024, append(prepare, metadata...)...)
	if err != nil {
		return wire.Result{}, BeforeDispatch(err)
	}
	switch res.ExitCode {
	case 0:
	case 81:
		if err := d.workspaceHelper(ctx, r, "--create-personal", metadata...); err != nil {
			return wire.Result{}, BeforeDispatch(err)
		}
	default:
		return wire.Result{}, BeforeDispatch(ErrUnavailable)
	}
	command := append([]string{"python3", "-I", sessionHelper, "--enter-personal"}, identity...)
	command = append(command, argv...)
	return d.execute(ctx, r, data, limit, command...)
}
