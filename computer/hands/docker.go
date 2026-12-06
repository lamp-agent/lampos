package hands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/admission"
)

type DockerConfig struct {
	Envelope                  *admission.SandboxEnvelope
	SWEManifest               string // Local deployment allowlist of preloaded instance image IDs.
	WorkerImage, DesktopImage string
	// DevPersonalVolume enables the local persistence fixture only.
	DevPersonalVolume bool
}
type Docker struct {
	bin string
	cfg DockerConfig
	swe map[string]sweImage
}

func (d *Docker) local(ctx context.Context, args ...string) *exec.Cmd {
	// Pin the local computer daemon even if the service account has selected
	// a remote Docker context. A user's argv only follows the container ID.
	return exec.CommandContext(ctx, d.bin, append([]string{"--host", "unix:///var/run/docker.sock"}, args...)...)
}

func NewDocker(cfg DockerConfig) (*Docker, error) {
	if cfg.WorkerImage == "" || cfg.DesktopImage == "" || strings.HasPrefix(cfg.WorkerImage, "-") || strings.HasPrefix(cfg.DesktopImage, "-") {
		return nil, api.ErrInvalid
	}
	if err := cfg.applyEnvelope(); err != nil {
		return nil, err
	}
	bin, err := exec.LookPath("docker")
	if err != nil {
		return nil, ErrUnavailable
	}
	images, err := loadSWEImages(cfg.SWEManifest)
	if err != nil {
		return nil, err
	}
	return &Docker{bin: bin, cfg: cfg, swe: images}, nil
}

type sink struct {
	data    bytes.Buffer
	limit   int
	clipped bool
}

func (s *sink) Write(p []byte) (int, error) {
	n := len(p)
	left := s.limit - s.data.Len()
	if len(p) > left {
		s.clipped = true
		p = p[:left]
	}
	_, _ = s.data.Write(p)
	return n, nil
}

func (d *Docker) command(ctx context.Context, input []byte, limit int, args ...string) (wire.Result, error) {
	out, diag := &sink{limit: limit}, &sink{limit: limit}
	code, err := d.runCLI(ctx, input, out, diag, args)
	return wire.Result{ExitCode: code, Stdout: out.data.String(), Stderr: diag.data.String(), Truncated: out.clipped || diag.clipped}, err
}

func (d *Docker) runCLI(ctx context.Context, input []byte, stdout, stderr io.Writer, args []string) (int, error) {
	c := d.local(ctx, args...)
	c.WaitDelay = time.Second
	c.Stdout = stdout
	c.Stderr = stderr
	c.Stdin = bytes.NewReader(input)
	if err := c.Start(); err != nil {
		return 0, errors.Join(errNotDispatched, ErrUnavailable, ctx.Err())
	}
	err := c.Wait()
	if err != nil && ctx.Err() != nil {
		return 0, ctx.Err()
	}
	var status *exec.ExitError
	if errors.As(err, &status) {
		return status.ExitCode(), nil
	}
	if err != nil {
		return 0, ErrUnavailable
	}
	return 0, nil
}

func (d *Docker) ctl(ctx context.Context, args ...string) (string, error) {
	r, err := d.command(ctx, nil, 1<<20, args...)
	if err != nil {
		return "", err
	}
	if r.ExitCode != 0 || r.Truncated {
		return "", ErrUnavailable
	}
	return strings.TrimSpace(r.Stdout), nil
}

const labelHost = "ai.lamp.hands.host"
const labelLane = "ai.lamp.hands.lane"
const labelOwner = "ai.lamp.hands.owner"
const labelLayout = "ai.lamp.hands.layout"
const workspaceLayoutVersion = "10"

type inspect struct {
	ID     string
	Config struct {
		Labels map[string]string
		User   string
		Image  string
	}
	HostConfig struct {
		Privileged, ReadonlyRootfs              bool
		Memory, MemorySwap, PidsLimit, NanoCpus int64
		Tmpfs                                   map[string]string
		NetworkMode, PidMode                    string
		CapDrop, CapAdd, SecurityOpt            []string
	}
	Mounts []struct {
		Type, Name, Destination string
	}
	State struct {
		Running, Paused bool
	}
}

func (d *Docker) inspect(ctx context.Context, r Resource) (inspect, bool, error) {
	var info inspect
	if err := d.admitEnvelope(r); err != nil {
		return info, false, err
	}
	raw, err := d.command(ctx, nil, 1<<20, "container", "inspect", "--format", "{{json .}}", r.ID)
	if err != nil {
		return info, false, err
	}
	if raw.ExitCode != 0 {
		if strings.Contains(raw.Stderr, "No such container") || strings.Contains(raw.Stderr, "No such object") {
			return info, false, nil
		}
		return info, false, ErrUnavailable
	}
	if raw.Truncated || json.Unmarshal([]byte(raw.Stdout), &info) != nil || info.ID == "" {
		return info, false, ErrUnavailable
	}
	l := info.Config.Labels
	if l[labelHost] != r.Host || l[labelLane] != r.Lane || l[labelOwner] != r.OwnerKey {
		return info, false, api.ErrForbidden
	}
	if r.Lane == wire.PersonalLane && l[labelLayout] != workspaceLayoutVersion {
		return info, false, api.ErrConflict
	}
	if r.Lane == wire.EvalLane && (info.Config.Image != d.cfg.DesktopImage || info.HostConfig.NetworkMode != "none") {
		return info, false, api.ErrForbidden
	}
	secure := slices.Contains(info.HostConfig.SecurityOpt, "no-new-privileges=true") || slices.Contains(info.HostConfig.SecurityOpt, "no-new-privileges:true") || slices.Contains(info.HostConfig.SecurityOpt, "no-new-privileges")
	caps := slices.Contains(info.HostConfig.CapDrop, "ALL") || slices.Contains(info.HostConfig.CapDrop, "CAP_ALL")
	if info.Config.User != "1000:1000" || info.HostConfig.Privileged || !info.HostConfig.ReadonlyRootfs ||
		info.HostConfig.NetworkMode != "none" || info.HostConfig.PidMode == "host" || !caps || len(info.HostConfig.CapAdd) != 0 || !secure {
		return info, false, api.ErrForbidden
	}
	volume := false
	for _, m := range info.Mounts {
		if m.Type == "tmpfs" {
			continue
		}
		if r.Lane != wire.PersonalLane || m.Type != "volume" || m.Name != r.ID+"-workspace" || m.Destination != Workspace {
			return info, false, api.ErrForbidden
		}
		volume = true
	}
	if (r.Lane == wire.PersonalLane) != volume {
		return info, false, api.ErrForbidden
	}
	if err := d.checkEnvelope(info, r); err != nil {
		return info, false, err
	}
	return info, true, nil
}

func (d *Docker) Recover(ctx context.Context, host string) error {
	flags, err := d.ctl(ctx, "info", "--format", "{{.OSType}} {{.MemoryLimit}} {{.SwapLimit}} {{.PidsLimit}} {{.CPUCfsQuota}}")
	if err != nil {
		return err
	}
	if flags != "linux true true true true" {
		return fmt.Errorf("%w: Docker Engine lacks required cgroup controllers", ErrUnavailable)
	}

	if err := d.checkSWEImages(ctx); err != nil {
		return err
	}

	// A deployment routes each host ID to one controller and Docker daemon.
	// Stop desktops that may have outstanding operations from the prior process.
	if _, err := d.ctl(ctx, "image", "inspect", "--format", "{{.Id}}", d.cfg.WorkerImage, d.cfg.DesktopImage); err != nil {
		return err
	}
	text, err := d.ctl(ctx, "ps", "-a", "--filter", "label="+labelHost+"="+host, "--format", "{{.Names}} {{.Label \""+labelLane+"\"}} {{.Label \""+labelOwner+"\"}}")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) < 2 {
			return ErrUnavailable
		}
		r := Resource{ID: fields[0], Host: host, Lane: fields[1]}
		switch r.Lane {
		case wire.WorkerLane:
			err = d.Remove(ctx, r)
		case wire.EvalLane:
			if len(fields) != 3 {
				return ErrUnavailable
			}
			r.OwnerKey = fields[2]
			err = d.Remove(ctx, r)
		case wire.PersonalLane:
			if len(fields) != 3 {
				return ErrUnavailable
			}
			r.OwnerKey = fields[2]
			info, ok, inspectErr := d.inspect(ctx, r)
			if inspectErr != nil {
				return inspectErr
			}
			if ok && info.State.Running && !info.State.Paused {
				_, err = d.ctl(ctx, "stop", "--time", "2", info.ID)
			}
		default:
			return ErrUnavailable
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *Docker) create(ctx context.Context, r Resource) error {
	if err := d.admitEnvelope(r); err != nil {
		return err
	}
	cfg := d.cfg
	image := cfg.WorkerImage
	if r.Lane == wire.PersonalLane || r.Lane == wire.EvalLane {
		image = cfg.DesktopImage
	}
	args := []string{"create", "--name", r.ID, "--label", labelHost + "=" + r.Host, "--label", labelLane + "=" + r.Lane, "--label", labelOwner + "=" + r.OwnerKey,
		"--label", labelLayout + "=" + workspaceLayoutVersion,
		"--user", "1000:1000", "--read-only", "--security-opt", "no-new-privileges=true", "--cap-drop", "ALL", "--pids-limit", strconv.Itoa(cfg.Envelope.PIDsMax),
		"--memory", fmt.Sprintf("%dm", cfg.Envelope.MemoryMB), "--memory-swap", fmt.Sprintf("%dm", cfg.Envelope.MemoryMB), "--cpus", strconv.FormatFloat(float64(cfg.Envelope.CPUMilli)/1000, 'f', -1, 64),
		"--network", "none", "--init", "--shm-size", "128m", "--tmpfs", "/tmp:rw,nosuid,nodev,size=128m,mode=1777",
		"--tmpfs", "/opt/lamp/skills:rw,nosuid,nodev,size=96m,uid=0,gid=0,mode=0755",
		"--tmpfs", "/home/lamp:rw,nosuid,nodev,size=64m,uid=1000,gid=1000,mode=711", "--workdir", Workspace}
	if r.Lane == wire.PersonalLane {
		volume := r.ID + "-workspace"
		if _, err := d.ctl(ctx, "volume", "create", "--label", labelHost+"="+r.Host, "--label", labelOwner+"="+r.OwnerKey, volume); err != nil {
			return err
		}
		if _, err := d.checkedWorkspaceVolume(ctx, r); err != nil {
			return err
		}
		args = append(args, "--mount", "type=volume,src="+volume+",dst="+Workspace)
	} else {
		args = append(args, "--tmpfs", Workspace+":"+d.workspaceOptions())
	}
	args = append(args, image)
	_, err := d.ctl(ctx, args...)
	return err
}

func (d *Docker) Warm(ctx context.Context, r Resource) error {
	if err := d.create(ctx, r); err != nil {
		return err
	}
	info, ok, err := d.inspect(ctx, r)
	if err != nil {
		return err
	}
	if !ok {
		return ErrUnavailable
	}
	_, err = d.ctl(ctx, "start", info.ID)
	return err
}

func (d *Docker) Remove(ctx context.Context, r Resource) error {
	if r.Lane != wire.WorkerLane && r.Lane != wire.EvalLane {
		return api.ErrForbidden
	}
	i, ok, err := d.inspect(ctx, r)
	if err != nil {
		return err
	}
	if ok {
		if _, err = d.ctl(ctx, "rm", "-f", i.ID); err != nil {
			return err
		}
	}
	return nil
}

func (d *Docker) State(ctx context.Context, r Resource) (string, error) {
	i, ok, err := d.inspect(ctx, r)
	if err != nil {
		return "", err
	}
	if !ok {
		return Stopped, nil
	}
	if i.State.Paused {
		return Paused, nil
	}
	if i.State.Running {
		return Running, nil
	}
	return Stopped, nil
}

func (d *Docker) EnsureDesktop(ctx context.Context, r Resource) error {
	i, ok, err := d.inspect(ctx, r)
	if err != nil {
		return err
	}
	if !ok {
		if err = d.create(ctx, r); err != nil {
			return err
		}
		i, ok, err = d.inspect(ctx, r)
		if err != nil {
			return err
		}
		if !ok {
			return ErrUnavailable
		}
	}
	if i.State.Paused {
		if err := d.stopSnapshotHelper(ctx, r); err != nil {
			return err
		}
		_, err = d.ctl(ctx, "unpause", i.ID)
	} else if !i.State.Running {
		if r.Lane == wire.PersonalLane {
			if err = d.workspaceHelper(ctx, r, "--initialize-personal"); err != nil {
				return err
			}
		}
		_, err = d.ctl(ctx, "start", i.ID)
	}
	return err
}

func (d *Docker) Transition(ctx context.Context, r Resource, action string) error {
	i, ok, err := d.inspect(ctx, r)
	if err != nil || !ok {
		return err
	}
	switch action {
	case "pause":
		if !i.State.Paused && i.State.Running {
			_, err = d.ctl(ctx, "pause", i.ID)
		}
	case "stop":
		if i.State.Paused {
			if err := d.stopSnapshotHelper(ctx, r); err != nil {
				return err
			}
			if _, err = d.ctl(ctx, "unpause", i.ID); err != nil {
				return err
			}
		}
		if i.State.Running {
			_, err = d.ctl(ctx, "stop", "--time", "2", i.ID)
		}
	default:
		return api.ErrInvalid
	}
	return err
}

func (d *Docker) execute(ctx context.Context, r Resource, data []byte, limit int, argv ...string) (wire.Result, error) {
	i, ok, err := d.inspect(ctx, r)
	if err != nil {
		return wire.Result{}, errors.Join(errNotDispatched, err)
	}
	if !ok || !i.State.Running || i.State.Paused {
		return wire.Result{}, errors.Join(errNotDispatched, ErrUnavailable)
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return wire.Result{}, api.ErrInvalid
	}
	dur := time.Until(deadline)
	if dur <= 0 {
		return wire.Result{}, errors.Join(errNotDispatched, context.DeadlineExceeded)
	}
	args := []string{"exec", "-i", "--user", "1000:1000", "--workdir", Workspace, i.ID,
		"python3", "-I", "-c", dockerExecSupervisor, strconv.Itoa(len(data)), strconv.FormatFloat(dur.Seconds(), 'f', 6, 64)}
	return d.superviseExec(ctx, data, limit, append(args, argv...))
}

func (d *Docker) Operate(ctx context.Context, r Resource, q wire.DesktopRequest) (wire.DesktopResult, error) {
	var out wire.DesktopResult
	if wire.IsDesktopGUIAction(q.Action) {
		return d.operateDesktopGUI(ctx, r, q)
	}
	var argv []string
	switch q.Action {
	case "exec":
		if q.Command == "" || len(q.Args) > 128 || strings.ContainsRune(q.Command, 0) {
			return out, api.ErrInvalid
		}
		argv = append([]string{q.Command}, q.Args...)
	case "install":
		if len(q.Args) == 0 || len(q.Args) > 32 {
			return out, api.ErrInvalid
		}
		for _, a := range q.Args {
			if !wire.ValidPackageSpec(a) {
				return out, api.ErrInvalid
			}
		}
		argv = append([]string{"python3", "-m", "pip", "install", "--no-input", "--target", Workspace + "/env/python"}, q.Args...)
	default:
		raw, _ := json.Marshal(q)
		res, err := d.executeScoped(ctx, r, raw, 2<<20, executionScope{session: q.SessionID, kind: q.SessionKind, title: q.SessionTitle, agent: q.AgentID, version: q.AgentVersion}, []string{"python3", "-I", "/opt/lamp/browser.py"})
		if err != nil {
			return out, err
		}
		if res.ExitCode != 0 || res.Truncated || !json.Valid([]byte(res.Stdout)) {
			return out, ErrUnavailable
		}
		out.Data = json.RawMessage(res.Stdout)
		return out, nil
	}
	res, err := d.executeScoped(ctx, r, nil, 64<<10, executionScope{session: q.SessionID, kind: q.SessionKind, title: q.SessionTitle, agent: q.AgentID, version: q.AgentVersion}, argv)
	out.Result = &res
	return out, err
}

func (d *Docker) operateDesktopGUI(ctx context.Context, r Resource, q wire.DesktopRequest) (wire.DesktopResult, error) {
	var out wire.DesktopResult
	raw, err := q.MarshalDesktopGUI()
	if err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	limit := 1024
	if q.Action == wire.DesktopSnapshotAction {
		limit = wire.MaxDesktopSnapshotBytes
	}
	res, err := d.executeScoped(ctx, r, raw, limit, executionScope{session: q.SessionID, kind: q.SessionKind, title: q.SessionTitle, agent: q.AgentID, version: q.AgentVersion}, []string{"/usr/bin/python3", "-I", "/opt/lamp/desktop.py"})
	if err != nil {
		return out, err
	}
	if res.ExitCode == 2 {
		return out, api.ErrInvalid
	}
	if res.ExitCode != 0 || res.Truncated || q.ValidateDesktopGUIResult([]byte(res.Stdout)) != nil {
		return out, ErrUnavailable
	}
	out.Data = json.RawMessage(res.Stdout)
	return out, nil
}

type pipeStream struct {
	reader io.ReadCloser
	writer io.WriteCloser
	cmd    *exec.Cmd
	cancel context.CancelFunc
	once   sync.Once
}

func (s *pipeStream) Read(p []byte) (int, error) {
	return s.reader.Read(p)
}

func (s *pipeStream) Write(p []byte) (int, error) {
	return s.writer.Write(p)
}

func (s *pipeStream) Close() error {
	s.once.Do(func() {
		s.cancel()
		_ = s.writer.Close()
		_ = s.reader.Close()
		_ = s.cmd.Wait()
	})
	return nil
}

func (d *Docker) Stream(ctx context.Context, r Resource, control bool) (io.ReadWriteCloser, error) {
	port := "5901"
	if control {
		port = "5900"
	}
	return d.streamPort(ctx, r, port)
}

func (d *Docker) streamPort(ctx context.Context, r Resource, port string) (io.ReadWriteCloser, error) {
	i, ok, err := d.inspect(ctx, r)
	if err != nil {
		return nil, err
	}
	if !ok || !i.State.Running || i.State.Paused {
		return nil, ErrUnavailable
	}
	live, cancel := context.WithCancel(ctx)
	c := d.local(live, "exec", "-i", i.ID, "socat", "-", "TCP4:127.0.0.1:"+port)
	c.WaitDelay = time.Second
	reader, err := c.StdoutPipe()
	if err != nil {
		cancel()
		return nil, ErrUnavailable
	}
	writer, err := c.StdinPipe()
	if err != nil {
		cancel()
		reader.Close()
		return nil, ErrUnavailable
	}
	if err = c.Start(); err != nil {
		cancel()
		reader.Close()
		writer.Close()
		return nil, ErrUnavailable
	}
	return &pipeStream{reader: reader, writer: writer, cmd: c, cancel: cancel}, nil
}
