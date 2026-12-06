package dockerdev

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/security/egress"
)

const (
	instanceLabel    = "io.lamp.instance"
	roleLabel        = "io.lamp.role"
	policyLabel      = "io.lamp.egress-policy"
	guestPort        = "17381/tcp"
	stateRoot        = "/home/lamp"
	ctlRoot          = "/run/lamp"
	skillRoot        = "/opt/lamp/skills"
	skillRootEnv     = "LAMP_GUEST_SKILL_DIR=" + skillRoot
	skillTmpfs       = "rw,exec,nosuid,nodev,size=64m,mode=0755,uid=0,gid=0"
	egressAuditRoot  = "/var/log/lamp-egress"
	egressAuditTmpfs = "rw,noexec,nosuid,nodev,size=16m,mode=0700,uid=0,gid=0"
)

func name(s drivers.Spec, role string) string { return "lamp-" + s.InstanceID() + "-" + role }
func labels(s drivers.Spec, role string) map[string]string {
	return map[string]string{instanceLabel: s.InstanceID(), roleLabel: role}
}

func (d *Driver) policy(s drivers.Spec) string {
	return egress.PolicyBinding(d.filteredHash, s.Security)
}

const egressInit = "/usr/local/sbin/lamp-egress-init"

var egressInitCaps = []string{"NET_ADMIN", "SETPCAP"}

// The relay receives a complete validated envelope. The proxy applies its port
// restrictions and the initializer uses the same rate to program Linux tc.
func egressEnvelope(s drivers.Spec) string {
	raw, _ := json.Marshal(s.Security)
	return string(raw)
}

func (d *Driver) egressEnv(s drivers.Spec) []string {
	env := []string{"LAMP_EGRESS_ORIGINS=" + d.origins, "LAMP_EGRESS_ENVELOPE=" + egressEnvelope(s), "LAMP_EGRESS_BPS=" + strconv.FormatInt(s.Security.MaxEgressBps, 10)}
	if d.cfg.Runtime == "runsc" {
		env = append(env, "LAMP_EGRESS_TRANSPORT=tls-unix")
	}
	return env
}

func hasEgressEnv(env, want []string) bool {
	for _, v := range want {
		name, _, _ := strings.Cut(v, "=")
		n := 0
		for _, setting := range env {
			if strings.HasPrefix(setting, name+"=") {
				if setting != v {
					return false
				}
				n++
			}
		}
		if n != 1 {
			return false
		}
	}
	return true
}

type volume struct {
	Name, Driver, Scope string
	Labels, Options     map[string]string
}

func (d *Driver) volumes(ctx context.Context, s drivers.Spec, role string, create bool) (volume, error) {
	v := volume{}
	n := name(s, role)
	size := s.Security.DiskQuotaMB
	mode := "0755"
	if role == "ctl" {
		size = 1
		if s.Security.EgressMode == security.EgressFiltered {
			mode = "0700"
		}
	}
	opts := map[string]string{"type": "tmpfs", "device": "tmpfs", "o": "nodev,nosuid,size=" + strconv.Itoa(size) + "m,mode=" + mode}
	path := "/volumes/" + n
	err := d.json(ctx, "GET", path, nil, &v)
	if create && errors.Is(err, errMissing) {
		err = d.json(ctx, "POST", "/volumes/create", map[string]any{"Name": n, "Labels": labels(s, role), "Driver": "local", "DriverOpts": opts}, &v)
	}
	if err != nil {
		return v, err
	}
	if v.Name != n || v.Labels[instanceLabel] != s.InstanceID() || v.Labels[roleLabel] != role || v.Driver != "local" || v.Scope != "local" || len(v.Options) != len(opts) {
		return v, api.ErrForbidden
	}
	for k, want := range opts {
		if v.Options[k] != want {
			return v, api.ErrForbidden
		}
	}
	return v, nil
}

type portBinding struct {
	HostIP   string `json:"HostIp"`
	HostPort string
}

type inspected struct {
	ID     string `json:"Id"`
	Config struct {
		Image, User string
		Labels      map[string]string
		Entrypoint  []string
		Cmd, Env    []string
	}
	HostConfig struct {
		NetworkMode, Runtime, PidMode, IpcMode           string
		Privileged, ReadonlyRootfs                       bool
		PidsLimit, Memory, MemorySwap, NanoCpus          int64
		CapDrop, CapAdd, SecurityOpt, Binds, VolumesFrom []string
		Devices                                          []struct{ PathOnHost string }
		PortBindings                                     map[string][]portBinding
		Tmpfs                                            map[string]string
	}
	State struct {
		Running, Paused bool
		Status          string
	}
	Mounts []struct {
		Type, Name, Destination string
		RW                      bool
	}
	NetworkSettings struct {
		Ports    map[string][]portBinding
		Networks map[string]any
	}
}

func (d *Driver) inspect(ctx context.Context, s drivers.Spec, role string) (inspected, error) {
	var v inspected
	err := d.json(ctx, "GET", "/containers/"+name(s, role)+"/json", nil, &v)
	if err != nil {
		return v, err
	}
	if len(v.ID) != 64 || v.Config.Labels[instanceLabel] != s.InstanceID() || v.Config.Labels[roleLabel] != role {
		return v, api.ErrForbidden
	}
	return v, nil
}

func capsEqual(raw, want []string) bool {
	if len(raw) != len(want) {
		return false
	}
	for _, v := range raw {
		if !slices.Contains(want, strings.TrimPrefix(v, "CAP_")) {
			return false
		}
	}
	return true
}

// Engine versions differ on whether HostConfig.Tmpfs also appears in
// Mounts. Verify the provisioned options at their source. Older guests
// have neither the bundle-store setting nor its tmpfs.
func checkTmpfs(role string, mounts map[string]string, env []string) error {
	if role == "egress" {
		if len(mounts) != 1 || mounts[egressAuditRoot] != egressAuditTmpfs {
			return api.ErrForbidden
		}
		return nil
	}
	for dest, options := range mounts {
		if role != "guest" {
			return api.ErrForbidden
		}
		switch dest {
		case "/tmp":
		case skillRoot:
			if options != skillTmpfs {
				return api.ErrForbidden
			}
		default:
			return api.ErrForbidden
		}
	}
	advertised := false
	for _, setting := range env {
		if strings.HasPrefix(setting, "LAMP_GUEST_SKILL_DIR=") {
			if advertised || setting != skillRootEnv {
				return api.ErrForbidden
			}
			advertised = true
		}
	}
	if advertised != (mounts[skillRoot] == skillTmpfs) {
		return api.ErrForbidden
	}
	return nil
}

func (d *Driver) checkContainer(s drivers.Spec, role string, v inspected) error {
	h := v.HostConfig
	secure := slices.Contains(h.SecurityOpt, "no-new-privileges") || slices.Contains(h.SecurityOpt, "no-new-privileges:true") || slices.Contains(h.SecurityOpt, "no-new-privileges=true")
	if v.Config.Labels[policyLabel] != d.policy(s) || v.Config.Image != d.cfg.Image || v.Config.User != "0:0" || !h.ReadonlyRootfs || h.Privileged || !secure || !capsEqual(h.CapDrop, []string{"ALL"}) || len(h.Devices) > 0 || len(h.Binds) > 0 || len(h.VolumesFrom) > 0 || h.PidMode != "" || h.IpcMode == "host" {
		return api.ErrForbidden
	}
	if err := checkTmpfs(role, h.Tmpfs, v.Config.Env); err != nil {
		return err
	}
	if d.cfg.Runtime == "runsc" && s.Security.EgressMode == security.EgressFiltered && role != "guest" && h.Runtime != "runc" {
		return api.ErrForbidden
	}
	if role == "guest" {
		if s.Security.EgressMode == security.EgressFiltered && d.cfg.Runtime == "runsc" && !hasEgressEnv(v.Config.Env, []string{"LAMP_GUEST_EGRESS_TRANSPORT=tls-unix"}) {
			return api.ErrForbidden
		}
		if slices.Contains(v.Config.Env, "LAMP_GUEST_FILTERED_EGRESS=1") != (s.Security.EgressMode == security.EgressFiltered) || !slices.Contains(v.Config.Env, "LAMP_GUEST_INSTANCE="+s.InstanceID()) || !slices.Contains(v.Config.Env, "LAMP_GUEST_DISK_ID="+s.DiskID()) {
			return api.ErrForbidden
		}
		if v.State.Running && (len(v.NetworkSettings.Networks) != 1 || v.NetworkSettings.Networks["none"] == nil) {
			return api.ErrForbidden
		}
		if h.NetworkMode != "none" || h.PidsLimit != int64(s.Security.PIDsMax) || h.Memory != int64(s.Security.MemoryMB)<<20 || h.MemorySwap != h.Memory || h.NanoCpus != int64(s.Security.CPUMilli)*1e6 || !capsEqual(h.CapAdd, guestCaps) || len(h.PortBindings) != 0 || d.cfg.Runtime != "" && h.Runtime != d.cfg.Runtime {
			return api.ErrForbidden
		}
	} else if role == "egress" {
		if v.State.Running && (len(v.NetworkSettings.Networks) != 1 || v.NetworkSettings.Networks["bridge"] == nil) {
			return api.ErrForbidden
		}
		if s.Security.EgressMode != security.EgressFiltered || d.filteredHash == "" || !slices.Equal(v.Config.Entrypoint, []string{egressInit}) || len(v.Config.Cmd) != 0 || !hasEgressEnv(v.Config.Env, d.egressEnv(s)) || h.NetworkMode != "bridge" || !capsEqual(h.CapAdd, egressInitCaps) || len(h.PortBindings) != 0 || h.PidsLimit != 32 || h.Memory != 64<<20 || h.MemorySwap != h.Memory || h.NanoCpus != 100e6 {
			return api.ErrForbidden
		}
	} else {
		p := h.PortBindings[guestPort]
		if len(v.Config.Entrypoint) != 1 || v.Config.Entrypoint[0] != "/usr/local/bin/lamp-guest-relay" || h.NetworkMode != "bridge" || len(h.CapAdd) != 0 || len(h.PortBindings) != 1 || len(p) != 1 || p[0].HostIP != "127.0.0.1" || h.PidsLimit != 32 || h.Memory != 32<<20 || h.MemorySwap != h.Memory || h.NanoCpus != 100e6 {
			return api.ErrForbidden
		}
	}
	found := map[string]bool{}
	for _, m := range v.Mounts {
		switch m.Destination {
		case stateRoot, ctlRoot:
			expect := "data"
			if m.Destination == ctlRoot {
				expect = "ctl"
			}
			if m.Type != "volume" || m.Name != name(s, expect) || m.RW != (role != "relay" || m.Destination == stateRoot) {
				return api.ErrForbidden
			}
			found[expect] = true
		case "/tmp":
			if role != "guest" || m.Type != "tmpfs" {
				return api.ErrForbidden
			}
		case skillRoot:
			if role != "guest" || m.Type != "tmpfs" || !m.RW || h.Tmpfs[skillRoot] != skillTmpfs {
				return api.ErrForbidden
			}
		case egressAuditRoot:
			if role != "egress" || m.Type != "tmpfs" || !m.RW {
				return api.ErrForbidden
			}
		default:
			return api.ErrForbidden
		}
	}
	if found["data"] != (role != "egress") || !found["ctl"] {
		return api.ErrForbidden
	}
	return nil
}

var guestCaps = []string{"SETUID", "SETGID", "KILL", "CHOWN", "DAC_OVERRIDE", "FOWNER"}

func (d *Driver) createContainer(ctx context.Context, s drivers.Spec, role string) (inspected, error) {
	v, err := d.inspect(ctx, s, role)
	if err == nil {
		return v, d.checkContainer(s, role, v)
	}
	if !errors.Is(err, errMissing) {
		return v, err
	}
	vol := func(role, dest string, ro bool) any {
		return map[string]any{"Type": "volume", "Source": name(s, role), "Target": dest, "ReadOnly": ro, "VolumeOptions": map[string]bool{"NoCopy": true}}
	}
	h := map[string]any{"ReadonlyRootfs": true, "CapDrop": []string{"ALL"}, "SecurityOpt": []string{"no-new-privileges:true"}, "Mounts": []any{vol("data", stateRoot, false), vol("ctl", ctlRoot, role == "relay")}, "LogConfig": map[string]any{"Type": "none"}}
	owned := labels(s, role)
	owned[policyLabel] = d.policy(s)
	c := map[string]any{"Image": d.cfg.Image, "User": "0:0", "Labels": owned, "HostConfig": h}
	if role == "guest" {
		token, err := drivers.GuestToken(d.cfg.GuestKey, s)
		if err != nil {
			return v, err
		}
		c["Env"] = []string{"LAMP_GUEST_INSTANCE=" + s.InstanceID(), "LAMP_GUEST_DISK_ID=" + s.DiskID(), "LAMP_GUEST_TOKEN=" + token, "LAMP_GUEST_LISTEN=unix:/run/lamp/guest.sock", "LAMP_GUEST_DESKTOP_ISOLATED=1", "LAMP_GUEST_WORKSPACE=/home/lamp/workspace", "LAMP_GUEST_STATE_DIR=/home/lamp/.lamp-state", skillRootEnv, "LAMP_GUEST_QUOTA_BYTES=" + strconv.FormatInt(int64(s.Security.DiskQuotaMB)<<20, 10)}
		if s.Security.EgressMode == security.EgressFiltered {
			c["Env"] = append(c["Env"].([]string), "LAMP_GUEST_FILTERED_EGRESS=1")
			if d.cfg.Runtime == "runsc" {
				c["Env"] = append(c["Env"].([]string), "LAMP_GUEST_EGRESS_TRANSPORT=tls-unix")
			}
		}
		h["NetworkMode"] = "none"
		h["CapAdd"] = guestCaps
		h["PidsLimit"] = s.Security.PIDsMax
		h["Memory"] = int64(s.Security.MemoryMB) << 20
		h["MemorySwap"] = h["Memory"]
		h["NanoCpus"] = int64(s.Security.CPUMilli) * 1e6
		h["Tmpfs"] = map[string]string{"/tmp": "rw,nosuid,nodev,size=32m,mode=1777", skillRoot: skillTmpfs}
		if d.cfg.Runtime != "" {
			h["Runtime"] = d.cfg.Runtime
		}
	} else {
		if d.cfg.Runtime == "runsc" && s.Security.EgressMode == security.EgressFiltered {
			// Trusted helpers use the kernel's UDS namespace and the guard
			// sets its TBF there even on a daemon whose default is runsc.
			h["Runtime"] = "runc"
		}
		c["Entrypoint"] = []string{"/usr/local/bin/lamp-guest-relay"}
		c["WorkingDir"] = "/"
		c["Cmd"] = []string{}
		h["NetworkMode"] = "bridge"
		h["PidsLimit"] = 32
		h["Memory"] = 32 << 20
		if role == "egress" {
			c["Entrypoint"] = []string{egressInit}
			c["Env"] = d.egressEnv(s)
			h["CapAdd"] = egressInitCaps
			h["Mounts"] = []any{vol("ctl", ctlRoot, false)}
			h["Tmpfs"] = map[string]string{egressAuditRoot: egressAuditTmpfs}
			h["Memory"] = 64 << 20
		} else {
			c["ExposedPorts"] = map[string]any{guestPort: map[string]any{}}
			h["PortBindings"] = map[string][]portBinding{guestPort: {{HostIP: "127.0.0.1"}}}
		}
		h["MemorySwap"] = h["Memory"]
		h["NanoCpus"] = 100e6
	}
	if err = d.json(ctx, "POST", "/containers/create?name="+url.QueryEscape(name(s, role)), c, nil); err != nil && !errors.Is(err, errConflict) {
		return v, err
	}
	v, err = d.inspect(ctx, s, role)
	if err != nil {
		return v, err
	}
	return v, d.checkContainer(s, role, v)
}

func (d *Driver) capability(ctx context.Context, s drivers.Spec) error {
	if s.Security.EgressMode == security.EgressFiltered && d.filteredHash == "" {
		return fmt.Errorf("%w: filtered egress needs a node-admin service-origin policy", api.ErrForbidden)
	}
	var info struct {
		OSType                                         string
		MemoryLimit, SwapLimit, PidsLimit, CPUCfsQuota bool
		Runtimes                                       map[string]any
	}
	if err := d.json(ctx, "GET", "/info", nil, &info); err != nil {
		return err
	}
	if info.OSType != "linux" || !info.MemoryLimit || !info.SwapLimit || !info.PidsLimit || !info.CPUCfsQuota {
		return errors.New("Docker Engine lacks required Linux cgroup controls")
	}
	if d.cfg.Runtime != "" && info.Runtimes[d.cfg.Runtime] == nil {
		return fmt.Errorf("Docker runtime %s is unavailable", d.cfg.Runtime)
	}
	if d.cfg.Runtime == "runsc" && s.Security.EgressMode == security.EgressFiltered && info.Runtimes["runc"] == nil {
		return errors.New("Docker requires the runc runtime for the trusted control and egress helpers")
	}
	return nil
}

// HostLimits returns the Linux daemon's resource ceiling. On Docker Desktop
// this is the virtual machine allocation rather than the workstation total.
func (d *Driver) HostLimits(ctx context.Context) (cpuMillis, memoryBytes int64, err error) {
	var info struct {
		NCPU, MemTotal int64
		OSType         string
	}
	if err = d.json(ctx, "GET", "/info", nil, &info); err != nil {
		return 0, 0, err
	}
	if info.OSType != "linux" || info.NCPU < 1 || info.NCPU > 1<<20 || info.MemTotal < 1 {
		return 0, 0, errors.New("Docker Engine did not report valid Linux capacity")
	}
	return info.NCPU * 1000, info.MemTotal, nil
}
