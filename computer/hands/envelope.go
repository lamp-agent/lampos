package hands

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/admission"
)

// SetEnvelope binds the standalone Docker host to the same policy as a managed
// node. Its ephemeral workers can enforce a hard tmpfs workspace quota.
func (c *DockerConfig) SetEnvelope(raw string) error {
	if c.Envelope != nil {
		return fmt.Errorf("%w: sandbox-envelope specified more than once", api.ErrInvalid)
	}
	if len(raw) > 1<<20 {
		return api.ErrInvalid
	}
	var env *admission.SandboxEnvelope
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&env); err != nil || env == nil || decoder.Decode(new(any)) != io.EOF {
		return api.ErrInvalid
	}
	normalized, err := env.Normalize()
	if err != nil {
		return err
	}
	c.Envelope = &normalized
	return nil
}

func (c *DockerConfig) applyEnvelope() error {
	s := admission.DefaultSandboxEnvelope()
	if c.Envelope != nil {
		if c.DevPersonalVolume {
			return fmt.Errorf("%w: dev-personal-volume conflicts with an explicit sandbox envelope", api.ErrInvalid)
		}
		var err error
		s, err = c.Envelope.Normalize()
		if err != nil {
			return err
		}
	}
	if s.EgressMode != admission.EgressNone {
		return fmt.Errorf("%w: standalone Docker requires egress_mode none; filtered egress needs a managed node", api.ErrInvalid)
	}
	c.Envelope = &s
	return nil
}

func (d *Docker) workspaceOptions() string {
	return fmt.Sprintf("rw,nosuid,nodev,size=%dm,uid=1000,gid=1000,mode=700", d.cfg.Envelope.DiskQuotaMB)
}

func (d *Docker) admitEnvelope(r Resource) error {
	if !d.cfg.DevPersonalVolume && r.Lane == wire.PersonalLane {
		return fmt.Errorf("%w: use a managed node for quota-backed persistent personal workspaces", api.ErrForbidden)
	}
	return nil
}

func (d *Docker) checkEnvelope(info inspect, r Resource) error {
	if err := d.admitEnvelope(r); err != nil {
		return err
	}
	s := d.cfg.Envelope
	h := info.HostConfig
	if h.NetworkMode != "none" || h.Memory != int64(s.MemoryMB)<<20 || h.MemorySwap != h.Memory || h.PidsLimit != int64(s.PIDsMax) || h.NanoCpus != int64(s.CPUMilli)*1e6 || r.Lane != wire.PersonalLane && h.Tmpfs[Workspace] != d.workspaceOptions() {
		return errors.New("standalone Docker envelope verification failed")
	}
	return nil
}
