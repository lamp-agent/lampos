package node

import (
	"context"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/scheduler"
)

func (a *Agent) EnsureSkillBundle(ctx context.Context, s drivers.Spec, digest string) error {
	if !skillbundle.ValidDigest(digest) {
		return api.ErrInvalid
	}
	c, err := a.Guest(ctx, s)
	if err != nil {
		return err
	}
	defer c.Close()
	ready, err := c.SkillBundleReady(ctx, digest)
	if err != nil || ready {
		return err
	}
	if a.bundles == nil {
		return errors.New("node skill bundle source unavailable")
	}
	reader, err := a.bundles.Open(ctx, digest)
	if err != nil {
		return err
	}
	defer reader.Close()
	return c.UploadSkillBundle(ctx, digest, reader)
}
func (a *Agent) EnsureWorkerSkillBundle(ctx context.Context, w scheduler.Worker, digest string) error {
	if a.NodeID() != w.NodeID {
		return api.ErrForbidden
	}
	if !validSegment(w.ID) {
		return api.ErrInvalid
	}
	s, err := a.WorkerSpec(w.ID)
	if err != nil {
		return err
	}
	return a.EnsureSkillBundle(ctx, s, digest)
}
func (r *Remote) EnsureSkillBundle(ctx context.Context, s drivers.Spec, digest string) error {
	if !skillbundle.ValidDigest(digest) {
		return api.ErrInvalid
	}
	return r.call(ctx, s.NodeID, "ensure-skill", request{Spec: &s, BundleDigest: digest}, nil)
}
func (r *Remote) EnsureWorkerSkillBundle(ctx context.Context, w scheduler.Worker, digest string) error {
	if !validSegment(w.ID) || !skillbundle.ValidDigest(digest) {
		return api.ErrInvalid
	}
	return r.call(ctx, w.NodeID, "ensure-worker-skill", request{NodeID: w.NodeID, Worker: w.ID, WorkerSecurity: &r.workerSecurity, BundleDigest: digest}, nil)
}
