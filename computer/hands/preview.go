package hands

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/guestd"
)

type localPreview interface {
	PreviewPorts(context.Context, Resource, int) ([]int, error)
	ProxyLocalPort(context.Context, Resource, int) (io.ReadWriteCloser, error)
}

type clusterPreview interface {
	PreviewPorts(context.Context, api.Scope, int) ([]int, error)
	ProxyLocalPort(context.Context, api.Scope, int) (io.ReadWriteCloser, error)
}

func (d *Docker) ProxyLocalPort(ctx context.Context, r Resource, port int) (io.ReadWriteCloser, error) {
	if !wire.ValidPreviewPort(port) || r.Lane != wire.PersonalLane {
		return nil, api.ErrForbidden
	}
	return d.streamPort(ctx, r, strconv.Itoa(port))
}

func (d *Docker) PreviewPorts(ctx context.Context, r Resource, port int) ([]int, error) {
	if r.Lane != wire.PersonalLane || port != 0 && !wire.ValidPreviewPort(port) {
		return nil, api.ErrForbidden
	}
	i, ok, err := d.inspect(ctx, r)
	if err != nil {
		return nil, err
	}
	if !ok || !i.State.Running || i.State.Paused {
		return nil, ErrUnavailable
	}
	if port != 0 {
		result, err := d.command(ctx, nil, 1024, "exec", i.ID, "python3", "-I", "-c", "import socket,sys; socket.create_connection(('127.0.0.1',int(sys.argv[1])),1).close()", strconv.Itoa(port))
		if err != nil {
			return nil, err
		}
		if result.ExitCode != 0 {
			return []int{}, nil
		}
		return []int{port}, nil
	}
	// The proc table is read in the checked container's network namespace.
	result, err := d.command(ctx, nil, 2<<20, "exec", i.ID, "python3", "-I", "-c", "from pathlib import Path; import sys; [sys.stdout.buffer.write(p.read_bytes()) for p in (Path('/proc/net/tcp'),Path('/proc/net/tcp6')) if p.is_file()]")
	if err != nil {
		return nil, err
	}
	if result.ExitCode != 0 || result.Truncated {
		return nil, ErrUnavailable
	}
	return guestd.ListeningPorts(strings.NewReader(result.Stdout))
}

func (s *Service) listPreviewPorts(w http.ResponseWriter, r *http.Request, id requestIdentity) {
	var q wire.PreviewPortsRequest
	if !decode(w, r, &q) {
		return
	}
	if !wire.ValidSessionID(id.session) || q.Port != 0 && !wire.ValidPreviewPort(q.Port) {
		respond(w, nil, api.ErrInvalid)
		return
	}
	tool := "tool:list_ports"
	if q.Port != 0 {
		tool = "tool:expose_port"
	}
	if !id.allow(w, wire.PreviewScope) || !id.allow(w, tool) {
		return
	}
	ctx, cancel, err := s.deadline(r.Context(), 0)
	if err != nil {
		respond(w, nil, err)
		return
	}
	defer cancel()
	ports, err := s.previewPorts(ctx, id.owner, q.Port)
	respond(w, wire.PreviewPortsResult{SandboxID: wire.OwnerKey(id.owner), Ports: ports}, err)
}

func (s *Service) previewPorts(ctx context.Context, owner api.Scope, port int) ([]int, error) {
	if _, err := s.ref(ctx, owner); err != nil {
		return nil, err
	}
	if s.cfg.Cluster != nil {
		c, ok := s.cfg.Cluster.(clusterPreview)
		if !ok {
			return nil, ErrUnavailable
		}
		return c.PreviewPorts(ctx, owner, port)
	}
	driver, ok := s.driver.(localPreview)
	if !ok {
		return nil, ErrUnavailable
	}
	d, done, err := s.lockDesktop(ctx, owner)
	if err != nil {
		return nil, err
	}
	defer done()
	if err := s.ensure(ctx, d); err != nil {
		return nil, err
	}
	return localResult(ctx, s.local, "preview_ports", func(ctx context.Context) ([]int, error) { return driver.PreviewPorts(ctx, d.ref, port) })
}

func (s *Service) dialPreview(ctx context.Context, owner api.Scope, port int) (io.ReadWriteCloser, error) {
	if !wire.ValidPreviewPort(port) {
		return nil, api.ErrForbidden
	}
	if s.cfg.Cluster != nil {
		c, ok := s.cfg.Cluster.(clusterPreview)
		if !ok {
			return nil, ErrUnavailable
		}
		return c.ProxyLocalPort(ctx, owner, port)
	}
	driver, ok := s.driver.(localPreview)
	if !ok {
		return nil, ErrUnavailable
	}
	d, done, err := s.lockDesktop(ctx, owner)
	if err != nil {
		return nil, err
	}
	defer done()
	if err := s.ensure(ctx, d); err != nil {
		return nil, err
	}
	return s.local.stream(ctx, "proxy_port", func(ctx context.Context) (io.ReadWriteCloser, error) { return driver.ProxyLocalPort(ctx, d.ref, port) })
}

func (s *Service) previewTunnel(w http.ResponseWriter, r *http.Request, id requestIdentity) {
	port, err := strconv.Atoi(r.PathValue("port"))
	if err != nil || !wire.ValidPreviewPort(port) || !wire.ValidSessionID(id.session) || r.PathValue("sandbox") != wire.OwnerKey(id.owner) {
		respond(w, nil, api.ErrForbidden)
		return
	}
	if !id.allowMaintenance(r.Context(), w, wire.PreviewScope) {
		return
	}
	ref, err := s.ref(r.Context(), id.owner)
	if err != nil {
		respond(w, nil, err)
		return
	}
	lease, _, err := s.issue(ref, wire.DesktopRequest{SessionID: id.session, AgentID: id.agent.AgentID, AgentVersion: id.agent.AgentVersion})
	if err != nil {
		respond(w, nil, err)
		return
	}
	defer s.release(ref, lease, id.session)
	raw, err := s.openLeaseStream(r.Context(), id.owner, id.session, lease, id.agent.AgentID, id.agent.AgentVersion, port)
	if err != nil {
		respond(w, nil, err)
		return
	}
	s.serveStream(w, r, id, raw, wire.PreviewScope)
}
