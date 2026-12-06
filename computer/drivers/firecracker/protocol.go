package firecracker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/computer/security"
)

type monitor struct{ client *http.Client }

func newMonitor(dial dialFunc) *monitor {
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return dial(ctx) }, DisableKeepAlives: true, MaxResponseHeaderBytes: 16 << 10}
	return &monitor{&http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}
func (m *monitor) call(ctx context.Context, method, path string, body any, out any) error {
	var b bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&b).Encode(body); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://vmm"+path, &b)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := m.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("Firecracker %s %s: HTTP %d", method, path, res.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(io.LimitReader(res.Body, 8192)).Decode(out)
	}
	return nil
}

type fields = map[string]any
type setting struct {
	path string
	body fields
}

func (m *monitor) configure(ctx context.Context, s security.SandboxSecuritySpec) error {
	routes := []setting{
		{"/machine-config", fields{"vcpu_count": (s.CPUMilli + 999) / 1000, "mem_size_mib": s.MemoryMB}},
		{"/boot-source", fields{"kernel_image_path": "/kernel", "boot_args": "console=ttyS0 reboot=k panic=1 pci=off devtmpfs.mount=0 root=/dev/vda ro init=/usr/local/sbin/lamp-fc-init"}},
	}
	for _, d := range []string{"rootfs", "workspace", "config"} {
		routes = append(routes, setting{"/drives/" + d, fields{"drive_id": d, "path_on_host": "/" + d + ".ext4", "is_root_device": d == "rootfs", "is_read_only": d != "workspace"}})
	}
	routes = append(routes, setting{"/vsock", fields{"guest_cid": 3, "uds_path": "/run/guest.vsock"}}, setting{"/actions", fields{"action_type": "InstanceStart"}})
	for _, route := range routes {
		if err := m.call(ctx, "PUT", route.path, route.body, nil); err != nil {
			return err
		}
	}
	return nil
}
func (m *monitor) state(ctx context.Context) (string, error) {
	var v struct{ State string }
	err := m.call(ctx, "GET", "/", nil, &v)
	return v.State, err
}
func (m *monitor) transition(ctx context.Context, state string) error {
	return m.call(ctx, "PATCH", "/vm", fields{"state": state}, nil)
}
func (m *monitor) snapshot(ctx context.Context) error {
	return m.call(ctx, "PUT", "/snapshot/create", fields{"snapshot_type": "Full", "snapshot_path": "/snap/state", "mem_file_path": "/snap/memory"}, nil)
}
func (m *monitor) load(ctx context.Context) error {
	return m.call(ctx, "PUT", "/snapshot/load", fields{"snapshot_path": "/snap/state", "mem_backend": fields{"backend_type": "File", "backend_path": "/snap/memory"}, "resume_vm": false}, nil)
}

// CONNECT exchanges a single line before switching the stream to guest bytes.
// Read only through the newline so the first guest bytes remain untouched.
func connectGuest(ctx context.Context, dial dialFunc) (net.Conn, error) {
	c, err := dial(ctx)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(5 * time.Second)
	if v, ok := ctx.Deadline(); ok && v.Before(deadline) {
		deadline = v
	}
	if err = c.SetDeadline(deadline); err != nil {
		c.Close()
		return nil, err
	}
	finished := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { c.SetDeadline(time.Now()); close(finished) })
	if _, err = io.WriteString(c, "CONNECT 17381\n"); err == nil {
		var line [32]byte
		for i := range line {
			if _, err = io.ReadFull(c, line[i:i+1]); err != nil {
				break
			}
			if line[i] == '\n' {
				port, ok := strings.CutPrefix(string(line[:i]), "OK ")
				n, e := strconv.ParseUint(port, 10, 32)
				if !ok || e != nil || n == 0 {
					err = errors.New("invalid Firecracker vsock acknowledgement")
				}
				break
			}
			if i == len(line)-1 {
				err = errors.New("oversize Firecracker vsock acknowledgement")
			}
		}
	}
	if !stop() {
		<-finished
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err == nil {
		err = c.SetDeadline(time.Time{})
	}
	if err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}
