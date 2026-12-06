package guestd

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func (c *Client) ProxyLocalPort(ctx context.Context, port int) (io.ReadWriteCloser, error) {
	if !wire.ValidPreviewPort(port) {
		return nil, api.ErrForbidden
	}
	return c.stream(ctx, "/v1/preview/stream?port="+strconv.Itoa(port))
}

func (c *Client) PreviewPorts(ctx context.Context, port int) ([]int, error) {
	if port != 0 && !wire.ValidPreviewPort(port) {
		return nil, api.ErrForbidden
	}
	var ports []int
	err := c.json(ctx, "GET", "/v1/preview/ports?port="+strconv.Itoa(port), nil, &ports)
	return ports, err
}

// ListeningPorts reads Linux kernel socket tables from inside the guest's
// network namespace. Keep only listeners reachable over IPv4 loopback.
func ListeningPorts(tables io.Reader) ([]int, error) {
	seen := map[int]bool{}
	scan := bufio.NewScanner(tables)
	for scan.Scan() {
		f := strings.Fields(scan.Text())
		if len(f) < 4 || f[3] != "0A" {
			continue
		}
		addr, hexPort, ok := strings.Cut(f[1], ":")
		if !ok || (addr != "0100007F" && addr != "00000000" && addr != "00000000000000000000000000000000") {
			continue
		}
		n, err := strconv.ParseUint(hexPort, 16, 16)
		if err == nil && wire.ValidPreviewPort(int(n)) {
			seen[int(n)] = true
		}
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	ports := make([]int, 0, len(seen))
	for p := range seen {
		ports = append(ports, p)
	}
	slices.Sort(ports)
	if len(ports) > 256 {
		ports = ports[:256]
	}
	return ports, nil
}

func (s *Server) preview(w http.ResponseWriter, r *http.Request) {
	port, err := strconv.Atoi(r.URL.Query().Get("port"))
	discover := r.Method == "GET"
	local, _ := r.Context().Value(http.LocalAddrContextKey).(*net.TCPAddr)
	browserPort := 0
	if endpoint, err := url.Parse(s.cfg.BrowserURL); err == nil {
		browserPort, _ = strconv.Atoi(endpoint.Port())
	}
	isControlPort := func(p int) bool {
		return p == browserPort || local != nil && p == local.Port
	}
	if err != nil || (!discover || port != 0) && (!wire.ValidPreviewPort(port) || isControlPort(port)) {
		writeError(w, api.ErrForbidden)
		return
	}
	if !discover {
		s.loopbackStream(w, r, strconv.Itoa(port), nil)
		return
	}
	if port != 0 {
		d := net.Dialer{Timeout: time.Second}
		c, err := d.DialContext(r.Context(), "tcp4", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			writeJSON(w, []int{})
			return
		}
		c.Close()
		writeJSON(w, []int{port})
		return
	}
	v4, err := os.Open("/proc/net/tcp")
	if err != nil {
		writeError(w, err)
		return
	}
	defer v4.Close()
	var all io.Reader = v4
	v6, err := os.Open("/proc/net/tcp6")
	if err == nil {
		defer v6.Close()
		all = io.MultiReader(v4, v6)
	} else if !errors.Is(err, os.ErrNotExist) {
		writeError(w, err)
		return
	}
	ports, err := ListeningPorts(all)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, slices.DeleteFunc(ports, isControlPort))
}
