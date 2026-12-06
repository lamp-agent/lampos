//go:build linux

package firecracker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/security/egress"
	"golang.org/x/sys/unix"
)

// Each ancestor is part of the host's trust boundary, including the jailer,
// kernel, root image, and the directory holding control sockets and secrets.
func trustedPath(path string, directory bool) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return errors.New("absolute canonical Firecracker path required")
	}
	for p := path; ; p = filepath.Dir(p) {
		var st unix.Stat_t
		if err := unix.Lstat(p, &st); err != nil {
			return err
		}
		want := uint32(unix.S_IFDIR)
		if p == path && !directory {
			want = unix.S_IFREG
		}
		if st.Uid != 0 || st.Mode&unix.S_IFMT != want || st.Mode&022 != 0 {
			return fmt.Errorf("insecure Firecracker path %s", p)
		}
		if p == "/" {
			break
		}
	}
	return nil
}
func New(c Config) (*Driver, error) {
	if len(c.AllowedOrigins) > 0 {
		if err := egress.ValidateOrigins(c.AllowedOrigins); err != nil {
			return nil, fmt.Errorf("%w: %v", api.ErrInvalid, err)
		}
		c.AllowedOrigins = slices.Clone(c.AllowedOrigins)
	}
	if os.Geteuid() != 0 {
		return nil, errors.New("Firecracker jailer requires root")
	}
	if c.UIDBase == 0 {
		c.UIDBase = 200000
	}
	if c.UIDCount == 0 {
		c.UIDCount = 65536
	}
	if c.UIDBase < 65536 || c.UIDCount < 1 || c.UIDCount > 65536 || c.UIDBase > 2000000000-c.UIDCount || len(c.GuestKey) < 32 || filepath.Base(c.Binary) != "firecracker" {
		return nil, api.ErrInvalid
	}
	for _, p := range []string{c.Binary, c.Jailer, c.Kernel, c.RootFS, "/usr/sbin/mke2fs"} {
		if err := trustedPath(p, false); err != nil {
			return nil, err
		}
	}
	for _, p := range []string{c.Binary, c.Jailer, "/usr/sbin/mke2fs"} {
		if err := unix.Access(p, unix.X_OK); err != nil {
			return nil, err
		}
	}
	if err := trustedPath(c.JailDir, true); err != nil {
		return nil, err
	}
	st, err := os.Stat(c.JailDir)
	if err != nil || st.Mode().Perm() != 0700 {
		return nil, errors.New("Firecracker jail base requires mode 0700")
	}
	socketName := "guest.vsock"
	if len(c.AllowedOrigins) != 0 {
		socketName = egressSocket
	}
	if len(filepath.Join(c.JailDir, "firecracker", strings.Repeat("a", 32), "root", "run", socketName)) >= 108 {
		return nil, errors.New("Firecracker jail base too long for Unix sockets")
	}
	kvm, err := unix.Open("/dev/kvm", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open KVM: %w", err)
	}
	version, err := unix.IoctlRetInt(kvm, 0xae00)
	if err == nil && version == 12 {
		var vm int
		vm, err = unix.IoctlRetInt(kvm, 0xae01)
		if err == nil {
			unix.Close(vm)
		}
	}
	unix.Close(kvm)
	if err != nil || version != 12 {
		return nil, fmt.Errorf("KVM API 12 required (received %d, %v)", version, err)
	}
	var fs unix.Statfs_t
	if err = unix.Statfs("/sys/fs/cgroup", &fs); err != nil || fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return nil, errors.New("Firecracker requires cgroup v2")
	}
	controllers, err := os.ReadFile("/sys/fs/cgroup/cgroup.controllers")
	if err != nil {
		return nil, err
	}
	for _, v := range []string{"cpu", "memory", "pids"} {
		if !slices.Contains(strings.Fields(string(controllers)), v) {
			return nil, fmt.Errorf("missing cgroup %s controller", v)
		}
	}
	for _, p := range []string{"meta", "uids"} {
		if err = os.MkdirAll(filepath.Join(c.JailDir, p), 0700); err != nil {
			return nil, err
		}
	}
	c.GuestKey = slices.Clone(c.GuestKey)
	sum := sha256.Sum256([]byte(c.JailDir))
	return &Driver{cfg: c, parent: "lamp-fc-" + hex.EncodeToString(sum[:6]), originDigest: egress.OriginDigest(c.AllowedOrigins)}, nil
}

type instance struct {
	Spec         drivers.Spec
	UID          int
	Phase        string
	EgressPolicy string `json:",omitempty"`
}
type location struct{ id, meta, jail, root, cgroup string }

func (d *Driver) loc(s drivers.Spec) location {
	id := s.InstanceID()[:32]
	p := filepath.Join(d.cfg.JailDir, "firecracker", id)
	return location{id, filepath.Join(d.cfg.JailDir, "meta", id), p, filepath.Join(p, "root"), filepath.Join("/sys/fs/cgroup", d.parent, id)}
}

// Separate open file descriptions serialize duplicate compute processes too.
// Bounded stripes leave no lock file per retired tenant or generation.
func (d *Driver) lock(ctx context.Context, s drivers.Spec) (func(), error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	v, _ := strconv.ParseUint(s.InstanceID()[:8], 16, 32)
	f, err := os.OpenFile(filepath.Join(d.cfg.JailDir, "meta", fmt.Sprintf(".lock-%03d", v%127)), os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	for {
		if err = ctx.Err(); err != nil {
			f.Close()
			return nil, err
		}
		err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return func() { f.Close() }, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			f.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}
func store(l location, m instance) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(l.meta, "state-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(l.meta, "state.json")); err != nil {
		return err
	}
	return syncPath(l.meta)
}
func syncPath(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return err
	}
	switch st.Mode & unix.S_IFMT {
	case unix.S_IFDIR:
	case unix.S_IFREG:
		if st.Nlink != 1 {
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	return unix.Fsync(fd)
}
func (d *Driver) record(s drivers.Spec) (instance, error) {
	var m instance
	if err := s.Validate(); err != nil {
		return m, err
	}
	l := d.loc(s)
	b, err := os.ReadFile(filepath.Join(l.meta, "state.json"))
	if err != nil {
		return m, err
	}
	if json.Unmarshal(b, &m) != nil || m.Spec.InstanceID() != s.InstanceID() || m.Spec.Security != s.Security || m.UID < d.cfg.UIDBase || m.UID >= d.cfg.UIDBase+d.cfg.UIDCount {
		return m, api.ErrConflict
	}
	if s.Fence < m.Spec.Fence {
		return m, api.ErrConflict
	}
	if s.Fence > m.Spec.Fence {
		m.Spec.Fence = s.Fence
		err = store(l, m)
	}
	return m, err
}
func (d *Driver) reserve(s drivers.Spec) (int, error) {
	v, _ := strconv.ParseUint(s.InstanceID()[:8], 16, 32)
	for i := 0; i < d.cfg.UIDCount; i++ {
		uid := d.cfg.UIDBase + (int(v%uint64(d.cfg.UIDCount))+i)%d.cfg.UIDCount
		p := filepath.Join(d.cfg.JailDir, "uids", strconv.Itoa(uid))
		// symlink creation is an atomic create-if-absent with a complete owner marker.
		err := os.Symlink(s.InstanceID(), p)
		if err == nil {
			return uid, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return 0, err
		}
		if id, e := os.Readlink(p); e == nil && id == s.InstanceID() {
			return uid, nil
		}
	}
	return 0, errors.New("Firecracker UID allocation exhausted")
}
func (d *Driver) release(m instance) error {
	p := filepath.Join(d.cfg.JailDir, "uids", strconv.Itoa(m.UID))
	id, err := os.Readlink(p)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if id != m.Spec.InstanceID() {
		return api.ErrConflict
	}
	return os.Remove(p)
}
func unixDial(path string, uid int) dialFunc {
	return func(ctx context.Context) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
		if err != nil {
			return nil, err
		}
		raw, err := c.(*net.UnixConn).SyscallConn()
		var cred *unix.Ucred
		var peerErr error
		if err == nil {
			err = raw.Control(func(fd uintptr) { cred, peerErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) })
		}
		if err != nil || peerErr != nil || cred == nil || int(cred.Uid) != uid {
			c.Close()
			return nil, api.ErrForbidden
		}
		return c, nil
	}
}
func (l location) monitor(uid int) *monitor {
	return newMonitor(unixDial(filepath.Join(l.root, "run", "api.sock"), uid))
}
func (l location) guest(uid int) dialFunc {
	return func(ctx context.Context) (net.Conn, error) {
		return connectGuest(ctx, unixDial(filepath.Join(l.root, "run", "guest.vsock"), uid))
	}
}
func wait(ctx context.Context, test func() error) error {
	var last error
	for {
		if last = test(); last == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), last)
		case <-time.After(50 * time.Millisecond):
		}
	}
}
func copyFile(ctx context.Context, src, dst string) error {
	r, err := os.Open(src)
	if err != nil {
		return err
	}
	defer r.Close()
	w, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0444)
	if err != nil {
		return err
	}
	_, err = io.Copy(w, contextReader{ctx, r})
	return errors.Join(err, w.Close())
}
