//go:build linux

package firecracker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

func ext4(ctx context.Context, dst, source string, mib int) error {
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = f.Truncate(int64(mib) << 20)
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "/usr/sbin/mke2fs", "-q", "-F", "-t", "ext4", "-m", "0", "-E", "lazy_itable_init=0,lazy_journal_init=0", "-d", source, dst)
	cmd.Env = []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin", "LC_ALL=C"}
	if err = cmd.Run(); err != nil {
		return fmt.Errorf("format private guest volume: %w", err)
	}
	return nil
}
func (d *Driver) prepare(ctx context.Context, l location, m instance, restore io.Reader) error {
	stage, err := os.MkdirTemp(l.meta, "build-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	for _, dir := range []string{l.root, filepath.Join(l.root, "run"), filepath.Join(l.root, "snap"), filepath.Join(stage, "data"), filepath.Join(stage, "config")} {
		if err = os.MkdirAll(dir, 0700); err != nil {
			return err
		}
	}
	for _, v := range []string{"run", "snap"} {
		if err = os.Chown(filepath.Join(l.root, v), m.UID, m.UID); err != nil {
			return err
		}
	}
	for _, v := range []struct{ src, name string }{{d.cfg.Kernel, "kernel"}, {d.cfg.RootFS, "rootfs.ext4"}} {
		dst := filepath.Join(l.root, v.name)
		// A root-owned, read-only-to-the-VMM hard link avoids copying shared bases.
		fi, err := os.Stat(v.src)
		if err != nil {
			return err
		}
		if fi.Mode().Perm()&4 != 0 && os.Link(v.src, dst) == nil {
			continue
		}
		if err = copyFile(ctx, v.src, dst); err != nil {
			return err
		}
	}
	data := filepath.Join(stage, "data")
	sec := m.Spec.Security
	if restore != nil {
		if err = snapshot.Unpack(ctx, restore, data, snapshot.Limits{MaxBytes: min(int64(sec.DiskQuotaMB)<<20, 5<<30)}); err != nil {
			return err
		}
		items, err := os.ReadDir(data)
		if err != nil {
			return err
		}
		if len(items) != 2 || items[0].Name() != ".lamp-state" || !items[0].IsDir() || items[1].Name() != "workspace" || !items[1].IsDir() {
			return api.ErrInvalid
		}
		if err = verifyBinding(filepath.Join(data, ".lamp-state", "instance"), m.Spec.DiskID()); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%w: missing workspace owner binding", api.ErrForbidden)
			}
			return err
		}
		if err = verifyPolicy(filepath.Join(data, ".lamp-state", "egress-policy"), m.EgressPolicy); err != nil {
			return err
		}
	}
	for _, entry := range []struct {
		name string
		uid  int
	}{{"workspace", 1000}, {".lamp-state", 0}} {
		root := filepath.Join(data, entry.name)
		if err = os.MkdirAll(root, 0700); err != nil {
			return err
		}
		if err = os.Chmod(root, 0700); err != nil {
			return err
		}
		err = filepath.WalkDir(root, func(p string, f fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if err = ctx.Err(); err != nil {
				return err
			}
			uid := entry.uid
			rel, err := filepath.Rel(data, p)
			if err != nil {
				return err
			}
			if snapshot.PrivateGuestPath(filepath.ToSlash(rel)) {
				uid = 0
				info, err := f.Info()
				if err != nil {
					return err
				}
				if err = os.Chmod(p, info.Mode().Perm()&0700); err != nil {
					return err
				}
			}
			return os.Chown(p, uid, uid)
		})
		if err != nil {
			return err
		}
	}
	if err = os.WriteFile(filepath.Join(data, ".lamp-state", "egress-policy"), []byte(m.EgressPolicy), 0600); err != nil {
		return err
	}
	token, err := drivers.GuestToken(d.cfg.GuestKey, m.Spec)
	if err != nil {
		return err
	}
	for k, v := range map[string]string{"instance": m.Spec.InstanceID(), "disk_id": m.Spec.DiskID(), "token": token, "max_pids": strconv.Itoa(sec.PIDsMax), "workspace_quota_mb": strconv.Itoa(sec.DiskQuotaMB), "egress_mode": sec.EgressMode} {
		if err = os.WriteFile(filepath.Join(stage, "config", k), []byte(v), 0400); err != nil {
			return err
		}
	}
	if sec.EgressMode == security.EgressFiltered {
		proxy, err := d.newProxy(l, m, true)
		if err != nil {
			return err
		}
		defer proxy.Close()
		if err := os.WriteFile(filepath.Join(stage, "config", "egress_trust.pem"), proxy.TrustPEM(), 0400); err != nil {
			return err
		}
	}
	for _, drive := range []struct {
		name, dir string
		size      int
	}{{"config", "config", 4}, {"workspace", "data", sec.DiskQuotaMB}} {
		p := filepath.Join(l.root, drive.name+".ext4")
		if err = ext4(ctx, p, filepath.Join(stage, drive.dir), drive.size); err != nil {
			return err
		}
		if drive.name == "workspace" {
			err = os.Chown(p, m.UID, m.UID)
		} else {
			err = os.Chmod(p, 0444)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// The archive codec has already rejected links. Bound each read before
// comparing the stable logical disk and outbound policy of this generation.
func verifyBinding(path, want string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != int64(len(want)) {
		return api.ErrForbidden
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if string(data) != want {
		return api.ErrForbidden
	}
	return nil
}

func verifyPolicy(path, policy string) error {
	err := verifyBinding(path, policy)
	if errors.Is(err, os.ErrNotExist) {
		if policy == security.EgressNone {
			return nil // pre-policy archives were offline only
		}
		return fmt.Errorf("%w: missing egress policy", api.ErrForbidden)
	}
	return err
}

func cgroupLimits(m instance) map[string]string {
	s := m.Spec.Security
	return map[string]string{"memory.swap.max": "0", "cpu.max": fmt.Sprintf("%d 100000", s.CPUMilli*100), "memory.max": strconv.FormatInt((int64(s.MemoryMB)+128)<<20, 10), "pids.max": strconv.Itoa(max(32, (s.CPUMilli+999)/1000+24))}
}
func (d *Driver) launch(ctx context.Context, l location, m instance) error {
	// The jailer requires a pristine runtime tree for mknod and the VMM
	// executable. The caller has stopped and reaped the previous VMM first.
	for _, v := range []string{"dev", "run", "firecracker", "firecracker.pid"} {
		if err := os.RemoveAll(filepath.Join(l.root, v)); err != nil {
			return err
		}
	}
	run := filepath.Join(l.root, "run")
	if err := os.Mkdir(run, 0700); err != nil {
		return err
	}
	if err := os.Chown(run, m.UID, m.UID); err != nil {
		return err
	}
	args := []string{"--id", l.id, "--exec-file", d.cfg.Binary, "--uid", strconv.Itoa(m.UID), "--gid", strconv.Itoa(m.UID), "--chroot-base-dir", d.cfg.JailDir, "--cgroup-version", "2", "--parent-cgroup", d.parent}
	for key, val := range cgroupLimits(m) {
		args = append(args, "--cgroup", key+"="+val)
	}
	args = append(args, "--", "--api-sock", "/run/api.sock")
	cmd := exec.Command(d.cfg.Jailer, args...)
	cmd.Env = []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin", "LC_ALL=C"}
	// Never persist a guest console or inject service credentials into the VMM.
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan struct{})
	var exitErr error
	go func() { exitErr = cmd.Wait(); close(done) }()
	ready, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		if _, err := l.monitor(m.UID).state(ready); err == nil {
			// Unsupported older kernels cannot reliably reap this jail and
			// all its threads. Reject before the first guest instruction.
			if _, err := os.Stat(filepath.Join(l.cgroup, "cgroup.kill")); err != nil {
				cmd.Process.Kill()
				<-done
				return fmt.Errorf("missing cgroup.kill: %w", err)
			}
			// After the jailer has created its devices, only run/ and snap/
			// need writable names. The VMM can modify its workspace device
			// contents but cannot rename boot drives or the control roots.
			if err := os.Chown(l.root, 0, 0); err != nil {
				cmd.Process.Kill()
				<-done
				return err
			}
			if err := os.Chmod(l.root, 0511); err != nil {
				cmd.Process.Kill()
				<-done
				return err
			}
			for k, v := range cgroupLimits(m) {
				b, e := os.ReadFile(filepath.Join(l.cgroup, k))
				if e != nil || strings.TrimSpace(string(b)) != v {
					cmd.Process.Kill()
					<-done
					return fmt.Errorf("unverified Firecracker cgroup %s", k)
				}
			}
			return nil
		}
		select {
		case <-done:
			return fmt.Errorf("jailer stopped before API readiness: %v", exitErr)
		case <-ready.Done():
			cmd.Process.Kill()
			<-done
			return ready.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}
func stop(ctx context.Context, l location) error {
	err := os.WriteFile(filepath.Join(l.cgroup, "cgroup.kill"), []byte("1"), 0200)
	if errors.Is(err, os.ErrNotExist) {
		if _, e := os.Stat(l.cgroup); e == nil {
			return errors.New("cgroup.kill unavailable")
		}
		return nil
	}
	if err != nil {
		return err
	}
	err = wait(ctx, func() error {
		b, err := os.ReadFile(filepath.Join(l.cgroup, "cgroup.events"))
		if err != nil {
			return err
		}
		if !strings.Contains(string(b), "populated 0\n") {
			return errors.New("VMM cgroup still populated")
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err = os.Remove(l.cgroup); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
