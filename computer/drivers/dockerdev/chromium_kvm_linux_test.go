//go:build linux

package dockerdev

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/computer/drivers/firecracker"
)

// Run the same desktop contract against an independently provisioned KVM
// image. This explicitly uses the Ubuntu desktop rootfs, not the worker disk.
func TestFirecrackerChromiumColdRestore(t *testing.T) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	d := testDesktopFirecracker(t, key)
	exerciseChromiumColdRestore(t, d, d, key)
}

func TestChromiumCrossDriverColdRestore(t *testing.T) {
	image := os.Getenv("LAMP_DOCKERDEV_TEST_DESKTOP_IMAGE")
	if image == "" {
		t.Skip("set LAMP_DOCKERDEV_TEST_DESKTOP_IMAGE and LAMP_FC_TEST_DESKTOP_ROOTFS")
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	fc := testDesktopFirecracker(t, key)
	docker, err := New(Config{Image: image, GuestKey: key})
	if err != nil {
		t.Fatal(err)
	}
	t.Run("DockerToFirecracker", func(t *testing.T) { exerciseChromiumColdRestore(t, docker, fc, key) })
	t.Run("FirecrackerToDocker", func(t *testing.T) { exerciseChromiumColdRestore(t, fc, docker, key) })
}

func testDesktopFirecracker(t *testing.T, key []byte) *firecracker.Driver {
	t.Helper()
	image := os.Getenv("LAMP_FC_TEST_DESKTOP_ROOTFS")
	if image == "" {
		t.Skip("set LAMP_FC_TEST_DESKTOP_ROOTFS with the Firecracker fixture paths")
	}
	base := os.Getenv("LAMP_FC_TEST_DIR")
	if !filepath.IsAbs(base) {
		t.Fatal("set LAMP_FC_TEST_DIR")
	}
	dir, err := os.MkdirTemp(base, "gui-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	group := sha256.Sum256([]byte(dir))
	t.Cleanup(func() { os.Remove(filepath.Join("/sys/fs/cgroup", fmt.Sprintf("lamp-fc-%x", group[:6]))) })
	d, err := firecracker.New(firecracker.Config{Binary: os.Getenv("LAMP_FC_BINARY"), Jailer: os.Getenv("LAMP_FC_JAILER"), Kernel: os.Getenv("LAMP_FC_KERNEL"), RootFS: image, JailDir: dir, GuestKey: key})
	if err != nil {
		t.Fatal(err)
	}
	return d
}
