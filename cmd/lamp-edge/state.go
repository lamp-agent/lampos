package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const credentialFile = "pairing.json"

type pairing struct {
	Gateway    string          `json:"gateway"`
	DeviceID   string          `json:"device_id"`
	TenantID   string          `json:"tenant_id"`
	UserID     string          `json:"user_id"`
	Seed       []byte          `json:"seed"`
	ServerJWKS json.RawMessage `json:"server_jwks"`
}

func stateDirectory() (string, error) {
	home, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, "lamp-edge"), nil
}

func prepareDirectory(dir string) error {
	if !filepath.IsAbs(dir) {
		return errors.New("credential directory must be absolute")
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return err
	}
	if err := makePrivateDir(dir); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("credential directory must be a real directory")
	}
	return validatePrivate(dir, true)
}

func readPrivate(dir, name string, dest any) error {
	_, err := readPrivateIdentity(dir, name, dest)
	return err
}

// Validate and identify the actual descriptor before decoding private bytes.
// The workspace retains this identity if the file is moved later.
func readPrivateIdentity(dir, name string, dest any) (os.FileInfo, error) {
	f, err := openPrivateReader(filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if err = verifyPrivateDescriptor(f, info); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil {
		return nil, err
	}
	if len(data) > 65536 || json.Unmarshal(data, dest) != nil {
		return nil, errors.New("invalid local edge state")
	}
	return info, nil
}

// A completed credential becomes visible at once. Concurrent logins and mount
// registrations can never replace the winning file or publish partial keys.
func savePrivate(dir, name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var suffix [16]byte
	if _, err = rand.Read(suffix[:]); err != nil {
		return err
	}
	tempName := ".saving-" + hex.EncodeToString(suffix[:])
	if name == credentialFile {
		tempName = credentialFile + ".new"
	}
	tmp := filepath.Join(dir, tempName)
	f, err := makePrivateFile(tmp)
	if name == credentialFile && errors.Is(err, os.ErrExist) {
		return errors.New("incomplete local pairing; run lamp-edge logout before pairing again")
	}
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = validatePrivate(tmp, false); err != nil {
		return err
	}
	return publishPrivateFile(dir, tmp, filepath.Join(dir, name))
}

func (p pairing) valid() bool {
	return p.DeviceID != "" && p.TenantID != "" && p.UserID != "" && len(p.Seed) == ed25519.SeedSize && len(p.ServerJWKS) > 0
}

// Keep a stable lock inode so every process fences against the same profile.
// Process death and a normal close both release the OS lock.
func lockState(dir string) (*os.File, error) {
	if err := prepareDirectory(dir); err != nil {
		return nil, err
	}
	const name = "profile.lock"
	path := filepath.Join(dir, name)
	if err := validatePrivate(path, false); errors.Is(err, os.ErrNotExist) {
		if err = savePrivate(dir, name, 0); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if err := validatePrivate(path, false); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	if err = lockProfileFile(f); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

var errProfileBusy = errors.New("another lamp-edge command is active; stop foreground up with Ctrl+C or wait for login to finish")

func logout(dir string, out io.Writer) error {
	guard, err := lockState(dir)
	if err != nil {
		return err
	}
	defer guard.Close()
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, name := range []string{credentialFile + ".new", credentialFile} {
		if err = validatePrivate(filepath.Join(dir, name), false); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		if err = root.Remove(name); err != nil {
			return err
		}
	}
	fmt.Fprintln(out, "Local device credential and pinned signing keys cleared. Manage remote revocation in Local devices. Run lamp-edge login to pair again.")
	return nil
}

func mountRecord(device, alias string) string {
	id := sha256.Sum256([]byte(device + "\n" + alias))
	return fmt.Sprintf("mount-%x.json", id[:])
}
func bindPath(dir, device, alias, root string) error {
	name := mountRecord(device, alias)
	if err := savePrivate(dir, name, root); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrExist) {
		return err
	}
	var existing string
	if err := readPrivate(dir, name, &existing); err != nil {
		return err
	}
	if existing != root {
		return errors.New("this alias already identifies a different directory; choose a new alias")
	}
	return nil
}
