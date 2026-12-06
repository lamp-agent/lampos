package identity

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// KeySet is one immutable generation. Only the active signer has private
// material. Verification-only instances contain no signing key.
type KeySet struct {
	kid           string
	private       ed25519.PrivateKey
	trusted       map[string]publicKey
	checked, good time.Time
}

type keyRing struct {
	current atomic.Pointer[KeySet]
	mu      sync.Mutex
	source  *keyFiles
}

type keyFiles struct {
	role           string
	signer, public string
	inlineJWKS     []byte
}

const (
	keyPollInterval = time.Second
	maxKeyStaleness = 30 * time.Second
)

var errKeysUnavailable = errors.New("identity key set unavailable")

var rotationObserver atomic.Pointer[func(string, string)]

// SetKeyRotationObserver installs the service's audit hook. The callback sees
// public key identifiers only and must not re-enter identity during reload.
func SetKeyRotationObserver(observer func(previous, next string)) {
	if observer == nil {
		rotationObserver.Store(nil)
		return
	}
	rotationObserver.Store(&observer)
}

func (s *KeySet) generationIDs() string {
	return s.kid + "\x00" + strings.Join(slices.Sorted(maps.Keys(s.trusted)), "\x00")
}

// snapshot polls projected volumes on use, including symlink swaps. Only the
// first operation in a poll interval performs IO. No watcher outlives its caller.
func (r *keyRing) snapshot() (*KeySet, error) {
	if r == nil {
		return nil, errKeysUnavailable
	}
	set := r.current.Load()
	if r.source != nil {
		if time.Since(set.checked) >= keyPollInterval {
			_ = r.refresh(false)
			set = r.current.Load()
		}
		if time.Since(set.good) > maxKeyStaleness {
			return nil, errKeysUnavailable
		}
	}
	return set, nil
}

func (r *keyRing) install(next *KeySet) error {
	old := r.current.Load()
	changed := old.kid != next.kid || len(old.trusted) != len(next.trusted)
	for kid, key := range next.trusted {
		if before, ok := old.trusted[kid]; ok && (before.issuer != key.issuer || !bytes.Equal(before.key, key.key)) {
			return errors.New("rotate identity keys with a new key ID")
		} else if !ok {
			changed = true
		}
	}
	now := time.Now()
	next.checked, next.good = now, now
	r.current.Store(next)
	if observer := rotationObserver.Load(); changed && observer != nil {
		(*observer)(old.generationIDs(), next.generationIDs())
	}
	return nil
}

func (r *keyRing) replace(next *KeySet) error {
	if r.source != nil {
		return errors.New("reload file-backed identities from their configured sources")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.install(next)
}

// Reload atomically replaces an in-memory authority's signer and pinned keys.
func (a *Authority) Reload(kid string, private ed25519.PrivateKey, jwks []byte) error {
	next, err := signingKeys(a.role, kid, private, jwks)
	if err != nil {
		return err
	}
	return a.keys.replace(next)
}

func (v *WorkloadVerifier) Reload(jwks []byte) error {
	next, err := NewWorkloadVerifier(v.authority.role, jwks)
	if err != nil {
		return err
	}
	return v.authority.keys.replace(next.authority.keys.current.Load())
}

func (v *RemotePassportVerifier) Reload(jwks []byte) error {
	next, err := NewRemotePassportVerifier(jwks)
	if err != nil {
		return err
	}
	return v.authority.keys.replace(next.authority.keys.current.Load())
}

func (v *EdgeVerifier) Reload(jwks []byte) error {
	if v.authority.role != "" {
		return errors.New("reload the owning authority")
	}
	next, err := NewEdgeVerifier(jwks)
	if err != nil {
		return err
	}
	return v.authority.keys.replace(next.authority.keys.current.Load())
}

func (a *Authority) ReloadFromFiles() error        { return a.keys.refresh(true) }
func (v *WorkloadVerifier) ReloadFromFiles() error { return v.authority.ReloadFromFiles() }

func (r *keyRing) refresh(force bool) error {
	if r.source == nil {
		return errors.New("identity has no configured key files")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old := r.current.Load()
	if !force && time.Since(old.checked) < keyPollInterval {
		return nil
	}
	next, err := r.source.read(old)
	if err == nil {
		err = r.install(next)
	}
	if err != nil {
		if old.checked.Equal(old.good) {
			slog.Warn("identity key reload failed", "role", r.source.role, "max_staleness", maxKeyStaleness)
		}
		stale := *old
		stale.checked = time.Now()
		r.current.Store(&stale)
	}
	return err
}

func readKeyFile(path string, max int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errKeysUnavailable
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil || int64(len(data)) > max {
		return nil, errKeysUnavailable
	}
	return data, nil
}

func (f *keyFiles) read(previous *KeySet) (*KeySet, error) {
	raw := f.inlineJWKS
	if f.public != "" {
		var err error
		raw, err = readKeyFile(f.public, 1<<20)
		if err != nil {
			return nil, err
		}
	}
	if f.signer == "" {
		if len(previous.private) != 0 {
			return signingKeys(f.role, previous.kid, previous.private, raw)
		}
		keys, err := publicKeys(raw)
		if err != nil {
			return nil, err
		}
		return &KeySet{trusted: keys}, nil
	}
	data, err := readKeyFile(f.signer, 4096)
	if err != nil {
		return nil, err
	}
	defer clear(data)
	var spec struct {
		Kid  string `json:"kid"`
		Seed string `json:"seed"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if dec.Decode(&spec) != nil || dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid service signing key file")
	}
	seed, err := b64.DecodeString(spec.Seed)
	defer clear(seed)
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, errors.New("invalid service signing seed")
	}
	return signingKeys(f.role, spec.Kid, ed25519.NewKeyFromSeed(seed), raw)
}

func loadIdentity(role string, sign bool) (*Authority, error) {
	if !knownAudience(role) || (sign && !knownRole(role)) {
		return nil, errors.New("unknown workload role")
	}
	files := &keyFiles{role: role, public: os.Getenv("LAMP_IDENTITY_JWKS_FILE"), inlineJWKS: []byte(os.Getenv("LAMP_IDENTITY_JWKS"))}
	if files.public != "" && len(files.inlineJWKS) != 0 {
		return nil, errors.New("configure only one identity JWKS source")
	}
	var initial KeySet
	if sign {
		prefix := "LAMP_" + strings.ToUpper(role)
		files.signer = os.Getenv(prefix + "_SIGNING_KEY_FILE")
		seedEnv := os.Getenv(prefix + "_ED25519_SEED")
		kid := os.Getenv(prefix + "_KEY_ID")
		if files.signer != "" {
			if seedEnv != "" || kid != "" {
				return nil, errors.New("configure only one service signing source")
			}
		} else {
			seed, err := b64.DecodeString(seedEnv)
			defer clear(seed)
			if err != nil || len(seed) != ed25519.SeedSize {
				return nil, errors.New("missing or invalid " + prefix + "_ED25519_SEED")
			}
			if kid == "" {
				kid = role
			}
			initial.kid, initial.private = kid, ed25519.NewKeyFromSeed(seed)
		}
	}
	set, err := files.read(&initial)
	if err != nil {
		return nil, err
	}
	set.checked = time.Now()
	set.good = set.checked
	a := newAuthority(role, set)
	if files.public != "" || files.signer != "" {
		a.keys.source = files
	}
	return a, nil
}

// LoadAuthority supports a projected LAMP_<ROLE>_SIGNING_KEY_FILE containing
// {"kid":"...","seed":"<unpadded base64url>"}. Publish the new public key
// before changing the signer, and keep old public keys through credential TTL.
func LoadAuthority(role string) (*Authority, error) { return loadIdentity(role, true) }

func LoadWorkloadVerifier(role string) (*WorkloadVerifier, error) {
	a, err := loadIdentity(role, false)
	if err != nil {
		return nil, err
	}
	return &WorkloadVerifier{a}, nil
}
