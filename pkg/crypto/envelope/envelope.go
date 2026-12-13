// Package envelope binds each stored secret to its purpose and owner using a
// fresh data key. Only the wrapped data key travels with the ciphertext.
package envelope

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"regexp"
)

var (
	ErrKey     = errors.New("envelope key unavailable")
	ErrInvalid = errors.New("invalid encrypted secret")
	validKeyID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$`)
)

// KeyWrapper implementations must bind both key ID and context to the wrapped key.
// The returned key and the input to Wrap are owned and cleared by this package.
type KeyWrapper interface {
	Wrap(ctx context.Context, dek, aad []byte) (keyID string, wrapped []byte, err error)
	Unwrap(ctx context.Context, keyID string, wrapped, aad []byte) ([]byte, error)
}

// KMS is a minimal adapter boundary. Implementations must use the supplied
// encryption context and restrict decryption to deployment-approved keys.
type KMS interface {
	Encrypt(ctx context.Context, keyID string, plaintext, encryptionContext []byte) ([]byte, error)
	Decrypt(ctx context.Context, keyID string, ciphertext, encryptionContext []byte) ([]byte, error)
}

type KeyRing struct {
	active  string
	allowed map[string]bool
	kms     KMS
}

// ActiveKeyID identifies the wrapping key used by the next Seal operation.
func (r *KeyRing) ActiveKeyID() string { return r.active }

func NewKMS(kms KMS, active string, previous ...string) (*KeyRing, error) {
	if kms == nil || !validKeyID.MatchString(active) {
		return nil, ErrKey
	}
	r := &KeyRing{active: active, allowed: map[string]bool{active: true}, kms: kms}
	for _, id := range previous {
		if !validKeyID.MatchString(id) || r.allowed[id] {
			return nil, ErrKey
		}
		r.allowed[id] = true
	}
	return r, nil
}

func (r *KeyRing) Wrap(ctx context.Context, dek, aad []byte) (string, []byte, error) {
	if r == nil || r.kms == nil {
		return "", nil, ErrKey
	}
	b, err := r.kms.Encrypt(ctx, r.active, dek, append([]byte("lamp/dek/v1/"+r.active+"\x00"), aad...))
	if err != nil {
		return "", nil, ErrKey
	}
	return r.active, b, nil
}

func (r *KeyRing) Unwrap(ctx context.Context, id string, wrapped, aad []byte) ([]byte, error) {
	if r == nil || !r.allowed[id] {
		return nil, ErrKey
	}
	b, err := r.kms.Decrypt(ctx, id, wrapped, append([]byte("lamp/dek/v1/"+id+"\x00"), aad...))
	if err != nil {
		return nil, ErrKey
	}
	return b, nil
}

type local map[string]cipher.AEAD

func NewLocal(active string, keys map[string][]byte) (*KeyRing, error) {
	if len(keys[active]) != 32 {
		return nil, ErrKey
	}
	c := local{}
	var previous []string
	for id, key := range keys {
		a, err := gcm(key)
		if err != nil {
			return nil, ErrKey
		}
		c[id] = a
		if id != active {
			previous = append(previous, id)
		}
	}
	return NewKMS(c, active, previous...)
}

// FromEnvironment has no implicit development key. JSON keys are base64-encoded
// 32-byte values. Load the same ring on every writer and delivery process.
func FromEnvironment() (*KeyRing, error) {
	return ParseLocalKeyRing(os.Getenv("LAMP_ENVELOPE_KEYS"))
}

func ParseLocalKeyRing(raw string) (*KeyRing, error) {
	var config struct {
		Active string            `json:"active"`
		Keys   map[string][]byte `json:"keys"`
	}
	if json.Unmarshal([]byte(raw), &config) != nil {
		return nil, ErrKey
	}
	defer func() {
		for _, key := range config.Keys {
			clear(key)
		}
	}()
	return NewLocal(config.Active, config.Keys)
}

func gcm(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, ErrKey
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrKey
	}
	return cipher.NewGCMWithRandomNonce(block)
}
func (l local) Encrypt(_ context.Context, id string, plain, aad []byte) ([]byte, error) {
	return l[id].Seal(nil, nil, plain, aad), nil
}
func (l local) Decrypt(_ context.Context, id string, b, aad []byte) ([]byte, error) {
	return l[id].Open(nil, nil, b, aad)
}

// The version marker also lets PostgreSQL reject accidental plaintext writes.
const prefix = "lamp:v1:"
const maxSecret = 65536

type record struct {
	KeyID      string `json:"key_id"`
	Wrapped    []byte `json:"wrapped_dek"`
	Ciphertext []byte `json:"ciphertext"`
}

// Context encodes field and owner components without separator ambiguity.
func Context(parts ...string) []byte {
	b, _ := json.Marshal(parts)
	return b
}

func Seal(ctx context.Context, wrapper KeyWrapper, aad, plain []byte) ([]byte, error) {
	return seal(ctx, wrapper, aad, plain, maxSecret)
}

func seal(ctx context.Context, wrapper KeyWrapper, aad, plain []byte, limit int) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if wrapper == nil || len(aad) == 0 || len(plain) == 0 || len(plain) > limit {
		return nil, ErrInvalid
	}
	dek := make([]byte, 32)
	defer clear(dek)
	if _, err := rand.Read(dek); err != nil {
		return nil, ErrKey
	}
	a, err := gcm(dek)
	if err != nil {
		return nil, err
	}
	id, wrapped, err := wrapper.Wrap(ctx, dek, aad)
	if err != nil || !validKeyID.MatchString(id) || len(wrapped) == 0 || len(wrapped) > 16384 {
		return nil, ErrKey
	}
	return encode(record{id, wrapped, a.Seal(nil, nil, plain, aad)})
}

func encode(r record) ([]byte, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return nil, ErrInvalid
	}
	return append([]byte(prefix), b...), nil
}

func decode(ctx context.Context, wrapper KeyWrapper, aad, encoded []byte) (record, error) {
	return decodeBounded(ctx, wrapper, aad, encoded, maxSecret)
}

func decodeBounded(ctx context.Context, wrapper KeyWrapper, aad, encoded []byte, limit int) (record, error) {
	if err := ctx.Err(); err != nil {
		return record{}, err
	}
	var r record
	if wrapper == nil || len(aad) == 0 || len(encoded) <= len(prefix) || len(encoded) > 2*limit || string(encoded[:len(prefix)]) != prefix ||
		json.Unmarshal(encoded[len(prefix):], &r) != nil || !validKeyID.MatchString(r.KeyID) || len(r.Wrapped) == 0 || len(r.Wrapped) > 16384 ||
		len(r.Ciphertext) <= 28 || len(r.Ciphertext) > limit+28 {
		return record{}, ErrInvalid
	}
	return r, nil
}

func Open(ctx context.Context, wrapper KeyWrapper, aad, encoded []byte) ([]byte, error) {
	return open(ctx, wrapper, aad, encoded, maxSecret)
}

func open(ctx context.Context, wrapper KeyWrapper, aad, encoded []byte, limit int) ([]byte, error) {
	r, err := decodeBounded(ctx, wrapper, aad, encoded, limit)
	if err != nil {
		return nil, err
	}
	dek, err := wrapper.Unwrap(ctx, r.KeyID, r.Wrapped, aad)
	defer clear(dek)
	if err != nil {
		return nil, ErrKey
	}
	a, err := gcm(dek)
	if err != nil {
		return nil, ErrKey
	}
	plain, err := a.Open(nil, nil, r.Ciphertext, aad)
	if err != nil {
		return nil, ErrInvalid
	}
	return plain, nil
}
