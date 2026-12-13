package envelope

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestRecordKeysAuthenticatedContextAndRotation(t *testing.T) {
	ctx := t.Context()
	aad := Context("webhook", "owner", "endpoint")
	k1, k2 := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	ring := func(active string, keys map[string][]byte) *KeyRing {
		t.Helper()
		w, err := NewLocal(active, keys)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	old := ring("v1", map[string][]byte{"v1": k1})
	overlap := ring("v2", map[string][]byte{"v1": k1, "v2": k2})
	revoked := ring("v2", map[string][]byte{"v2": k2})
	wrong := ring("v1", map[string][]byte{"v1": k2})
	secret := []byte("fixture-only-high-entropy-credential")
	seal := func(w KeyWrapper) ([]byte, record) {
		t.Helper()
		raw, err := Seal(ctx, w, aad, secret)
		var r record
		if err != nil || bytes.Contains(raw, secret) || json.Unmarshal(raw[len(prefix):], &r) != nil {
			t.Fatal("invalid ciphertext", err)
		}
		return raw, r
	}
	raw, a := seal(old)
	_, b := seal(old)
	fresh, c := seal(overlap)
	left, e1 := old.Unwrap(ctx, a.KeyID, a.Wrapped, aad)
	right, e2 := old.Unwrap(ctx, b.KeyID, b.Wrapped, aad)
	if e1 != nil || e2 != nil || len(left) != 32 || len(right) != 32 || bytes.Equal(left, right) || a.KeyID != "v1" || c.KeyID != "v2" {
		t.Fatal("expected independent AES-256 DEKs under the active KEK")
	}
	for _, v := range []struct {
		w    KeyWrapper
		data []byte
	}{{overlap, raw}, {overlap, fresh}, {revoked, fresh}} {
		if got, err := Open(ctx, v.w, aad, v.data); err != nil || !bytes.Equal(got, secret) {
			t.Fatal("valid ciphertext rejected", err)
		}
	}
	reject := func(w KeyWrapper, context, data []byte) {
		t.Helper()
		if got, err := Open(ctx, w, context, data); err == nil || got != nil {
			t.Fatal("unexpected plaintext release")
		}
	}
	reject(revoked, aad, raw)
	reject(wrong, aad, raw)
	reject(old, Context("webhook", "another-owner", "endpoint"), raw)
	reject(old, aad, secret)
	reject(old, aad, raw[:len(raw)-1])
	a.Ciphertext[1] ^= 0xff
	modified, _ := json.Marshal(a)
	reject(old, aad, append([]byte(prefix), modified...))
	a.Ciphertext = b.Ciphertext
	modified, _ = json.Marshal(a)
	reject(old, aad, append([]byte(prefix), modified...))
}

func TestNoDefaultKEKAndCanceledOperations(t *testing.T) {
	for _, config := range []string{"", "{", `{"active":"unknown","keys":{}}`, `{"active":"key","keys":{"key":"YQ=="}}`} {
		t.Setenv("LAMP_ENVELOPE_KEYS", config)
		if _, err := FromEnvironment(); !errors.Is(err, ErrKey) {
			t.Fatal("missing or invalid key accepted")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Seal(ctx, nil, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := Open(ctx, nil, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestPayloadCipherIsBoundedAndSeparatedFromCredentials(t *testing.T) {
	ring, err := NewLocal("test", map[string][]byte{"test": bytes.Repeat([]byte{1}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	c := PayloadCipher{Keys: ring}
	ctx, aad := t.Context(), Context("run", "step")
	for _, size := range []int{64, maxPayload} {
		data := bytes.Repeat([]byte{42}, size)
		encoded, err := c.Seal(ctx, aad, data)
		if err != nil || bytes.Contains(encoded, data) {
			t.Fatal("payload sealing failed", err)
		}
		got, err := c.Open(ctx, aad, encoded)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatal("payload could not be restored", err)
		}
		if plain, err := Open(ctx, ring, aad, encoded); err == nil || len(plain) != 0 {
			t.Fatal("credential reader accepted a payload")
		}
		if _, err := c.Open(ctx, Context("other", "step"), encoded); err == nil {
			t.Fatal("payload crossed a scope")
		}
	}
	if _, err := c.Seal(ctx, aad, make([]byte, maxPayload+1)); !errors.Is(err, ErrInvalid) {
		t.Fatal("oversized state accepted", err)
	}
	if _, err := Seal(ctx, ring, aad, make([]byte, maxSecret+1)); !errors.Is(err, ErrInvalid) {
		t.Fatal("credential limit changed", err)
	}
}
