package store

import (
	"bytes"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestTenantBindingUsesExactExternalIdentity(t *testing.T) {
	if bytes.Equal(tenantDigest("fixture"), tenantDigest("Fixture")) || bytes.Equal(tenantDigest("fixture"), tenantDigest("fixture ")) {
		t.Fatal("distinct external tenant identities have the same binding")
	}
	invalid := api.Scope{TenantID: string([]byte{0xff}), UserID: "alice"}
	if !errors.Is(invalid.Validate(), api.ErrInvalid) {
		t.Fatal("invalid UTF-8 was accepted as an external tenant identifier")
	}
}
