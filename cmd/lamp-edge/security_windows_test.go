//go:build windows

package main

import (
	"golang.org/x/sys/windows"
	"path/filepath"
	"testing"
)

func TestNativePrivateCredentialACL(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "device")
	if err := prepareDirectory(dir); err != nil {
		t.Fatal(err)
	}
	if err := savePrivate(dir, "key.json", "test-value"); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := readPrivate(dir, "key.json", &got); err != nil || got != "test-value" {
		t.Fatalf("owner cannot reopen credential: %v", err)
	}
	sid, err := currentSID()
	if err != nil {
		t.Fatal(err)
	}
	sd, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + sid.String() + ")(A;;FR;;;WD)")
	if err != nil {
		t.Fatal(err)
	}
	acl, _, err := sd.DACL()
	if err != nil {
		t.Fatal(err)
	}
	err = windows.SetNamedSecurityInfo(filepath.Join(dir, "key.json"), windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = readPrivate(dir, "key.json", &got); err == nil {
		t.Fatal("accepted an Everyone-readable credential")
	}
}
