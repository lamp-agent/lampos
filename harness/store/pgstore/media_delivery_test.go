package pgstore

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestPostgresDownloadMediaReceipt(t *testing.T) {
	db, reader := isolatedDispatchPools(t)
	ctx := t.Context()
	owner := api.Scope{TenantID: "delivery", UserID: contracts.NewID()}
	other := api.Scope{TenantID: "other", UserID: owner.UserID}
	_, room, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	blobs, err := artifacts.NewDirectoryBlobs(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	writer, err := artifacts.NewPersistent(blobs, db)
	if err != nil {
		t.Fatal(err)
	}
	store, err := artifacts.NewPersistent(blobs, reader)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("image"), api.MaxDownloadPart/5+2)
	file, err := writer.Put(ctx, owner, room.ID, "image/png", data)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.DownloadPart(ctx, owner, room.ID, file.ID, 0); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatal("unregistered screenshot got a download", err)
	}
	generation := artifacts.Generation{OperationHash: strings.Repeat("a", 64), RequestHash: strings.Repeat("b", 64)}
	if _, err := writer.Put(artifacts.WithGeneration(ctx, generation), owner, room.ID, "image/png", data); err != nil {
		t.Fatal(err)
	}
	if ok, err := reader.HasMediaReceipt(ctx, other, room.ID, file.ID); err == nil || ok {
		t.Fatal("foreign metadata read", err)
	}
	if _, raw, err := store.DownloadPart(ctx, other, room.ID, file.ID, 0); err == nil || len(raw) != 0 {
		t.Fatal("foreign media read", err)
	}
	ref, raw, err := store.DownloadPart(ctx, owner, room.ID, file.ID, api.MaxDownloadPart)
	if err != nil || ref != file || !bytes.Equal(raw, data[api.MaxDownloadPart:]) {
		t.Fatal("generated delivery mismatch", len(raw), err)
	}
}
