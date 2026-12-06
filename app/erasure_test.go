package app

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
)

func TestViewErasureFencesLateHydrationAndCascades(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()
	j, err := openJournal(ctx, "", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	owner := api.Scope{TenantID: rand.Text(), UserID: rand.Text()}
	digest := ownerkeys.Digest(owner)
	key := scopeKey(owner.TenantID, owner.UserID, "session")
	room := scopeKey(owner.TenantID, owner.UserID, "room", "app", "actor", "USER")
	foreign := scopeKey(rand.Text(), owner.UserID, "session")
	defer j.pg.ExecContext(ctx, "DELETE FROM lamp_app.erased_owners WHERE owner_hash=$1", digest)
	defer j.pg.ExecContext(ctx, "DELETE FROM lamp_app.views WHERE scope_key IN ($1,$2,$3)", key, room, foreign)
	write := func(key string) error {
		_, err := j.update(ctx, key, func(*checkpoint) ([]UIEvent, bool, error) {
			return []UIEvent{uiEvent("session", "run", "ui.text.delta", textSegment{Text: "test"})}, true, nil
		})
		return err
	}
	for _, k := range []string{key, room, foreign} {
		if err := write(k); err != nil {
			t.Fatal(err)
		}
		if _, err := j.pg.ExecContext(ctx, "INSERT INTO lamp_app.snapshots VALUES ($1,1,'[]')", k); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := j.pg.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var absent bool
	if err := tx.QueryRowContext(ctx, "SELECT lamp_app.erase_owner($1)", digest).Scan(&absent); err != nil || !absent {
		t.Fatal("erase views", err)
	}
	// An asynchronous slot completion may have begun before erasure committed.
	done := make(chan error, 1)
	go func() { done <- write(room) }()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err == nil || ctx.Err() != nil {
		t.Fatal("late hydration escaped the owner fence", err)
	}
	if err := j.pg.QueryRowContext(ctx, "SELECT lamp_app.erase_owner($1)", digest).Scan(&absent); err != nil || !absent {
		t.Fatal("retry erase", err)
	}
	for _, table := range []string{"views", "events", "snapshots"} {
		var cleared, kept int
		if err := j.pg.QueryRowContext(ctx, "SELECT count(*) FILTER (WHERE scope_key IN ($1,$2)),count(*) FILTER (WHERE scope_key=$3) FROM lamp_app."+table+" WHERE scope_key IN ($1,$2,$3)", key, room, foreign).Scan(&cleared, &kept); err != nil || cleared != 0 || kept != 1 {
			t.Fatalf("wrong %s erasure: owner=%d foreign=%d err=%v", table, cleared, kept, err)
		}
	}
}
