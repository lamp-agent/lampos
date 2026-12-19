package gateway

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestPostgresMinIOCallMedia(t *testing.T) {
	dsn, endpoint := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_S3_ENDPOINT")
	if dsn == "" || endpoint == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN and LAMP_TEST_S3_* for the persistent call-media test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cfg := ObjectConfig{
		Endpoint: endpoint, Region: os.Getenv("LAMP_TEST_S3_REGION"), Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"),
		AccessKeyEnv: "LAMP_TEST_S3_ACCESS_KEY", SecretKeyEnv: "LAMP_TEST_S3_SECRET_KEY",
		SessionTokenEnv: "LAMP_TEST_S3_SESSION_TOKEN",
	}
	open := func() (*sql.DB, *store.Postgres, *artifacts.Repository) {
		t.Helper()
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		pg := store.NewPostgres(db)
		client, err := cfg.client(os.Getenv)
		if err != nil {
			t.Fatal(err)
		}
		repo, err := artifacts.NewPersistent(client, pg)
		if err != nil {
			t.Fatal(err)
		}
		return db, pg, repo
	}
	db, pg, writer := open()
	owner := api.Scope{TenantID: "call-media-" + newUUID(), UserID: newUUID()}
	_, session, err := pg.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	scope := artifacts.CallScope{Owner: owner, SessionID: session.ID, CallID: newUUID(), TurnID: "user-turn", Role: api.User}
	media := calls.NewMedia(owner, session.ID, scope.CallID, providers.Video, true, writer)
	img := image.NewRGBA(image.Rect(0, 0, 16, 16))
	draw.Draw(img, img.Bounds(), image.NewUniform(color.RGBA{R: 40, G: 90, B: 180, A: 255}), image.Point{}, draw.Src)
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, nil); err != nil {
		t.Fatal(err)
	}
	frame, ok, err := media.Input(ctx, providers.RealtimeEvent{Kind: providers.VideoFrame, Format: providers.MediaFormat{MIME: "image/jpeg"}, Data: buf.Bytes()})
	if !ok || err != nil {
		t.Fatal("camera input", ok, err)
	}
	pcm := bytes.Repeat([]byte{0x01, 0x5a}, 240)
	if _, ok, err := media.Input(ctx, providers.RealtimeEvent{Kind: providers.AudioChunk, Data: pcm}); !ok || err != nil {
		t.Fatal("PCM input", ok, err)
	}
	if err := media.Observe(providers.RealtimeEvent{Kind: providers.SpeechEnd, TurnID: scope.TurnID, Role: api.User}); err != nil {
		t.Fatal(err)
	}
	refs, err := media.Attachments(ctx, scope.TurnID, scope.Role, nil)
	if err != nil || len(refs) != 2 || refs[0].MIME != "audio/wav" || refs[1].MIME != "image/jpeg" {
		t.Fatal("turn attachments", refs, err)
	}
	// A new reader and database pool have no process-local archive state.
	_, _, reader := open()
	for _, attachment := range refs {
		ref, data, err := reader.ReadCall(ctx, scope, attachment.URI)
		if err != nil || ref.URI != attachment.URI || ref.MIME != attachment.MIME {
			t.Fatal("persistent lookup", ref, err)
		}
		switch ref.MIME {
		case "audio/wav":
			if len(data) < 44 || string(data[:4]) != "RIFF" || string(data[8:12]) != "WAVE" ||
				binary.LittleEndian.Uint32(data[24:28]) != 24000 || !bytes.Equal(data[44:], pcm) {
				t.Fatal("stored waveform differs from captured PCM")
			}
		case "image/jpeg":
			if _, err := jpeg.Decode(bytes.NewReader(data)); err != nil || !bytes.Equal(data, frame.Data) {
				t.Fatal("stored JPEG differs from the normalized frame", err)
			}
		}
		retry, err := reader.PutCall(ctx, scope, ref.MIME, data)
		if err != nil || retry != ref {
			t.Fatal("retry returned a different reference", retry, err)
		}
		foreign := scope
		foreign.Owner.TenantID = newUUID()
		if _, body, err := reader.ReadCall(ctx, foreign, ref.URI); err == nil || len(body) != 0 {
			t.Fatal("another tenant read the media")
		}
		foreign = scope
		foreign.CallID = newUUID()
		if _, body, err := reader.ReadCall(ctx, foreign, ref.URI); err == nil || len(body) != 0 {
			t.Fatal("another call read the media")
		}
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM artifacts WHERE session_id=$1", session.ID).Scan(&count); err != nil || count != len(refs) {
		t.Fatal("duplicate artifact metadata after retry", count, err)
	}
}
