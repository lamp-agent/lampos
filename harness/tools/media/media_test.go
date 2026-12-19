package media_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools/media"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/mediagen"
)

type routes struct{ p mediagen.MediaGenProvider }

func (r routes) Resolve(string) (string, mediagen.MediaGenProvider, error) {
	return "endpoint", r.p, nil
}
func (r routes) Video(name string) (mediagen.MediaGenProvider, error) {
	if name != "endpoint" {
		return nil, api.ErrInvalid
	}
	return r.p, nil
}

type countProvider struct {
	mediagen.Mock
	calls int
	bad   bool
}

func (p *countProvider) GenerateImage(ctx context.Context, q mediagen.Request) (mediagen.Asset, error) {
	p.calls++
	if p.bad {
		return mediagen.Asset{MIMEType: "image/png", Body: io.NopCloser(strings.NewReader("<html>fake png</html>"))}, nil
	}
	return p.Mock.GenerateImage(ctx, q)
}

func TestGenerationReceiptAndReferenceAuthorization(t *testing.T) {
	s := harness.Session{ID: "session", Owner: api.Scope{TenantID: "tenant", UserID: "owner"}}
	testMedia(t, artifacts.NewMemory(), s)
}

func testMedia(t *testing.T, r *artifacts.Repository, s harness.Session) {
	t.Helper()
	p := &countProvider{}
	var units int64
	service := media.Service{Router: routes{p}, Store: r, Charge: func(_ context.Context, _ string, n int64) error { units += n; return nil }}
	ctx := t.Context()
	call := providers.ToolCall{Name: media.Name, ID: "A", Arguments: `{"modality":"image","prompt":"a red ball","quality":"low"}`}
	raw, err := service.Generate(ctx, s, call, "operation-a")
	if err != nil {
		t.Fatal(err)
	}
	var receipt struct {
		ID  string `json:"artifact_id"`
		URI string `json:"uri"`
		Tag string `json:"markdown_tag"`
	}
	if err := json.Unmarshal(raw, &receipt); err != nil || receipt.URI != "artifact://"+receipt.ID || receipt.Tag != "<lamp-media id=\""+receipt.ID+"\" kind=\"image\" />" {
		t.Fatal("invalid artifact receipt", string(raw), err)
	}
	ref, body, err := r.OpenReference(ctx, s.Owner, s.ID, receipt.ID, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(body)
	body.Close()
	if err != nil || !bytes.HasPrefix(b, []byte("\x89PNG\r\n\x1a\n")) || ref.Width != 32 || ref.Height != 24 {
		t.Fatal("invalid PNG or metadata", ref, err)
	}
	replay, err := service.Generate(ctx, s, call, "operation-a")
	if err != nil || !bytes.Equal(raw, replay) || p.calls != 1 || units != 1 {
		t.Fatal("replayed external billing or generation", err, p.calls, units)
	}
	edit := providers.ToolCall{Name: media.Name, ID: "B", Arguments: fmt.Sprintf(`{"modality":"image_edit","prompt":"paint it blue","reference_artifact_ids":[%q]}`, receipt.ID)}
	if _, err := service.Generate(ctx, s, edit, "operation-a"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("changed payload reused receipt", err)
	}
	if _, err := service.Generate(ctx, s, edit, "operation-b"); err != nil || units != 2 {
		t.Fatal("valid edit", err, units)
	}
	foreign := s
	foreign.Owner.TenantID += "other"
	if _, err := service.Generate(ctx, foreign, edit, "operation-c"); err == nil || units != 2 {
		t.Fatal("unauthorized reference was billed", err)
	}
	invalid := providers.ToolCall{Name: media.Name, Arguments: `{"modality":"image","prompt":"p","size":"broken"}`}
	if _, err := service.Generate(ctx, s, invalid, "bad-size"); !errors.Is(err, api.ErrInvalid) || units != 2 {
		t.Fatal("bad dimensions billed", err)
	}
	audio := providers.ToolCall{Name: media.Name, Arguments: `{"modality":"audio","prompt":"Hello world."}`}
	if data, err := service.Generate(ctx, s, audio, "audio"); err != nil || !bytes.Contains(data, []byte("audio/wav")) || units != 3 {
		t.Fatal("audio", string(data), err)
	}
	video := providers.ToolCall{Name: media.Name, Arguments: `{"modality":"video","prompt":"a blue ball","duration_sec":3}`}
	if _, err := service.Generate(ctx, s, video, "video"); !errors.Is(err, api.ErrInvalid) || units != 3 {
		t.Fatal("video was dispatched synchronously", err)
	}
	p.bad = true
	if _, err := service.Generate(ctx, s, call, "fake"); err == nil {
		t.Fatal("stored a spoofed image")
	}
	if _, ok, err := service.Completed(ctx, s, call, "fake"); err != nil || ok {
		t.Fatal("bad image has successful receipt", ok, err)
	}
}

type captureAudioProvider struct {
	mediagen.Mock
	last mediagen.Request
}

func (p *captureAudioProvider) GenerateAudioClip(ctx context.Context, q mediagen.Request) (mediagen.Asset, error) {
	p.last = q
	return p.Mock.GenerateAudioClip(ctx, q)
}

func TestGenerateMediaVoiceQualityDurationParameters(t *testing.T) {
	ctx := t.Context()
	s := harness.Session{ID: "session", Owner: api.Scope{TenantID: "tenant", UserID: "owner"}}
	r := artifacts.NewMemory()
	p := &captureAudioProvider{}
	service := media.Service{Router: routes{p}, Store: r}

	def, ok := service.Definition(true)
	if !ok || !bytes.Contains(def.Parameters, []byte(`"voice"`)) {
		t.Fatalf("expected voice in schema definition: ok=%v params=%s", ok, def.Parameters)
	}

	// Audio accepts optional voice, quality, and duration_sec (0..120).
	audio := providers.ToolCall{Name: media.Name, ID: "a1", Arguments: `{"modality":"audio","prompt":"Hello narration","voice":"nova_1.0:warm","quality":"hd","duration_sec":15}`}
	if _, err := service.Generate(ctx, s, audio, "audio-params"); err != nil {
		t.Fatalf("audio with voice/quality/duration failed: %v", err)
	}
	if p.last.Voice != "nova_1.0:warm" || p.last.Quality != "hd" || p.last.DurationSec != 15 {
		t.Fatalf("audio params not forwarded: %+v", p.last)
	}

	// Video accepts optional voice and quality (still rejected synchronously).
	video := providers.ToolCall{Name: media.Name, ID: "v1", Arguments: `{"modality":"video","prompt":"waves","voice":"echo","quality":"high","duration_sec":5}`}
	if _, err := service.VideoRoute(ctx, s, video); err != nil {
		t.Fatalf("video with voice/quality rejected: %v", err)
	}

	// Invalid cases fail closed with ErrInvalid.
	for name, args := range map[string]string{
		"voice on image":      `{"modality":"image","prompt":"ball","voice":"alloy"}`,
		"bad voice chars":     `{"modality":"audio","prompt":"hi","voice":"bad voice!"}`,
		"voice too long":      `{"modality":"audio","prompt":"hi","voice":"` + strings.Repeat("a", 65) + `"}`,
		"audio duration >120": `{"modality":"audio","prompt":"hi","duration_sec":121}`,
		"audio with refs":     `{"modality":"audio","prompt":"hi","reference_artifact_ids":["11111111-1111-1111-1111-111111111111"]}`,
		"image with refs":     `{"modality":"image","prompt":"hi","reference_artifact_ids":["11111111-1111-1111-1111-111111111111"]}`,
		"broken image size":   `{"modality":"image","prompt":"hi","size":"broken"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := service.Generate(ctx, s, providers.ToolCall{Name: media.Name, Arguments: args}, "op-"+name); !errors.Is(err, api.ErrInvalid) {
				t.Fatalf("%s: got %v, want ErrInvalid", name, err)
			}
		})
	}
}

func TestGeneratedArtifactRealSQLAndMinIO(t *testing.T) {
	key := func(s string) string { return os.Getenv("LAMP_TEST_S3_" + s) }
	if key("ENDPOINT") == "" {
		t.Skip("set LAMP_TEST_S3_* for object store")
	}
	blobs, err := s3.New(s3.Config{Endpoint: key("ENDPOINT"), Region: key("REGION"), Bucket: key("BUCKET"), AccessKey: key("ACCESS_KEY"), SecretKey: key("SECRET_KEY"), SessionToken: key("SESSION_TOKEN")})
	if err != nil {
		t.Fatal(err)
	}
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
		if dsn == "" {
			t.Skip("set real database DSN")
		}
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		catalogDB := store.NewPostgres(db)
		repo, err := artifacts.NewPersistent(blobs, catalogDB)
		if err != nil {
			t.Fatal(err)
		}
		var rnd [10]byte
		rand.Read(rnd[:])
		o := api.Scope{TenantID: "media-tests", UserID: hex.EncodeToString(rnd[:])}
		_, session, err := catalogDB.EnsureDot(t.Context(), o)
		if err != nil {
			t.Fatal(err)
		}
		testMedia(t, repo, session)
	})
}
