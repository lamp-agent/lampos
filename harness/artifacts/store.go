// Package artifacts stores full tool output outside the model context.
package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
)

var ErrNotFound = errors.New("artifact not found")

type Reference struct {
	MediaInfo
	ID        string `json:"artifact_id"`
	URI       string `json:"artifact_uri"`
	MIME      string `json:"mime_type"`
	Size      int64  `json:"size_bytes"`
	LineCount int64  `json:"line_count"`
	SHA256    string `json:"sha256"`
}

type Record struct {
	Reference
	ObjectKey string
}

type Store interface {
	Put(context.Context, api.Scope, string, string, []byte) (Reference, error)
	Read(context.Context, api.Scope, string, ReadRequest) (Page, error)
}

type Blobs interface {
	Put(context.Context, string, string, []byte) error
	GetRange(context.Context, string, int64, int64) ([]byte, error)
}

type SessionLookup interface {
	Get(context.Context, api.Scope, string) (harness.Session, error)
}

type Metadata interface {
	Register(context.Context, api.Scope, string, Record) error
	Lookup(context.Context, api.Scope, string, string) (Record, error)
}

type Catalog interface {
	SessionLookup
	Metadata
}

type Repository struct {
	blobs    Blobs
	metadata Metadata
	sessions SessionLookup
}

func NewPersistent(blobs Blobs, catalog Catalog) (*Repository, error) {
	if blobs == nil || catalog == nil {
		return nil, fmt.Errorf("%w: missing artifact storage", api.ErrInvalid)
	}
	return &Repository{blobs, catalog, catalog}, nil
}

var mediaType = regexp.MustCompile("^[a-z0-9][a-z0-9!#$&^_.+-]{0,63}/[a-z0-9][a-z0-9!#$&^_.+-]{0,63}$")
var digestPattern = regexp.MustCompile("^[a-f0-9]{64}$")

func URI(id string) string { return "artifact://" + id }

func hashTuple(values ...string) [sha256.Size]byte {
	b, _ := json.Marshal(values)
	return sha256.Sum256(b)
}

func location(owner api.Scope, session, mime, digest string) (id, key string) {
	space := hashTuple(owner.TenantID, owner.UserID, session)
	h := hashTuple("lamp.artifact.v1", owner.TenantID, owner.UserID, session, mime, digest)
	// RFC 9562 custom UUIDv8, stable across processes and distinct per scope.
	h[6], h[8] = h[6]&15|0x80, h[8]&63|0x80
	id = fmt.Sprintf("%x-%x-%x-%x-%x", h[:4], h[4:6], h[6:8], h[8:10], h[10:16])
	// Uploads precede registration. Keep even interrupted and call-scoped
	// writes discoverable without reconstructing every session or turn.
	return id, ownerkeys.Artifacts(owner) + hex.EncodeToString(space[:]) + "/" + id
}

func (r *Repository) authorize(ctx context.Context, o api.Scope, id string) error {
	if _, err := traffic.ForRequest(ctx, o.TenantID, o.UserID); err != nil {
		return err
	}
	if id == "" || len(id) > 255 {
		return fmt.Errorf("%w: invalid artifact session ID", api.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.sessions != nil {
		session, err := r.sessions.Get(ctx, o, id)
		if err != nil {
			return err
		}
		if session.Owner != o || session.ID != id {
			return api.ErrForbidden
		}
	}
	return nil
}

// A transfer admitted just before an erasure must finish inside the object
// drain window. Bound the entire publication even for the streaming S3 client.
const publishTimeout = 4 * time.Minute

func (r *Repository) publish(ctx context.Context, owner api.Scope, session string, rec Record, put func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	check, _ := ctx.Value(registrationFenceKey{}).(func() error)
	if check != nil {
		if err := check(); err != nil {
			return err
		}
	}
	// Spooling provider results and inspecting media can outlive the original
	// authorization. PostgreSQL session reads exclude owners being erased.
	if err := r.authorize(ctx, owner, session); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := put(ctx); err != nil {
		return fmt.Errorf("store artifact bytes: %w", err)
	}
	if check != nil {
		if err := check(); err != nil {
			return err
		}
	}
	if err := r.metadata.Register(ctx, owner, session, rec); err != nil {
		return fmt.Errorf("register artifact: %w", err)
	}
	r.noteToolWrite(ctx, owner, session, rec.ID)
	return nil
}

func (r *Repository) Put(ctx context.Context, o api.Scope, session, mime string, data []byte) (Reference, error) {
	if err := r.authorize(ctx, o, session); err != nil {
		return Reference{}, err
	}
	mime = strings.ToLower(mime)
	if !mediaType.MatchString(mime) {
		return Reference{}, fmt.Errorf("%w: invalid artifact MIME type", api.ErrInvalid)
	}
	h := sha256.Sum256(data)
	digest := hex.EncodeToString(h[:])
	lines := int64(bytes.Count(data, []byte{'\n'}))
	if len(data) > 0 && data[len(data)-1] != '\n' {
		lines++
	}
	id, key := location(o, session, mime, digest)
	ref := Reference{MediaInfo: InspectMedia(mime, bytes.NewReader(data), int64(len(data))), ID: id, URI: URI(id), MIME: mime, Size: int64(len(data)), LineCount: lines, SHA256: digest}
	// Publish the metadata only after the complete immutable bytes are available.
	// Retrying either write uses the same object and metadata identity.
	if err := r.publish(ctx, o, session, Record{ref, key}, func(ctx context.Context) error {
		return r.blobs.Put(ctx, key, mime, data)
	}); err != nil {
		return Reference{}, err
	}
	return ref, nil
}

func (r *Repository) record(ctx context.Context, o api.Scope, session, uri string) (Record, error) {
	if err := r.authorize(ctx, o, session); err != nil {
		return Record{}, err
	}
	id, ok := api.ParseArtifactURI(uri)
	if !ok {
		return Record{}, fmt.Errorf("%w: invalid artifact URI", api.ErrInvalid)
	}
	rec, err := r.metadata.Lookup(ctx, o, session, id)
	if err != nil {
		return Record{}, err
	}
	expectedID, key := location(o, session, rec.MIME, rec.SHA256)
	if id != expectedID || rec.ID != id || rec.URI != uri || rec.ObjectKey != key ||
		!digestPattern.MatchString(rec.SHA256) || !mediaType.MatchString(rec.MIME) || rec.Size < 0 ||
		rec.LineCount < 0 || rec.LineCount > rec.Size {
		return Record{}, fmt.Errorf("%w: invalid scoped artifact record", api.ErrForbidden)
	}
	// Apply the signed fixture delay only after the same owner and object
	// checks required by a successful local or streamed download.
	if err := chaos.CheckFor(ctx, o.TenantID, o.UserID, chaos.ArtifactLatency); err != nil {
		return Record{}, err
	}
	return rec, nil
}

// Inspect authorizes the caller and checks the immutable, session-scoped
// identity before returning the internal metadata used by the download signer.
func (r *Repository) Inspect(ctx context.Context, o api.Scope, session, id string) (Record, error) {
	return r.record(ctx, o, session, URI(id))
}

// BytesRange services the local fixture download transport with bounded reads.
func (r *Repository) BytesRange(ctx context.Context, o api.Scope, session, id string, offset, length int64) ([]byte, error) {
	rec, err := r.Inspect(ctx, o, session, id)
	if err != nil {
		return nil, err
	}
	return r.readPart(ctx, rec, offset, length)
}

func (r *Repository) readPart(ctx context.Context, rec Record, offset, length int64) ([]byte, error) {
	if offset < 0 || length <= 0 || length > api.MaxDownloadPart || offset > rec.Size || length > rec.Size-offset {
		return nil, api.ErrInvalid
	}
	return r.blobs.GetRange(ctx, rec.ObjectKey, offset, length)
}

// DownloadPart permits published documents and generated media. A valid
// PNG is insufficient evidence because desktop snapshots also live here.
// Call recordings have a separate turn- and role-bound access path.
func (r *Repository) DownloadPart(ctx context.Context, o api.Scope, session, id string, offset int64) (Reference, []byte, error) {
	rec, err := r.Inspect(ctx, o, session, id)
	if err != nil {
		return Reference{}, nil, err
	}
	if _, ok := api.DownloadName(id, rec.MIME); !ok || rec.Size <= 0 || rec.Size > api.MaxDownloadBytes {
		return Reference{}, nil, ErrNotFound
	}
	if strings.HasPrefix(rec.MIME, "image/") || strings.HasPrefix(rec.MIME, "audio/") || strings.HasPrefix(rec.MIME, "video/") {
		src, ok := r.metadata.(interface {
			HasMediaReceipt(context.Context, api.Scope, string, string) (bool, error)
		})
		if !ok {
			return Reference{}, nil, ErrNotFound
		}
		registered, err := src.HasMediaReceipt(ctx, o, session, id)
		if err != nil {
			return Reference{}, nil, err
		}
		if !registered {
			return Reference{}, nil, ErrNotFound
		}
	}
	data, err := r.readPart(ctx, rec, offset, min(api.MaxDownloadPart, rec.Size-offset))
	return rec.Reference, data, err
}
