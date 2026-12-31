package memory

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"mime"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lib/pq"
)

type EvidenceStore interface {
	CreateMemoryEvidence(context.Context, api.Scope, api.CreateMemoryEvidenceRequest) (api.EvidenceAnchor, error)
	ListMemoryEvidence(context.Context, api.Scope, string) ([]api.EvidenceAnchor, error)
}

var ErrEvidenceTarget = errors.New("memory not found")

var memoryIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func validSourceURI(s string) bool {
	u, err := url.Parse(s)
	return err == nil && len(s) <= 2048 && utf8.ValidString(s) &&
		(u.Scheme == "artifact" || u.Scheme == "https") && u.Hostname() != "" &&
		u.User == nil && u.RawQuery == "" && !u.ForceQuery && u.Fragment == "" &&
		!strings.ContainsAny(s, " \\") && strings.IndexFunc(u.Path, unicode.IsControl) < 0
}

func validLocation(in api.CreateMemoryEvidenceRequest) bool {
	page, box, span := in.PageNumber != nil, in.BBoxJSON != nil, in.StartMS != nil || in.EndMS != nil
	switch in.Modality {
	case api.EvidenceDocumentPage:
		return !box && !span && page && *in.PageNumber > 0 && *in.PageNumber <= math.MaxInt32
	case api.EvidenceImageRegion:
		b := in.BBoxJSON
		return !page && !span && len(b) == 4 && b[0] >= 0 && b[1] >= 0 && b[2] > 0 && b[3] > 0 &&
			b[0]+b[2] <= 1 && b[1]+b[3] <= 1
	case api.EvidenceAudioVideoSpan:
		return !page && !box && in.StartMS != nil && in.EndMS != nil && *in.StartMS >= 0 && *in.EndMS > *in.StartMS
	case api.EvidenceArtifactChunk:
		return !page && !box && !span
	}
	return false
}

// NewEvidenceAnchor validates the owner's reference without fetching its contents.
func NewEvidenceAnchor(owner api.Scope, in api.CreateMemoryEvidenceRequest) (api.EvidenceAnchor, error) {
	if owner.Validate() != nil || !memoryIDPattern.MatchString(in.MemoryID) || !validLocation(in) ||
		!validSourceURI(in.ArtifactURI) || len(in.ContentSHA256) != 64 ||
		len(in.Title) > 256 || !utf8.ValidString(in.Title) || strings.IndexFunc(in.Title, unicode.IsControl) >= 0 ||
		len(in.QuoteExcerpt) > 2048 || !utf8.ValidString(in.QuoteExcerpt) || strings.ContainsRune(in.QuoteExcerpt, 0) {
		return api.EvidenceAnchor{}, api.ErrInvalid
	}
	if _, err := hex.DecodeString(in.ContentSHA256); err != nil {
		return api.EvidenceAnchor{}, api.ErrInvalid
	}
	in.ContentSHA256 = strings.ToLower(in.ContentSHA256)
	in.Title = strings.TrimSpace(in.Title)
	if in.MIMEType == "" {
		in.MIMEType = "text/plain"
	}
	if mediaType, _, err := mime.ParseMediaType(in.MIMEType); err != nil || len(in.MIMEType) > 128 ||
		!strings.Contains(mediaType, "/") || strings.IndexFunc(in.MIMEType, unicode.IsControl) >= 0 {
		return api.EvidenceAnchor{}, api.ErrInvalid
	}
	return api.EvidenceAnchor{CreateMemoryEvidenceRequest: in, EvidenceID: rand.Text(), CreatedAt: time.Now().UTC()}, nil
}

func (p Postgres) CreateMemoryEvidence(ctx context.Context, owner api.Scope, in api.CreateMemoryEvidenceRequest) (api.EvidenceAnchor, error) {
	a, err := NewEvidenceAnchor(owner, in)
	if err != nil {
		return api.EvidenceAnchor{}, err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return api.EvidenceAnchor{}, err
	}
	defer tx.Rollback()
	// Take the same owner lock as forget and consolidation. The next statement
	// checks the fact after any concurrent mutation has committed.
	var dot string
	err = tx.QueryRowContext(ctx, `SELECT d.id FROM users u JOIN dots d ON d.user_id=u.id
 WHERE u.tenant_id=sha256(convert_to($1,'UTF8')) AND u.subject=$2 AND NOT u.erasing
 FOR NO KEY UPDATE OF u`, owner.TenantID, owner.UserID).Scan(&dot)
	if errors.Is(err, sql.ErrNoRows) {
		return api.EvidenceAnchor{}, ErrEvidenceTarget
	}
	if err != nil {
		return api.EvidenceAnchor{}, err
	}
	var box any
	if a.BBoxJSON != nil {
		data, err := json.Marshal(a.BBoxJSON)
		if err != nil {
			return api.EvidenceAnchor{}, err
		}
		box = string(data)
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO memory_evidence_anchors
 (tenant_id,user_id,evidence_id,memory_id,modality,artifact_uri,mime_type,title,page_number,bbox_json,start_ms,end_ms,quote_excerpt,content_sha256)
 SELECT $1,$2,$3,m.id::text,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14 FROM memories m
 WHERE m.id=$4 AND m.dot_id=$15 AND m.forgotten_at IS NULL AND m.superseded_at IS NULL
 RETURNING created_at`, owner.TenantID, owner.UserID, a.EvidenceID, a.MemoryID, a.Modality, a.ArtifactURI,
		a.MIMEType, a.Title, a.PageNumber, box, a.StartMS, a.EndMS, a.QuoteExcerpt, a.ContentSHA256, dot).Scan(&a.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return api.EvidenceAnchor{}, ErrEvidenceTarget
	}
	if err != nil {
		return api.EvidenceAnchor{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE users SET memory_gen=memory_gen+1, mutation_gen=mutation_gen+1
 WHERE id=(SELECT user_id FROM dots WHERE id=$1)`, dot); err != nil {
		return api.EvidenceAnchor{}, err
	}
	if err = tx.Commit(); err != nil {
		return api.EvidenceAnchor{}, err
	}
	return a, nil
}

func (p Postgres) ListMemoryEvidence(ctx context.Context, owner api.Scope, id string) ([]api.EvidenceAnchor, error) {
	if owner.Validate() != nil || !memoryIDPattern.MatchString(id) {
		return nil, api.ErrInvalid
	}
	rows, err := p.DB.QueryContext(ctx, `SELECT a.evidence_id,a.memory_id,a.modality,a.artifact_uri,a.mime_type,a.title,
 a.page_number,a.bbox_json,a.start_ms,a.end_ms,a.quote_excerpt,a.content_sha256,a.created_at
 FROM users u JOIN dots d ON d.user_id=u.id JOIN memories m ON m.dot_id=d.id AND m.id=($3::text)::uuid
 JOIN memory_evidence_anchors a ON a.tenant_id=$1 AND a.user_id=$2 AND a.memory_id=$3
 WHERE u.tenant_id=sha256(convert_to($1,'UTF8')) AND u.subject=$2 AND NOT u.erasing
 AND m.forgotten_at IS NULL AND a.forgotten_at IS NULL
 ORDER BY a.created_at DESC,a.evidence_id DESC`, owner.TenantID, owner.UserID, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []api.EvidenceAnchor{}
	for rows.Next() {
		var a api.EvidenceAnchor
		var box []byte
		if err := rows.Scan(&a.EvidenceID, &a.MemoryID, &a.Modality, &a.ArtifactURI, &a.MIMEType, &a.Title,
			&a.PageNumber, &box, &a.StartMS, &a.EndMS, &a.QuoteExcerpt, &a.ContentSHA256, &a.CreatedAt); err != nil {
			return nil, err
		}
		if len(box) > 0 {
			if err := json.Unmarshal(box, &a.BBoxJSON); err != nil {
				return nil, err
			}
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

var citationTitle = strings.NewReplacer("[", "(", "]", ")", "|", "/")

func citationLabel(a api.EvidenceAnchor) string {
	title := citationTitle.Replace(a.Title)
	if title == "" {
		title = strings.ReplaceAll(a.Modality, "_", " ")
	}
	if r := []rune(title); len(r) > 48 {
		title = string(r[:47]) + "…"
	}
	return title
}

// Citation keeps quotes, URLs and file contents out of the model projection.
func Citation(a api.EvidenceAnchor) string {
	title := citationLabel(a)
	switch {
	case a.PageNumber != nil:
		title += fmt.Sprintf("#p%d", *a.PageNumber)
	case a.StartMS != nil && a.EndMS != nil:
		title += fmt.Sprintf("#%d–%dms", *a.StartMS, *a.EndMS)
	case len(a.BBoxJSON) == 4:
		b := a.BBoxJSON
		title += fmt.Sprintf("#xywh=%.3g,%.3g,%.3g,%.3g", b[0], b[1], b[2], b[3])
	}
	return "[source: " + title + " | " + a.EvidenceID + "]"
}

// ReadCitations fetches the newest live citation for each already authorized
// fact on the same snapshot as the recall query.
func ReadCitations(ctx context.Context, tx *sql.Tx, owner api.Scope, ids []string) (map[string]string, error) {
	return ReadQueryCitations(ctx, tx, owner, ids, "")
}

// ReadQueryCitations ranks a bounded set of live references per authorized fact.
func ReadQueryCitations(ctx context.Context, tx *sql.Tx, owner api.Scope, ids []string, query string) (map[string]string, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT a.memory_id,a.evidence_id,a.modality,a.title,a.page_number,a.bbox_json,a.start_ms,a.end_ms
 FROM (SELECT DISTINCT unnest($3::text[]) AS id) r CROSS JOIN LATERAL (
 SELECT memory_id,evidence_id,modality,title,page_number,bbox_json,start_ms,end_ms,created_at
 FROM memory_evidence_anchors WHERE tenant_id=$1 AND user_id=$2 AND memory_id=r.id AND forgotten_at IS NULL
 ORDER BY created_at DESC,evidence_id COLLATE "C" DESC LIMIT $4) a
 ORDER BY a.memory_id,a.created_at DESC,a.evidence_id COLLATE "C" DESC`, owner.TenantID, owner.UserID, pq.Array(ids), citationWindow)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	q := newCitationQuery(query)
	var group []api.EvidenceAnchor
	flush := func() {
		if len(group) > 0 {
			out[group[0].MemoryID] = q.selectFrom(group)
			group = group[:0]
		}
	}
	for rows.Next() {
		var a api.EvidenceAnchor
		var box []byte
		if err := rows.Scan(&a.MemoryID, &a.EvidenceID, &a.Modality, &a.Title, &a.PageNumber, &box, &a.StartMS, &a.EndMS); err != nil {
			return nil, err
		}
		if len(box) > 0 {
			if err := json.Unmarshal(box, &a.BBoxJSON); err != nil {
				return nil, err
			}
		}
		if len(group) > 0 && a.MemoryID != group[0].MemoryID {
			flush()
		}
		group = append(group, a)
	}
	flush()
	return out, rows.Err()
}

func loadCitations(ctx context.Context, tx *sql.Tx, owner api.Scope, query string, groups ...[]rankedMemory) error {
	var ids []string
	for _, group := range groups {
		for _, row := range group {
			if row.sourceID != "" {
				ids = append(ids, row.sourceID)
			}
		}
	}
	citations, err := ReadQueryCitations(ctx, tx, owner, ids, query)
	if err != nil {
		return err
	}
	for _, group := range groups {
		for i := range group {
			group[i].Citation = citations[group[i].sourceID]
		}
	}
	return nil
}
