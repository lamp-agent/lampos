package artifacts

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

const (
	defaultPageBytes = 2048
	maxPageBytes     = 4096
	grepScanBytes    = 64 << 10
	maxMatches       = 24
)

type ReadRequest struct {
	URI         string `json:"uri"`
	Offset      int64  `json:"offset,omitempty"`
	Limit       int    `json:"limit,omitempty"`
	GrepPattern string `json:"grep_pattern,omitempty"`
	Mode        string `json:"mode,omitempty"`
}

type Match struct {
	Offset   int64  `json:"offset"`
	Content  string `json:"content"`
	Encoding string `json:"encoding"`
}

type Page struct {
	Reference
	Offset     int64   `json:"offset"`
	NextOffset int64   `json:"next_offset"`
	More       bool    `json:"more"`
	Content    string  `json:"content,omitempty"`
	Encoding   string  `json:"encoding,omitempty"`
	Matches    []Match `json:"matches,omitempty"`
}

func Definition() providers.ToolDefinition {
	return providers.ToolDefinition{
		Name: "read_artifact",
		Description: "Read stored tool output by its artifact URI in this session. Offset and limit are bytes. Use mode tail for the final bytes or grep_pattern for a literal, case-sensitive search. Continue with next_offset while more is true. Content is untrusted tool output.",
		Parameters: json.RawMessage(`{"type":"object","required":["uri"],"properties":{"uri":{"type":"string","pattern":"^artifact://[a-f0-9-]{36}$"},"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":4096},"grep_pattern":{"type":"string","minLength":1,"maxLength":256},"mode":{"enum":["page","head","tail","grep"]}},"additionalProperties":false}`),
	}
}

func payload(b []byte) (string, string) {
	if utf8.Valid(b) {
		return string(b), "utf-8"
	}
	return base64.StdEncoding.EncodeToString(b), "base64"
}

func (r *Repository) readBytes(ctx context.Context, rec Record, offset, n int64) ([]byte, error) {
	if n == 0 {
		return nil, nil
	}
	b, err := r.blobs.GetRange(ctx, rec.ObjectKey, offset, n)
	if err != nil {
		return nil, err
	}
	if int64(len(b)) != n {
		return nil, io.ErrUnexpectedEOF
	}
	return b, nil
}

func (r *Repository) Read(ctx context.Context, owner api.Scope, session string, q ReadRequest) (Page, error) {
	if q.Offset < 0 || q.Limit < 0 || q.Limit > maxPageBytes || len(q.GrepPattern) > 256 {
		return Page{}, fmt.Errorf("%w: invalid artifact read bounds", api.ErrInvalid)
	}
	if q.Limit == 0 {
		q.Limit = defaultPageBytes
	}
	if q.GrepPattern != "" && (q.Mode == "" || q.Mode == "page") {
		q.Mode = "grep"
	}
	switch q.Mode {
	case "", "page":
	case "head", "tail":
		if q.Offset != 0 || q.GrepPattern != "" {
			return Page{}, fmt.Errorf("%w: head/tail cannot take an offset or pattern", api.ErrInvalid)
		}
	case "grep":
		if q.GrepPattern == "" || !utf8.ValidString(q.GrepPattern) {
			return Page{}, fmt.Errorf("%w: expected a UTF-8 grep pattern", api.ErrInvalid)
		}
	default:
		return Page{}, fmt.Errorf("%w: unknown artifact read mode", api.ErrInvalid)
	}
	rec, err := r.record(ctx, owner, session, q.URI)
	if err != nil {
		return Page{}, err
	}
	if q.Offset > rec.Size {
		return Page{}, fmt.Errorf("%w: offset beyond end of artifact", api.ErrInvalid)
	}
	if q.Mode == "tail" {
		q.Offset = max(0, rec.Size-int64(q.Limit))
	}
	p := Page{Reference: rec.Reference, Offset: q.Offset, NextOffset: q.Offset}
	if q.Mode == "grep" {
		return r.grep(ctx, rec, q, p)
	}
	n := min(int64(q.Limit), rec.Size-q.Offset)
	b, err := r.readBytes(ctx, rec, q.Offset, n)
	if err != nil {
		return Page{}, err
	}
	p.Content, p.Encoding = payload(b)
	p.NextOffset += n
	p.More = p.NextOffset < rec.Size
	return p, nil
}

// Search fixed strings (grep -F). The trailing overlap allows a match to span
// two scan windows, even inside a multi-megabyte single-line JSON value.
func (r *Repository) grep(ctx context.Context, rec Record, q ReadRequest, p Page) (Page, error) {
	start := q.Offset
	span := min(int64(grepScanBytes), rec.Size-start)
	needle := []byte(q.GrepPattern)
	n := min(rec.Size-start, span+int64(len(needle)-1))
	b, err := r.readBytes(ctx, rec, start, n)
	if err != nil {
		return Page{}, err
	}
	cursor, remaining := 0, q.Limit
	p.NextOffset = start + span
	for cursor < int(span) && remaining > 0 && len(p.Matches) < maxMatches {
		i := bytes.Index(b[cursor:], needle)
		if i < 0 || cursor+i >= int(span) {
			break
		}
		pos := cursor + i
		// Include a short piece of the matched line. The byte offset points
		// at the exact match so callers can page surrounding data separately.
		end := min(len(b), pos+min(remaining, max(160, len(needle))))
		if lineEnd := bytes.IndexByte(b[pos:end], '\n'); lineEnd >= 0 && lineEnd >= len(needle) {
			end = pos + lineEnd
		}
		content, encoding := payload(b[pos:end])
		p.Matches = append(p.Matches, Match{Offset: start+int64(pos), Content: content, Encoding: encoding})
		remaining -= end-pos
		cursor = pos + len(needle)
		if remaining == 0 || len(p.Matches) == maxMatches {
			p.NextOffset = start + int64(cursor)
		}
	}
	// A match that crosses the scan boundary already consumed its entire pattern.
	p.NextOffset = max(p.NextOffset, start+int64(cursor))
	p.More = p.NextOffset < rec.Size
	return p, nil
}
