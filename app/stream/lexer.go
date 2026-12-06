// Package stream turns incremental assistant Markdown into text and semantic slots.
package stream

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	TextDelta    = "ui.text.delta"
	SlotSkeleton = "ui.slot.skeleton"
	TagReady     = "tag.ready"
	TagInvalid   = "tag.invalid"
	maxTagBytes  = 8192
	prefix       = "<lamp-"
	closePrefix  = "</lamp-"
)

type ParsedTag struct {
	Kind, ID, Format, MediaKind, Caption, Title, Type, Ref string
	Revision                                               int
}

// TagReady and TagInvalid are internal instructions for the BFF. Only text
// and the slot identifier/kind are sent directly to an untrusted client.
type Token struct {
	Type, Text, SlotID, Kind string
	Tag                      *ParsedTag
}

type lexerState struct {
	Scope       string
	Sequence    uint64
	Partial     []byte
	Kind        string
	Quote       rune
	Discard     bool
	ClosingTag  bool
	HiddenBytes int
	UTF8Tail    []byte
	Markdown    markdown
	Finished    bool
}

// A Lexer consumes one assistant message. Its scope must identify that
// message reproducibly so journal replay produces the same slot IDs.
type Lexer struct{ state lexerState }

func NewLexer(scope string) *Lexer {
	sum := sha256.Sum256([]byte(scope))
	return &Lexer{state: lexerState{Scope: hex.EncodeToString(sum[:16]), Markdown: markdown{Leading: true}}}
}

// MarshalBinary includes only the undecided prefix and lexical state. The BFF
// checkpoints these together with the upstream event cursor and rendered text.
func (l *Lexer) MarshalBinary() ([]byte, error) {
	state := l.state
	if state.Kind != "" && HasTransientCredential(string(state.Partial)) {
		state.HiddenBytes = len(state.Partial)
		state.Partial = nil
		state.Discard = true
	}
	return json.Marshal(state)
}

// HasTransientCredential recognizes access material that may appear in a model
// caption or a business payload. Partial tag checkpoints use the same check.
func HasTransientCredential(v string) bool {
	s := strings.ToLower(v)
	for _, marker := range []string{"x-amz-", "x-goog-signature", "x-goog-credential", "?ticket=", "&ticket=", "?signature=", "&signature=", "?sig=", "&sig=", "?access_token=", "&access_token=", "bearer "} {
		if strings.Contains(s, marker) {
			return true
		}
	}
	return false
}

func (l *Lexer) UnmarshalBinary(raw []byte) error {
	var s lexerState
	if len(raw) > 2*maxTagBytes || json.Unmarshal(raw, &s) != nil || len(s.Scope) != 32 ||
		l.state.Scope != "" && l.state.Scope != s.Scope || len(s.Partial) > maxTagBytes ||
		len(s.UTF8Tail) >= utf8.UTFMax || len(s.UTF8Tail) != 0 && utf8.FullRune(s.UTF8Tail) ||
		!utf8.Valid(s.Partial) || !s.Markdown.valid() {
		return errors.New("invalid presentation lexer checkpoint")
	}
	if _, err := hex.DecodeString(s.Scope); err != nil {
		return errors.New("invalid presentation scope")
	}
	if s.Quote != 0 && s.Quote != '"' && s.Quote != '\'' || s.Kind != "" && s.Kind != "unknown" && s.Kind != "file" && s.Kind != "media" && s.Kind != "card" && s.Kind != "canvas" ||
		s.Kind != "" && s.Sequence == 0 || s.Discard && (len(s.Partial) != 0 || s.Kind == "") ||
		s.ClosingTag && (s.Discard || s.Kind != "" || len(s.Partial) != 0) ||
		s.HiddenBytes < 0 || s.HiddenBytes > maxTagBytes || s.HiddenBytes != 0 && !s.Discard && !s.ClosingTag ||
		len(s.Partial) > 0 && !bytes.HasPrefix(s.Partial, []byte(prefix)) && !strings.HasPrefix(prefix, string(s.Partial)) && !strings.HasPrefix(closePrefix, string(s.Partial)) {
		return errors.New("invalid presentation tag checkpoint")
	}
	l.state = s
	return nil
}

type output struct {
	text   strings.Builder
	tokens []Token
}

func (o *output) flush() {
	if o.text.Len() != 0 {
		o.tokens = append(o.tokens, Token{Type: TextDelta, Text: o.text.String()})
		o.text.Reset()
	}
}

func (o *output) emit(t Token) {
	o.flush()
	o.tokens = append(o.tokens, t)
}

// Feed emits immediately available text. At a chunk boundary it holds at
// most an incomplete UTF-8 rune and one bounded tag or ambiguous '<' prefix.
func (l *Lexer) Feed(chunk []byte) []Token {
	s := &l.state
	if s.Finished || len(chunk) == 0 {
		return nil
	}
	if len(s.UTF8Tail) != 0 {
		chunk = append(s.UTF8Tail, chunk...)
		s.UTF8Tail = nil
	}
	var out output
	for len(chunk) > 0 {
		if !utf8.FullRune(chunk) {
			s.UTF8Tail = bytes.Clone(chunk)
			break
		}
		r, n := utf8.DecodeRune(chunk)
		chunk = chunk[n:]
		s.consume(r, &out)
	}
	out.flush()
	return out.tokens
}

func (s *lexerState) slotID() string { return fmt.Sprintf("%s-%d", s.Scope, s.Sequence) }

func (s *lexerState) skeleton(kind string, out *output) {
	s.Sequence++
	s.Kind = kind
	out.emit(Token{Type: SlotSkeleton, SlotID: s.slotID(), Kind: kind})
}

func (s *lexerState) complete(tag *ParsedTag, out *output) {
	if s.ClosingTag {
		s.ClosingTag, s.Quote, s.HiddenBytes = false, 0, 0
		return
	}
	if s.Kind == "" {
		s.skeleton("unknown", out)
	}
	t := Token{Type: TagInvalid, SlotID: s.slotID(), Kind: s.Kind}
	if tag != nil {
		t.Type, t.Tag = TagReady, tag
	}
	out.emit(t)
	s.Partial, s.Kind, s.Quote, s.Discard, s.HiddenBytes = nil, "", 0, false, 0
}

// An empty hint means more bytes could still complete a known directive.
func skeletonKind(name string) string {
	for _, item := range [...]struct{ name, kind string }{
		{"media", "media"}, {"file", "file"}, {"card", "card"}, {"canvas", "canvas"}, {"item-card", "card"},
	} {
		if item.name == name {
			return item.kind
		}
		if strings.HasPrefix(item.name, name) {
			return ""
		}
	}
	return "unknown"
}

func (s *lexerState) consume(r rune, out *output) {
	if s.Discard || s.ClosingTag {
		// Count hidden tag bytes so a newline is a recovery boundary only
		// once the tag exceeds its size limit, including after a restart.
		if s.HiddenBytes > 0 {
			s.HiddenBytes += utf8.RuneLen(r)
			if s.HiddenBytes > maxTagBytes {
				s.HiddenBytes = 0
			}
		}
		if r == '\n' && s.HiddenBytes == 0 || r == '>' && s.Quote == 0 {
			s.complete(nil, out)
			if r == '\n' {
				s.plain(r, out)
			}
		} else if s.Quote != 0 && s.Quote == r {
			s.Quote = 0
		} else if s.Quote == 0 && (r == '\'' || r == '"') {
			s.Quote = r
		}
		return
	}
	if len(s.Partial) == 0 {
		s.plain(r, out)
		return
	}
	target := prefix
	if len(s.Partial) == 1 && r == '/' || len(s.Partial) > 1 && s.Partial[1] == '/' {
		target = closePrefix
	}
	if n := len(s.Partial); n < len(target) {
		if r == rune(target[n]) {
			s.Partial = append(s.Partial, byte(r))
			if target == closePrefix && len(s.Partial) == len(closePrefix) {
				// Presentation directives are self-closing. Consume stray closers
				// without creating a second slot or exposing their attributes.
				s.Partial, s.ClosingTag, s.HiddenBytes = nil, true, len(closePrefix)
			}
			return
		}
		out.text.Write(s.Partial)
		s.Partial = nil
		s.plain(r, out)
		return
	}
	if len(s.Partial)+utf8.RuneLen(r) > maxTagBytes {
		s.Partial, s.Discard = nil, true
		if s.Kind == "" {
			s.skeleton("unknown", out)
		}
		s.consume(r, out)
		return
	}
	s.Partial = utf8.AppendRune(s.Partial, r)
	if s.Kind == "" {
		if kind := skeletonKind(string(s.Partial[len(prefix):])); kind != "" {
			s.skeleton(kind, out)
		}
	}
	if s.Quote != 0 {
		if s.Quote == r {
			s.Quote = 0
		}
		return
	}
	switch r {
	case '\'', '"':
		s.Quote = r
	case '>':
		s.complete(parseTag(s.Partial), out)
	}
}

func (s *lexerState) plain(r rune, out *output) {
	literal := s.Markdown.consume(r)
	if r == '<' && !literal {
		s.Partial = []byte{'<'}
		return
	}
	out.text.WriteRune(r)
}

func (l *Lexer) Finish() []Token {
	var out output
	s := &l.state
	if s.Finished {
		return nil
	}
	s.Finished = true
	if len(s.UTF8Tail) > 0 {
		s.consume(utf8.RuneError, &out)
		s.UTF8Tail = nil
	}
	switch {
	case s.Discard || s.ClosingTag || bytes.HasPrefix(s.Partial, []byte(prefix)):
		s.complete(nil, &out)
	case len(s.Partial) > 0:
		out.text.Write(s.Partial)
		s.Partial = nil
	}
	out.flush()
	return out.tokens
}

// parseTag accepts only self-closing, unnamespaced elements and a small,
// element-specific vocabulary. No model-supplied URL or HTML enters a slot.
func parseTag(raw []byte) *ParsedTag {
	if !bytes.HasSuffix(raw, []byte("/>")) {
		return nil
	}
	d := xml.NewDecoder(bytes.NewReader(raw))
	t, err := d.Token()
	start, ok := t.(xml.StartElement)
	if err != nil || !ok || start.Name.Space != "" {
		return nil
	}
	end, err := d.Token()
	if ee, ok := end.(xml.EndElement); err != nil || !ok || ee.Name != start.Name {
		return nil
	}
	if _, err = d.Token(); err != io.EOF {
		return nil
	}
	a := make(map[string]string, len(start.Attr))
	for _, attr := range start.Attr {
		k, v := attr.Name.Local, attr.Value
		if _, duplicate := a[k]; duplicate || attr.Name.Space != "" || HasTransientCredential(v) || len(v) > 1024 || strings.ContainsFunc(v, unicode.IsControl) {
			return nil
		}
		a[k] = v
	}
	tag := &ParsedTag{Kind: strings.TrimPrefix(start.Name.Local, "lamp-")}
	var optional string
	switch tag.Kind {
	case "canvas":
		rev, err := strconv.ParseUint(a["revision"], 10, 31)
		if err != nil || rev == 0 || strconv.FormatUint(rev, 10) != a["revision"] || !identifier(a["id"]) {
			return nil
		}
		tag.ID = a["id"]
		tag.Revision = int(rev)
	case "media":
		tag.ID, tag.MediaKind, tag.Caption = a["id"], a["kind"], a["caption"]
		if !identifier(tag.ID) || tag.MediaKind != "image" && tag.MediaKind != "video" && tag.MediaKind != "audio" {
			return nil
		}
		optional = "caption"
	case "file":
		tag.ID, tag.Format, tag.Title = a["id"], a["format"], a["title"]
		if !identifier(tag.ID) || tag.Format != "pdf" && tag.Format != "csv" && tag.Format != "xlsx" && tag.Format != "zip" {
			return nil
		}
		optional = "title"
	case "card":
		tag.Type, tag.Ref, tag.Title = a["type"], a["ref"], a["title"]
		if !identifier(tag.Type) || !identifier(tag.Ref) {
			return nil
		}
		optional = "title"
	case "item-card":
		if len(a) != 1 || !identifier(a["id"]) {
			return nil
		}
		return &ParsedTag{Kind: "card", Type: "entity-detail", Ref: a["id"]}
	default:
		return nil
	}
	delete(a, optional)
	if len(a) != 2 {
		return nil
	}
	return tag
}

func identifier(v string) bool {
	if len(v) == 0 || len(v) > 256 || v == "." || v == ".." {
		return false
	}
	for _, c := range v {
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.' || c == ':' {
			continue
		}
		return false
	}
	return true
}
