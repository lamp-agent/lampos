package boundary

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/santhosh-tekuri/jsonschema/v5"
)

const (
	MaxToolArgumentBytes     = 4 << 20
	maxSchemaBytes           = 1 << 20
	maxJSONDepth             = 64
	maxJSONTokens            = 65536
	MaxIdenticalToolFailures = 2
)

var (
	ErrToolArguments = fmt.Errorf("%w: invalid tool arguments", api.ErrInvalid)
	ErrToolSchema    = fmt.Errorf("%w: invalid tool schema", api.ErrInvalid)
)

// ModelOutputCodec caches constraints by their content. Its zero value is
// ready for concurrent use. Arguments and authorization never enter the cache.
type ModelOutputCodec struct {
	mu          sync.Mutex
	schemas     map[[sha256.Size]byte]*jsonschema.Schema
	cachedBytes int
}

func (c *ModelOutputCodec) schema(raw json.RawMessage) (*jsonschema.Schema, error) {
	if len(raw) == 0 || len(raw) > maxSchemaBytes {
		return nil, ErrToolSchema
	}
	key := sha256.Sum256(raw)
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.schemas[key]; s != nil {
		return s, nil
	}
	if _, err := parseJSON(raw); err != nil {
		return nil, ErrToolSchema
	}
	compiler := jsonschema.NewCompiler()
	compiler.LoadURL = func(string) (io.ReadCloser, error) { return nil, ErrToolSchema }
	const uri = "https://schema.invalid/lamp-tool.json"
	if err := compiler.AddResource(uri, bytes.NewReader(raw)); err != nil {
		return nil, ErrToolSchema
	}
	s, err := compiler.Compile(uri)
	if err != nil {
		return nil, ErrToolSchema
	}
	if c.schemas == nil || len(c.schemas) >= 256 || c.cachedBytes+len(raw) > 8<<20 {
		c.schemas = make(map[[sha256.Size]byte]*jsonschema.Schema)
		c.cachedBytes = 0
	}
	c.schemas[key] = s
	c.cachedBytes += len(raw)
	return s, nil
}

func (c *ModelOutputCodec) ValidateDefinition(schema json.RawMessage) error {
	_, err := c.schema(schema)
	return err
}

func (c *ModelOutputCodec) checked(schema json.RawMessage, raw []byte) (map[string]any, error) {
	if len(raw) > MaxToolArgumentBytes {
		return nil, ErrToolArguments
	}
	obj, err := parseObject(raw)
	if err != nil {
		return nil, err
	}
	s, err := c.schema(schema)
	if err != nil {
		return nil, err
	}
	if err := s.Validate(obj); err != nil {
		return nil, ErrToolArguments
	}
	return obj, nil
}

// Validate checks an already-structured invocation, including edited human
// approvals and nested calls. It accepts no model-formatting repairs.
func (c *ModelOutputCodec) Validate(schema json.RawMessage, raw []byte) error {
	_, err := c.checked(schema, raw)
	return err
}

// Coerce accepts one JSON argument object, optionally surrounded by one
// Markdown JSON fence. It removes trailing collection commas, validates the
// resulting values, and returns deterministic JSON for the dispatch journal.
func (c *ModelOutputCodec) Coerce(schema json.RawMessage, raw string) (json.RawMessage, error) {
	clean, err := unwrapArguments(raw)
	if err != nil {
		return nil, err
	}
	obj, err := c.checked(schema, clean)
	if err != nil {
		return nil, err
	}
	return encodeObject(obj)
}

func encodeObject(obj map[string]any) (json.RawMessage, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(obj); err != nil || buf.Len()-1 > MaxToolArgumentBytes {
		return nil, ErrToolArguments
	}
	return buf.Bytes()[:buf.Len()-1], nil
}

func jsonSpace(ch byte) bool { return ch == ' ' || ch == '\n' || ch == '\t' || ch == '\r' }

func unwrapArguments(raw string) ([]byte, error) {
	if len(raw) > MaxToolArgumentBytes {
		return nil, ErrToolArguments
	}
	raw = strings.Trim(raw, " \n\r\t")
	const fence = "```"
	if strings.HasPrefix(raw, fence) {
		line, body, ok := strings.Cut(raw, "\n")
		label := strings.TrimSpace(line[len(fence):])
		last := strings.LastIndexByte(body, '\n')
		if !ok || (label != "" && !strings.EqualFold(label, "json")) || last < 0 || strings.TrimSpace(body[last+1:]) != fence {
			return nil, ErrToolArguments
		}
		raw = body[:last]
	}
	b := []byte(raw)
	quoted, escaped := false, false
	var prev byte
	for i, ch := range b {
		if quoted {
			switch {
			case escaped:
				escaped = false
			case ch == '\\':
				escaped = true
			case ch == '"':
				quoted = false
				prev = ch
			}
			continue
		}
		if jsonSpace(ch) {
			continue
		}
		if ch == '"' {
			quoted = true
		} else if ch == ',' && prev != ',' && prev != ':' && prev != '{' && prev != '[' {
			end := i + 1
			for end < len(b) && jsonSpace(b[end]) {
				end++
			}
			if end < len(b) && (b[end] == ']' || b[end] == '}') {
				b[i] = ' '
			}
		}
		prev = ch
	}
	return b, nil
}

func parseObject(raw []byte) (map[string]any, error) {
	raw = bytes.Trim(raw, " \r\n\t")
	if len(raw) == 0 || raw[0] != '{' {
		return nil, ErrToolArguments
	}
	v, err := parseJSON(raw)
	if err != nil {
		return nil, err
	}
	return v.(map[string]any), nil
}

func parseJSON(raw []byte) (any, error) {
	if !utf8.Valid(raw) || !validEscapedRunes(raw) {
		return nil, ErrToolArguments
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	tokens := maxJSONTokens
	value, err := readJSONValue(dec, 0, &tokens)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, ErrToolArguments
	}
	return value, nil
}

// encoding/json substitutes U+FFFD for unpaired UTF-16 surrogates. Such a
// substitution would change a model-proposed path or identifier silently.
func validEscapedRunes(raw []byte) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if i >= len(raw) || raw[i] != 'u' {
			continue
		}
		if i+4 >= len(raw) {
			return false
		}
		n, err := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		if err != nil {
			return false
		}
		i += 4
		if n >= 0xdc00 && n <= 0xdfff {
			return false
		}
		if n >= 0xd800 && n <= 0xdbff {
			if len(raw)-i <= 6 || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return false
			}
			low, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
			if err != nil || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}

// Decode each value exactly once. Duplicate member names are ambiguous at a
// tool boundary, including names that differ only in their JSON escaping.
func readJSONValue(dec *json.Decoder, depth int, remaining *int) (any, error) {
	if depth > maxJSONDepth || *remaining <= 0 {
		return nil, ErrToolArguments
	}
	*remaining--
	t, err := dec.Token()
	if err != nil {
		return nil, ErrToolArguments
	}
	// The validator implements numeric bounds using arbitrary precision
	// arithmetic. Bound its working set as well as the input representation.
	if n, ok := t.(json.Number); ok {
		if len(n) > 1024 {
			return nil, ErrToolArguments
		}
		if exp := strings.IndexAny(string(n), "eE"); exp >= 0 {
			e, err := strconv.ParseInt(string(n)[exp+1:], 10, 32)
			if err != nil || e < -4096 || e > 4096 {
				return nil, ErrToolArguments
			}
		}
	}
	switch t {
	case json.Delim('{'):
		v := make(map[string]any)
		for dec.More() {
			key, err := dec.Token()
			k, ok := key.(string)
			if err != nil || !ok {
				return nil, ErrToolArguments
			}
			if _, exists := v[k]; exists {
				return nil, ErrToolArguments
			}
			v[k], err = readJSONValue(dec, depth+1, remaining)
			if err != nil {
				return nil, err
			}
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim('}') {
			return nil, ErrToolArguments
		}
		return v, nil
	case json.Delim('['):
		v := []any{}
		for dec.More() {
			el, err := readJSONValue(dec, depth+1, remaining)
			if err != nil {
				return nil, err
			}
			v = append(v, el)
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim(']') {
			return nil, ErrToolArguments
		}
		return v, nil
	default:
		return t, nil
	}
}

// ToolFailureStreak is checkpointed by the run owner in model call order.
// It retains a digest of the invocation and no caller-supplied content.
type ToolFailureStreak struct {
	Fingerprint      string `json:"fingerprint,omitempty"`
	Count            int    `json:"count,omitempty"`
	Consecutive      int    `json:"consecutive,omitempty"`
	trackConsecutive bool
}

// TrackConsecutive includes failures whose tool names or arguments differ.
func (s *ToolFailureStreak) TrackConsecutive() { s.trackConsecutive = true }

func (s ToolFailureStreak) IsZero() bool {
	return s.Fingerprint == "" && s.Count == 0 && s.Consecutive == 0
}

func (s *ToolFailureStreak) Record(name, args string, failed bool) bool {
	if !failed {
		*s = ToolFailureStreak{trackConsecutive: s.trackConsecutive}
		return false
	}
	if s.trackConsecutive {
		s.Consecutive = min(max(s.Consecutive, s.Count)+1, MaxIdenticalToolFailures)
	}
	h := sha256.New()
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(name))))
	writeString := func(s string) {
		for len(s) > 0 {
			n := min(4096, len(s))
			_, _ = io.WriteString(h, s[:n])
			s = s[n:]
		}
	}
	writeString(name)
	if clean, err := unwrapArguments(args); err == nil {
		if obj, err := parseObject(clean); err == nil {
			if canonical, err := encodeObject(obj); err == nil {
				args = string(canonical)
			}
		}
	}
	writeString(strings.TrimSpace(args))
	key := hex.EncodeToString(h.Sum(nil))
	if s.Fingerprint != key {
		s.Fingerprint, s.Count = key, 0
	}
	if s.Count < MaxIdenticalToolFailures {
		s.Count++
	}
	return s.Count >= MaxIdenticalToolFailures
}
