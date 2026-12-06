package speculative

import (
	"crypto/sha256"
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"
)

// Keep number lexemes exact: decoding a large identifier through float64 can
// make two distinct reads share a cache entry. Marshal sorts object keys.
func argumentHash(raw string) ([sha256.Size]byte, bool) {
	if len(raw) > 64<<10 || !utf8.ValidString(raw) {
		return [sha256.Size]byte{}, false
	}
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	v, ok := readValue(d, 0)
	if _, object := v.(map[string]any); !ok || !object {
		return [sha256.Size]byte{}, false
	}
	if _, err := d.Token(); err != io.EOF {
		return [sha256.Size]byte{}, false
	}
	canonical, err := json.Marshal(v)
	return sha256.Sum256(canonical), err == nil
}

// Ambiguous keys (including case aliases when decoded into Go structs)
// or malformed Unicode must fall back to normal validation and dispatch.
func readValue(d *json.Decoder, depth int) (any, bool) {
	if depth > 32 {
		return nil, false
	}
	token, err := d.Token()
	if err != nil {
		return nil, false
	}
	switch token {
	case json.Delim('{'):
		obj := make(map[string]any)
		keys := make(map[string]bool)
		for d.More() {
			k, err := d.Token()
			key, ok := k.(string)
			folded := strings.ToUpper(key)
			if err != nil || !ok || keys[folded] || strings.ContainsRune(key, utf8.RuneError) {
				return nil, false
			}
			keys[folded] = true
			v, ok := readValue(d, depth+1)
			if !ok {
				return nil, false
			}
			obj[key] = v
		}
		end, err := d.Token()
		return obj, err == nil && end == json.Delim('}')
	case json.Delim('['):
		list := make([]any, 0)
		for d.More() {
			v, ok := readValue(d, depth+1)
			if !ok {
				return nil, false
			}
			list = append(list, v)
		}
		end, err := d.Token()
		return list, err == nil && end == json.Delim(']')
	default:
		s, _ := token.(string)
		return token, !strings.ContainsRune(s, utf8.RuneError)
	}
}
