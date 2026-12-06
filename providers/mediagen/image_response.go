package mediagen

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
)

// Image providers put the result inside a JSON string. Tokenize metadata using
// encoding/json, then decode the string from the socket as the artifact store
// reads. Only metadata and a small base64 decoder buffer are held in memory.
func imageResponse(resp *http.Response) (io.ReadCloser, string, error) {
	limit := int64(base64.StdEncoding.EncodedLen(maxImage) + maxJobJSON)
	if resp.ContentLength > limit {
		return nil, "", errSize
	}
	wire := &cappedReader{resp.Body, limit}
	d := json.NewDecoder(&cappedReader{wire, maxJobJSON})
	if !delim(d, '{') {
		return nil, "", errResponse
	}
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return nil, "", errResponse
		}
		if key == "data" {
			break
		}
		var skip json.RawMessage
		if d.Decode(&skip) != nil {
			return nil, "", errResponse
		}
	}
	if !delim(d, '[') || !delim(d, '{') {
		return nil, "", errResponse
	}
	var location string
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return nil, "", errResponse
		}
		switch key {
		case "b64_json":
			// Buffered returns bytes read ahead by the standard decoder. The
			// colon following this key has not been consumed.
			b := bufio.NewReader(io.MultiReader(d.Buffered(), wire))
			if nextJSONByte(b) != ':' {
				return nil, "", errResponse
			}
			switch nextJSONByte(b) {
			case '"':
				first, err := b.Peek(1)
				if err != nil {
					return nil, "", errResponse
				}
				if first[0] != '"' {
					if location != "" {
						return nil, "", errResponse
					}
					src := &base64JSONString{reader: b}
					return stream{base64.NewDecoder(base64.StdEncoding.Strict(), src), resp.Body.Close}, "", nil
				}
				b.Discard(1)
			case 'n':
				var word [3]byte
				if _, err := io.ReadFull(b, word[:]); err != nil || string(word[:]) != "ull" {
					return nil, "", errResponse
				}
			default:
				return nil, "", errResponse
			}
			tail, err := imageTail(b)
			if err != nil || location != "" && tail != "" {
				return nil, "", errResponse
			}
			if location == "" {
				location = tail
			}
			if location == "" {
				return nil, "", errResponse
			}
			return nil, location, nil
		case "url":
			if d.Decode(&location) != nil {
				return nil, "", errResponse
			}
		default:
			var skip json.RawMessage
			if d.Decode(&skip) != nil {
				return nil, "", errResponse
			}
		}
	}
	if location == "" || !delim(d, '}') || !delim(d, ']') {
		return nil, "", errResponse
	}
	for d.More() {
		key, err := d.Token()
		var skip json.RawMessage
		if err != nil || key == "data" || d.Decode(&skip) != nil {
			return nil, "", errResponse
		}
	}
	if !delim(d, '}') {
		return nil, "", errResponse
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, "", errResponse
	}
	return nil, location, nil
}

func delim(d *json.Decoder, want json.Delim) bool {
	v, err := d.Token()
	return err == nil && v == want
}

func nextJSONByte(b *bufio.Reader) byte {
	for range maxJobJSON {
		ch, err := b.ReadByte()
		if err != nil {
			return 0
		}
		if ch != ' ' && ch != '\r' && ch != '\n' && ch != '\t' {
			return ch
		}
	}
	return 0
}

// Reconstruct the already parsed structural prefix with a sentinel. This lets
// encoding/json verify all trailing metadata, array cardinality and closing
// delimiters before a consumer can successfully commit the streamed artifact.
func imageTail(r io.Reader) (string, error) {
	const prefix = `{"data":[{"b64_json":"streamed"`
	data, err := io.ReadAll(io.LimitReader(r, maxJobJSON+1))
	if err != nil || len(data) > maxJobJSON {
		return "", errResponse
	}
	var doc struct {
		Data []struct {
			B64 string `json:"b64_json"`
			URL string `json:"url"`
		} `json:"data"`
	}
	if json.Unmarshal(append([]byte(prefix), data...), &doc) != nil || len(doc.Data) != 1 || doc.Data[0].B64 != "streamed" {
		return "", errResponse
	}
	return doc.Data[0].URL, nil
}

type base64JSONString struct {
	reader  *bufio.Reader
	done    bool
	padding int
}

func (s *base64JSONString) Read(dst []byte) (int, error) {
	if s.done {
		return 0, io.EOF
	}
	for i := range dst {
		ch, err := s.reader.ReadByte()
		if err != nil {
			return i, errResponse
		}
		switch ch {
		case '"':
			s.done = true
			location, err := imageTail(s.reader)
			if err != nil || location != "" {
				return i, errResponse
			}
			return i, io.EOF
		case '\\':
			ch, err = s.reader.ReadByte()
			if err != nil {
				return i, errResponse
			}
			switch ch {
			case '/':
			case 'n':
				ch = '\n'
			case 'r':
				ch = '\r'
			case 'u':
				var hex [4]byte
				if _, err = io.ReadFull(s.reader, hex[:]); err != nil {
					return i, errResponse
				}
				n, e := strconv.ParseUint(string(hex[:]), 16, 8)
				if e != nil || n > 127 {
					return i, errResponse
				}
				ch = byte(n)
			default:
				return i, errResponse
			}
		default:
			if ch < 32 {
				return i, errResponse
			}
		}
		if ch == '=' {
			s.padding++
			if s.padding > 2 {
				return i, errResponse
			}
		} else if s.padding > 0 && ch != '\r' && ch != '\n' {
			return i, errResponse
		}
		dst[i] = ch
	}
	return len(dst), nil
}
