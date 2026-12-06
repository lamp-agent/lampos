//go:build linux

package evolved

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

var errSkillJSON = errors.New("invalid skill JSON value")

func decodeSkillJSON(raw []byte) (any, error) {
	if !utf8.Valid(raw) || !validSkillJSONSurrogates(raw) {
		return nil, errSkillJSON
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	value, err := skillJSONValue(decoder, 0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, errSkillJSON
	}
	return value, nil
}

// encoding/json replaces lone escaped surrogates with U+FFFD. Reject them
// before decoding so that distinct malformed results cannot compare equal.
func validSkillJSONSurrogates(raw []byte) bool {
	for i := 0; i+1 < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		if i+4 >= len(raw) {
			return false
		}
		unit, err := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		if err != nil || unit >= 0xdc00 && unit <= 0xdfff {
			return false
		}
		i += 4
		if unit >= 0xd800 && unit <= 0xdbff {
			if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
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

func skillJSONValue(d *json.Decoder, depth int) (any, error) {
	if depth > 64 {
		return nil, errSkillJSON
	}
	token, err := d.Token()
	if err != nil {
		return nil, errSkillJSON
	}
	switch token := token.(type) {
	case json.Number:
		return canonicalSkillNumber(token)
	case json.Delim:
		var value any
		var close json.Delim
		switch token {
		case '{':
			object := map[string]any{}
			for d.More() {
				key, err := d.Token()
				name, ok := key.(string)
				if _, duplicate := object[name]; err != nil || !ok || duplicate {
					return nil, errSkillJSON
				}
				item, err := skillJSONValue(d, depth+1)
				if err != nil {
					return nil, err
				}
				object[name] = item
			}
			value, close = object, '}'
		case '[':
			array := []any{}
			for d.More() {
				item, err := skillJSONValue(d, depth+1)
				if err != nil {
					return nil, err
				}
				array = append(array, item)
			}
			value, close = array, ']'
		default:
			return nil, errSkillJSON
		}
		if end, err := d.Token(); err != nil || end != close {
			return nil, errSkillJSON
		}
		return value, nil
	default:
		return token, nil
	}
}

// Compare decimal numbers exactly without rounding through float64 or
// allocating large rationals for large exponents in untrusted output.
func canonicalSkillNumber(n json.Number) (json.Number, error) {
	s := string(n)
	coefficient := s
	var exponent int64
	if start := strings.IndexAny(s, "eE"); start >= 0 {
		coefficient = s[:start]
		var err error
		exponent, err = strconv.ParseInt(s[start+1:], 10, 32)
		if err != nil {
			return "", errSkillJSON
		}
	}
	sign := ""
	if unsigned, neg := strings.CutPrefix(coefficient, "-"); neg {
		sign, coefficient = "-", unsigned
	}
	if whole, fractional, ok := strings.Cut(coefficient, "."); ok {
		coefficient = whole + fractional
		exponent -= int64(len(fractional))
	}
	coefficient = strings.TrimLeft(coefficient, "0")
	if coefficient == "" {
		return "0", nil
	}
	digits := strings.TrimRight(coefficient, "0")
	exponent += int64(len(coefficient) - len(digits))
	return json.Number(sign + digits + "e" + strconv.FormatInt(exponent, 10)), nil
}
