package api

import (
	"bytes"
	"encoding/json"
	"math/big"
	"strings"
)

// CanonicalApprovalArguments returns a deterministic JSON object for an
// approval comparison or nil for invalid arguments. PostgreSQL jsonb can
// change key order and decimal spelling. Preserve every significant digit,
// including integer identifiers beyond the exact range of float64.
func CanonicalApprovalArguments(raw []byte) []byte {
	if !json.Valid(raw) {
		return nil
	}
	var value map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil || value == nil {
		return nil
	}
	out, _ := json.Marshal(normalizeJSONNumbers(value))
	return out
}

func normalizeJSONNumbers(value any) any {
	switch n := value.(type) {
	case map[string]any:
		for k, v := range n {
			n[k] = normalizeJSONNumbers(v)
		}
	case []any:
		for i, v := range n {
			n[i] = normalizeJSONNumbers(v)
		}
	case json.Number:
		raw := string(n)
		negative := strings.HasPrefix(raw, "-")
		raw = strings.TrimPrefix(raw, "-")
		var power big.Int
		if i := strings.IndexAny(raw, "eE"); i >= 0 {
			power.SetString(raw[i+1:], 10)
			raw = raw[:i]
		}
		integer, fraction, _ := strings.Cut(raw, ".")
		digits := strings.TrimLeft(integer+fraction, "0")
		if digits == "" {
			return json.Number("0")
		}
		mantissa := strings.TrimRight(digits, "0")
		power.Add(&power, big.NewInt(int64(len(digits)-len(mantissa)-len(fraction))))
		if negative {
			mantissa = "-" + mantissa
		}
		if power.Sign() == 0 {
			return json.Number(mantissa)
		}
		return json.Number(mantissa + "e" + power.String())
	}
	return value
}
