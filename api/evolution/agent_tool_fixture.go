package evolution

import (
	"encoding/json"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

const maxToolFixtures = 8

// AgentToolFixture is a single-use response for a specific offline tool call.
// Keep the original JSON strings intact for the immutable suite digest.
// Stage is local to a user turn. Omission preserves unordered matching.
type AgentToolFixture struct {
	Turn      int    `json:"turn"`
	Stage     int    `json:"stage,omitempty"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
	Result    string `json:"result"`
}

// HasToolStages reports whether any turn requires staged tool execution.
func HasToolStages(fixtures []AgentToolFixture) bool {
	for _, f := range fixtures {
		if f.Stage != 0 {
			return true
		}
	}
	return false
}

// This matches the name grammar in api.ValidateRemoteToolSpec. The trial
// environment also verifies the name against the pinned Agent publication.
var fixtureToolName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]{0,63}$`)

// Matches compares JSON values, not their presentation or a float64 projection.
// The caller checks stage eligibility and consumes each match once.
func (f AgentToolFixture) Matches(turn int, name, arguments string) bool {
	if f.Turn != turn || turn < 1 || turn > 4 || f.Name != name || !fixtureToolName.MatchString(name) {
		return false
	}
	want, ok := fixtureObject(f.Arguments, 4096)
	if !ok {
		return false
	}
	got, ok := fixtureObject(arguments, 4096)
	return ok && got == want
}

// ValidateToolFixtures distinguishes an absent fixture list from an explicitly
// empty one. Calls within a stage (or an unordered turn) may run in parallel,
// so a call signature must be unique there. Later stages may read it again.
func ValidateToolFixtures(fixtures []AgentToolFixture, turns int) error {
	if turns < 1 || turns > 4 || fixtures != nil && (len(fixtures) == 0 || len(fixtures) > maxToolFixtures) {
		return api.ErrInvalid
	}
	type signature struct {
		turn, stage     int
		name, arguments string
	}
	seen := make(map[signature]bool, len(fixtures))
	var turn, stage int
	for _, fixture := range fixtures {
		if fixture.Turn < 1 || fixture.Turn < turn || fixture.Turn > turns || !fixtureToolName.MatchString(fixture.Name) {
			return api.ErrInvalid
		}
		if fixture.Turn != turn {
			// Each turn starts either unordered (0) or at stage 1.
			if fixture.Stage != 0 && fixture.Stage != 1 {
				return api.ErrInvalid
			}
		} else if fixture.Stage != stage && (stage == 0 || fixture.Stage != stage+1) {
			return api.ErrInvalid
		}
		args, ok := fixtureObject(fixture.Arguments, 4096)
		key := signature{fixture.Turn, fixture.Stage, fixture.Name, args}
		if !ok || seen[key] {
			return api.ErrInvalid
		}
		if !validFixtureObject(fixture.Result, 8192) {
			return api.ErrInvalid
		}
		seen[key] = true
		turn, stage = fixture.Turn, fixture.Stage
	}
	return nil
}

func fixtureObject(raw string, limit int) (string, bool) {
	if !validFixtureObject(raw, limit) {
		return "", false
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var value map[string]any
	if err := decoder.Decode(&value); err != nil {
		return "", false
	}
	// Marshal sorts object keys and preserves array order and JSON number types.
	canonical, err := json.Marshal(normalizeFixtureNumbers(value))
	return string(canonical), err == nil
}

func validFixtureObject(raw string, limit int) bool {
	return len(raw) <= limit && strings.HasPrefix(strings.TrimLeft(raw, " \t\r\n"), "{") && strictDocument(raw)
}

// json.Valid handles the grammar. Scan only container boundaries and object
// keys. In particular a large array in a result needs no materialized values,
// and token-by-token decoding would allocate for every scalar in it.
func strictDocument(raw string) bool {
	return scanDocument(raw, nil)
}

func scanDocument(raw string, validKey func(string, int) bool) bool {
	if !utf8.ValidString(raw) || !json.Valid([]byte(raw)) || !validSurrogates(raw) {
		return false
	}
	var keys [32]map[string]bool
	depth := 0
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case '{', '[':
			if depth == len(keys) {
				return false
			}
			keys[depth] = nil
			depth++
		case '}', ']':
			depth--
		case '"':
			start := i
			// The validated string has a closing quote. Escaped delimiters
			// and quotes are data, never a new container or key.
			for i++; raw[i] != '"'; i++ {
				if raw[i] == '\\' {
					i++
				}
			}
			if !strings.HasPrefix(strings.TrimLeft(raw[i+1:], " \t\r\n"), ":") {
				continue
			}
			name := raw[start+1 : i]
			if strings.ContainsRune(name, '\\') {
				if json.Unmarshal([]byte(raw[start:i+1]), &name) != nil {
					return false
				}
			}
			if keys[depth-1] == nil {
				keys[depth-1] = make(map[string]bool)
			}
			if keys[depth-1][name] || validKey != nil && !validKey(name, depth) {
				return false
			}
			keys[depth-1][name] = true
		}
	}
	return true
}

func normalizeFixtureNumbers(value any) any {
	switch v := value.(type) {
	case map[string]any:
		for key, item := range v {
			v[key] = normalizeFixtureNumbers(item)
		}
	case []any:
		for i, item := range v {
			v[i] = normalizeFixtureNumbers(item)
		}
	case json.Number:
		return canonicalNumber(v)
	}
	return value
}

// EqualJSONNumbers compares two JSON number tokens within the answer budget.
// Exact comparison can handle any exponent that fits in the token, even when
// it is too large to represent as a machine integer.
func EqualJSONNumbers(a, b json.Number) bool {
	valid := func(n json.Number) bool {
		if len(n) == 0 || len(n) > 4096 {
			return false
		}
		first, last := n[0], n[len(n)-1]
		return (first == '-' || first >= '0' && first <= '9') && last >= '0' && last <= '9' && json.Valid([]byte(n))
	}
	return valid(a) && valid(b) && (a == b || canonicalNumber(a) == canonicalNumber(b))
}

// Canonicalize the decimal coefficient and exponent independently. Expanding
// ten to an input exponent can exhaust memory even for a short JSON number.
func canonicalNumber(number json.Number) json.Number {
	mantissa := string(number)
	var exponent big.Int
	if i := strings.IndexAny(mantissa, "eE"); i >= 0 {
		exponent.SetString(mantissa[i+1:], 10)
		mantissa = mantissa[:i]
	}
	coefficient, negative := strings.CutPrefix(mantissa, "-")
	whole, fraction, _ := strings.Cut(coefficient, ".")
	digits := strings.TrimLeft(whole+fraction, "0")
	if digits == "" {
		return "0"
	}
	significant := strings.TrimRight(digits, "0")
	exponent.Add(&exponent, big.NewInt(int64(len(digits)-len(significant)-len(fraction))))
	if negative {
		significant = "-" + significant
	}
	return json.Number(significant + "e" + exponent.String())
}

// encoding/json silently replaces unpaired surrogate escapes with U+FFFD.
// Check each escape after json.Valid has verified its syntax and length.
func validSurrogates(raw string) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		code, _ := strconv.ParseUint(raw[i+1:i+5], 16, 16)
		i += 4
		if code < 0xd800 || code > 0xdfff {
			continue
		}
		if code > 0xdbff || !strings.HasPrefix(raw[i+1:], `\u`) {
			return false
		}
		low, _ := strconv.ParseUint(raw[i+3:i+7], 16, 16)
		if low < 0xdc00 || low > 0xdfff {
			return false
		}
		i += 6
	}
	return true
}
