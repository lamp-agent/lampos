package mutator

import (
	"errors"
	"slices"
	"strings"
	"unicode/utf8"
)

const maxSkillScriptBytes = 16 << 10

const skillModules = "json sys re math statistics datetime collections itertools functools decimal fractions csv io hashlib base64 unicodedata string textwrap"

var pythonSkillModules = strings.Fields(skillModules)

var forbiddenSkillNames = strings.Fields(`
	os subprocess socket urllib http requests ctypes importlib builtins sysconfig
	eval exec compile open pathlib shutil tempfile pickle marshal
	getattr setattr delattr hasattr globals locals vars dir breakpoint help quit exit
	id hash memoryview type object super staticmethod classmethod property
	class del yield async await global nonlocal
`)

// Limit public attributes as well as imports. A public module attribute may
// expose an implementation dependency, and generic formatting can resolve
// attributes that are absent from the source tokens.
var skillAttributes = strings.Fields(`
	load loads dump dumps JSONDecodeError JSONEncoder JSONDecoder
	match fullmatch search findall finditer split sub subn escape purge
	A ASCII I IGNORECASE M MULTILINE S DOTALL X VERBOSE U UNICODE
	group groups groupdict start end span pattern flags
	ceil floor trunc fabs factorial gcd lcm isqrt comb perm prod fsum sqrt exp exp2 expm1
	log log2 log10 log1p hypot dist copysign isclose isfinite isinf isnan frexp ldexp
	sin cos tan asin acos atan atan2 radians degrees sinh cosh tanh pi e tau inf nan
	fmod remainder modf pow nextafter ulp
	mean fmean geometric_mean harmonic_mean median median_low median_high median_grouped
	mode multimode quantiles pstdev pvariance stdev variance correlation covariance linear_regression
	date datetime time timedelta timezone UTC fromisoformat fromordinal strptime strftime
	isoformat replace weekday isoweekday isocalendar toordinal date time timetz astimezone
	utcoffset dst tzname total_seconds year month day hour minute second microsecond tzinfo fold
	Counter defaultdict deque OrderedDict namedtuple ChainMap UserDict UserList UserString
	most_common elements subtract total appendleft popleft extendleft rotate maxlen
	accumulate batched chain combinations combinations_with_replacement compress count
	cycle dropwhile filterfalse groupby islice pairwise permutations product repeat starmap takewhile tee zip_longest from_iterable
	cache lru_cache reduce partial partialmethod cmp_to_key wraps
	Decimal Context localcontext getcontext setcontext ROUND_HALF_EVEN ROUND_HALF_UP ROUND_DOWN
	quantize normalize is_finite is_nan is_infinite as_tuple as_integer_ratio to_integral_value
	Fraction numerator denominator limit_denominator from_float from_decimal
	reader writer DictReader DictWriter writerow writerows writeheader fieldnames line_num
	QUOTE_MINIMAL QUOTE_ALL QUOTE_NONNUMERIC QUOTE_NONE
	StringIO BytesIO getvalue seek tell read readline readlines write writelines flush buffer
	sha1 sha224 sha256 sha384 sha512 sha3_224 sha3_256 sha3_384 sha3_512 blake2b blake2s
	md5 update digest hexdigest digest_size block_size
	b64encode b64decode standard_b64encode standard_b64decode urlsafe_b64encode urlsafe_b64decode
	b32encode b32decode b16encode b16decode b85encode b85decode a85encode a85decode
	name lookup decimal digit numeric category bidirectional combining east_asian_width mirrored
	ascii_letters ascii_lowercase ascii_uppercase digits hexdigits octdigits punctuation printable whitespace
	Template substitute safe_substitute capwords wrap fill shorten dedent indent
	append clear copy extend index insert pop remove reverse sort
	get items keys popitem setdefault values fromkeys
	add discard difference difference_update intersection intersection_update isdisjoint
	issubset issuperset symmetric_difference symmetric_difference_update union
	capitalize casefold center endswith expandtabs find index isalnum isalpha isascii isdecimal
	isdigit isidentifier islower isnumeric isprintable isspace istitle isupper join ljust lower
	lstrip maketrans partition removeprefix removesuffix rfind rindex rjust rpartition rsplit
	rstrip splitlines startswith strip swapcase title translate upper zfill encode decode hex fromhex
`)

// LintSkillScript applies a fail-closed lexical policy before any generated
// Python is sent to the sandbox. The sandbox parses Python and remains the
// execution boundary. This deliberately excludes reflective language features
// and accepts only the public data operations listed above.
func LintSkillScript(script string) error {
	if len(script) > maxSkillScriptBytes || strings.TrimSpace(script) == "" || !utf8.ValidString(script) || strings.ContainsRune(script, 0) {
		return errors.New("invalid Python skill source")
	}
	script = strings.ReplaceAll(script, "\r\n", "\n")
	if strings.ContainsRune(script, '\r') {
		return errors.New("invalid Python skill line ending")
	}
	tokens, err := skillTokens(script)
	if err != nil {
		return err
	}
	depth := 0
	for i := 0; i < len(tokens); i++ {
		t := tokens[i]
		depth += skillBracketChange(t)
		if t == "import" || t == "from" {
			n := skillImport(tokens[i:])
			if n == 0 {
				return errors.New("Python skill import outside allowlist")
			}
			i += n - 1
			continue
		}
		if t == "compile" && i >= 2 && tokens[i-1] == "." && tokens[i-2] == "re" {
			continue
		}
		if strings.HasPrefix(t, "_") || strings.Contains(t, "__") || slices.Contains(forbiddenSkillNames, t) || t == "@" || t == "\\" {
			return errors.New("Python skill identifier or syntax outside allowlist")
		}
		if t == "sys" {
			if !skillSysAccess(tokens, i, depth) {
				return errors.New("Python skill sys access outside stdio and exit")
			}
			i += 2
			continue
		}
		if i > 0 && tokens[i-1] == "." && isSkillIdentifier(t) && !slices.Contains(skillAttributes, t) {
			return errors.New("Python skill attribute outside allowlist")
		}
	}
	return nil
}

// Imports occupy a complete logical statement. Dotted paths, relative paths,
// wildcard imports and aliases of sys are excluded.
func skillImport(tokens []string) int {
	end := slices.Index(tokens, "\n")
	if end < 0 {
		end = len(tokens)
	}
	parts := tokens[:end]
	members := parts[0] == "from"
	allowed := pythonSkillModules
	if members {
		if len(parts) < 4 || parts[1] == "sys" || !slices.Contains(pythonSkillModules, parts[1]) || parts[2] != "import" {
			return 0
		}
		parts = parts[3:]
		allowed = skillAttributes
		if len(parts) >= 3 && parts[0] == "(" && parts[len(parts)-1] == ")" {
			parts = parts[1 : len(parts)-1]
			if parts[len(parts)-1] == "," {
				parts = parts[:len(parts)-1]
			}
		}
	} else {
		parts = parts[1:]
	}
	for len(parts) > 0 {
		name := parts[0]
		if !slices.Contains(allowed, name) {
			return 0
		}
		parts = parts[1:]
		if len(parts) >= 2 && parts[0] == "as" {
			alias := parts[1]
			if name == "sys" || alias == "sys" || !isSkillIdentifier(alias) || strings.HasPrefix(alias, "_") || strings.Contains(alias, "__") || slices.Contains(forbiddenSkillNames, alias) {
				return 0
			}
			parts = parts[2:]
		}
		if len(parts) == 0 {
			return end
		}
		if len(parts) < 2 || parts[0] != "," {
			return 0
		}
		parts = parts[1:]
	}
	return 0
}

func skillSysAccess(tokens []string, i, depth int) bool {
	if i > 0 && tokens[i-1] == "." || i+3 >= len(tokens) || tokens[i+1] != "." {
		return false
	}
	switch tokens[i+2] {
	case "exit":
		return tokens[i+3] == "("
	case "stdin", "stdout":
		// Attribute assignment, including annotated and augmented assignment,
		// cannot use a stdio expression as its target.
		for j, next := range tokens[i+3:] {
			if next == "\n" || next == ";" {
				break
			}
			depth += skillBracketChange(next)
			if depth == 0 && (next == ":" && j == 0 || strings.HasSuffix(next, "=") && !slices.Contains([]string{"==", "!=", "<=", ">=", ":="}, next)) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// Tokenize the policy-relevant subset. A string's content is data and cannot
// be tokenized as code. Formatted strings are excluded because their content
// can contain Python expressions.
func skillTokens(s string) ([]string, error) {
	var tokens []string
	depth := 0
	for len(s) > 0 {
		c := s[0]
		switch {
		case c == ' ' || c == '\t':
			s = s[1:]
		case c == '\n':
			if depth == 0 {
				tokens = append(tokens, "\n")
			}
			s = s[1:]
		case c == '#':
			end := strings.IndexByte(s, '\n')
			if end < 0 {
				end = len(s)
			}
			if comment := s[:end]; strings.Contains(comment, "coding:") || strings.Contains(comment, "coding=") {
				return nil, errors.New("Python skill encoding declarations are excluded")
			}
			s = s[end:]
		case c == '\'' || c == '"':
			end := skillStringEnd(s)
			if end == 0 {
				return nil, errors.New("unterminated Python skill string")
			}
			tokens = append(tokens, "<string>")
			s = s[end:]
		case skillNameStart(c):
			end := 1
			for end < len(s) && (skillNameStart(s[end]) || skillDigit(s[end])) {
				end++
			}
			word := s[:end]
			if end < len(s) && (s[end] == '\'' || s[end] == '"') && slices.Contains([]string{"f", "rf", "fr", "t", "rt", "tr"}, strings.ToLower(word)) {
				return nil, errors.New("Python skill formatted literals are excluded")
			}
			tokens = append(tokens, word)
			s = s[end:]
		case c >= 32 && c < 127:
			depth += skillBracketChange(s[:1])
			n := 1
			if len(s) > 1 && s[1] == '=' && strings.ContainsRune("+-*/%<>=!&|^:", rune(c)) {
				n++
			}
			tokens = append(tokens, s[:n])
			s = s[n:]
		default:
			return nil, errors.New("invalid Python skill source character")
		}
	}
	return append(tokens, "\n"), nil
}

func skillStringEnd(s string) int {
	quote := s[:1]
	if strings.HasPrefix(s, strings.Repeat(quote, 3)) {
		quote = s[:3]
	}
	for i := len(quote); i < len(s); i++ {
		if strings.HasPrefix(s[i:], quote) {
			return i + len(quote)
		}
		if s[i] == '\\' {
			i++
		} else if s[i] == '\n' && len(quote) == 1 {
			return 0
		}
	}
	return 0
}

func skillBracketChange(t string) int {
	switch t {
	case "(", "[", "{":
		return 1
	case ")", "]", "}":
		return -1
	default:
		return 0
	}
}

func isSkillIdentifier(s string) bool { return len(s) > 0 && skillNameStart(s[0]) }
func skillNameStart(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_'
}
func skillDigit(c byte) bool { return c >= '0' && c <= '9' }
