package shadow

import (
	"regexp"
	"regexp/syntax"
	"strings"
	"unicode/utf8"
)

type rule struct {
	base             string
	pattern          *regexp.Regexp
	negated, dirOnly bool
}

func compileRule(base, line string) (rule, bool, error) {
	line = strings.TrimSuffix(line, "\r")
	for strings.HasSuffix(line, " ") {
		slashes := 0
		for i := len(line) - 2; i >= 0 && line[i] == '\\'; i-- {
			slashes++
		}
		if slashes%2 == 1 {
			break
		}
		line = line[:len(line)-1]
	}
	if line == "" || strings.HasPrefix(line, "#") {
		return rule{}, false, nil
	}
	r := rule{base: base}
	if line[0] == '!' {
		r.negated = true
		line = line[1:]
	}
	if line == "" {
		return r, false, nil
	}
	r.dirOnly = strings.HasSuffix(line, "/")
	line = strings.TrimSuffix(line, "/")
	anchored := strings.Contains(line, "/")
	line = strings.TrimPrefix(line, "/")
	if line == "" {
		return r, false, nil
	}
	var b strings.Builder
	if anchored {
		b.WriteString("^")
	} else {
		b.WriteString("(?:^|/)")
	}
	for i := 0; i < len(line); {
		c := line[i]
		switch c {
		case '\\':
			if i+1 == len(line) {
				return r, false, nil
			}
			i++
			_, width := utf8.DecodeRuneInString(line[i:])
			b.WriteString(regexp.QuoteMeta(line[i : i+width]))
			i += width
		case '*':
			j := i + 1
			for j < len(line) && line[j] == '*' {
				j++
			}
			if j-i >= 2 && (i == 0 || line[i-1] == '/') && (j == len(line) || line[j] == '/') {
				if j < len(line) {
					b.WriteString("(?:.*/)?")
					j++
				} else {
					b.WriteString(".*")
				}
			} else {
				b.WriteString("[^/]*")
			}
			i = j
		case '?':
			b.WriteString("[^/]")
			i++
		case '[':
			j := i + 1
			if j < len(line) && (line[j] == '!' || line[j] == '^') {
				j++
			}
			if j < len(line) && line[j] == ']' {
				j++
			}
			end := j
			for end < len(line) && line[end] != ']' {
				switch {
				case line[end] == '\\' && end+1 < len(line):
					end += 2
				case strings.HasPrefix(line[end:], "[:") && strings.Contains(line[end+2:], ":]"):
					end += 4 + strings.Index(line[end+2:], ":]")
				default:
					end++
				}
			}
			if end == len(line) {
				b.WriteString(`\[`)
				i++
				continue
			}
			chunk := line[i+1 : end]
			if strings.HasPrefix(chunk, "!") {
				chunk = "^" + chunk[1:]
			}
			class, err := syntax.Parse("["+chunk+"]", syntax.Perl)
			if err != nil {
				return r, false, err
			}
			// Bracket expressions in a pathname glob cannot consume '/'.
			if class.Op == syntax.OpCharClass {
				var ranges []rune
				for j := 0; j < len(class.Rune); j += 2 {
					lo, hi := class.Rune[j], class.Rune[j+1]
					if lo > '/' || hi < '/' {
						ranges = append(ranges, lo, hi)
						continue
					}
					if lo < '/' {
						ranges = append(ranges, lo, '/'-1)
					}
					if hi > '/' {
						ranges = append(ranges, '/'+1, hi)
					}
				}
				class.Rune = ranges
			}
			b.WriteString(class.String())
			i = end + 1
		default:
			start := i
			for i < len(line) && !strings.ContainsRune(`\*?[`, rune(line[i])) {
				i++
			}
			b.WriteString(regexp.QuoteMeta(line[start:i]))
		}
	}
	b.WriteByte('$')
	p, e := regexp.Compile(b.String())
	if e != nil {
		return r, false, e
	}
	r.pattern = p
	return r, true, nil
}
func ignored(rules []rule, name string, dir bool) bool {
	out := false
	for _, r := range rules {
		if r.dirOnly && !dir {
			continue
		}
		rel := name
		if r.base != "" {
			var ok bool
			rel, ok = strings.CutPrefix(name, r.base+"/")
			if !ok {
				continue
			}
		}
		if r.pattern.MatchString(rel) {
			out = !r.negated
		}
	}
	return out
}
