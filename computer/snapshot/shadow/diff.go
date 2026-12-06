package shadow

import (
	"bytes"
	"context"
	"strings"
	"unicode/utf8"
)

func textLines(b []byte) int {
	n := bytes.Count(b, []byte{'\n'})
	if len(b) > 0 && b[len(b)-1] != '\n' {
		n++
	}
	return n
}
func isText(b []byte) bool { return utf8.Valid(b) && bytes.IndexByte(b, 0) < 0 }
func splitLines(b []byte) []string {
	s := strings.SplitAfter(string(b), "\n")
	if s[len(s)-1] == "" {
		s = s[:len(s)-1]
	}
	return s
}

// Myers computes the shortest insertion/deletion script, preserving duplicate
// lines and order. A hard comparison budget rejects adversarial input instead
// of publishing approximate change statistics as exact.
func lineDelta(ctx context.Context, a, b []byte, budget *int) (int, int, error) {
	if !isText(a) || !isText(b) {
		return 0, 0, nil
	}
	if len(a) == 0 {
		return textLines(b), 0, nil
	}
	if len(b) == 0 {
		return 0, textLines(a), nil
	}
	if textLines(a)+textLines(b) > 1<<20 {
		return 0, 0, ErrLimit
	}
	x, y := splitLines(a), splitLines(b)
	for len(x) > 0 && len(y) > 0 && x[0] == y[0] {
		x = x[1:]
		y = y[1:]
	}
	for len(x) > 0 && len(y) > 0 && x[len(x)-1] == y[len(y)-1] {
		x = x[:len(x)-1]
		y = y[:len(y)-1]
	}
	n, m := len(x), len(y)
	if n == 0 || m == 0 {
		return m, n, nil
	}
	set := make(map[string]bool, n)
	for _, v := range x {
		set[v] = true
	}
	common := false
	for _, v := range y {
		if set[v] {
			common = true
			break
		}
	}
	if !common {
		return m, n, nil
	}
	limit := n + m
	v := make([]int, 2*limit+3)
	offset := limit + 1
	for d := 0; d <= limit; d++ {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		for k := -d; k <= d; k += 2 {
			*budget--
			if *budget < 0 {
				return 0, 0, ErrLimit
			}
			j := offset + k
			i := 0
			if k == -d || (k != d && v[j-1] < v[j+1]) {
				i = v[j+1]
			} else {
				i = v[j-1] + 1
			}
			l := i - k
			for i < n && l < m && x[i] == y[l] {
				i++
				l++
				*budget--
				if *budget < 0 {
					return 0, 0, ErrLimit
				}
			}
			v[j] = i
			if i == n && l == m {
				return (d + m - n) / 2, (d + n - m) / 2, nil
			}
		}
	}
	return 0, 0, ErrIntegrity
}
func (s *Store) diff(ctx context.Context, prev, next manifest) (Result, error) {
	var out Result
	old, current := indexed(prev), indexed(next)
	keys := map[string]bool{}
	for k := range old {
		keys[k] = true
	}
	for k := range current {
		keys[k] = true
	}
	budget := 8 << 20
	for _, p := range sortedKeys(keys) {
		a, aok := old[p]
		b, bok := current[p]
		if aok && bok && a.Digest == b.Digest && a.Mode == b.Mode {
			continue
		}
		switch {
		case !aok:
			out.AddedPaths = append(out.AddedPaths, p)
		case !bok:
			out.DeletedPaths = append(out.DeletedPaths, p)
		default:
			out.ModifiedPaths = append(out.ModifiedPaths, p)
		}
		if a.Digest == b.Digest {
			continue
		}
		var before, after []byte
		var e error
		if aok {
			before, e = s.blob(ctx, a.Digest)
			if e != nil {
				return Result{}, e
			}
		}
		if bok {
			after, e = s.blob(ctx, b.Digest)
			if e != nil {
				return Result{}, e
			}
		}
		added, deleted, e := lineDelta(ctx, before, after, &budget)
		if e != nil {
			return Result{}, e
		}
		out.LinesAdded += added
		out.LinesDeleted += deleted
	}
	return out, nil
}
