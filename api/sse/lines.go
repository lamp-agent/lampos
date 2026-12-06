// Package sse provides line framing for Server-Sent Events.
package sse

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
)

// NewLineScanner returns complete SSE lines up to maxLine bytes, excluding the
// line ending and the stream's optional leading UTF-8 byte order mark.
func NewLineScanner(r io.Reader, maxLine int) *bufio.Scanner {
	const bom = "\ufeff"
	s := bufio.NewScanner(r)
	// A maximum-size first line can carry a BOM and a one-byte terminator.
	bufferLimit := min(max(0, maxLine), math.MaxInt-len(bom)-1) + len(bom) + 1
	s.Buffer(make([]byte, min(4096, bufferLimit)), bufferLimit)
	first, afterCR := true, false
	checked := 0
	s.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		start := 0
		if afterCR && len(data) != 0 {
			afterCR = false
			if data[0] == '\n' {
				start = 1
			}
		}
		line := data[start:]
		i := bytes.IndexAny(line[checked:], "\r\n")
		if i < 0 {
			if atEOF {
				return len(data), nil, nil
			}
			checked = len(line)
			return start, nil, nil
		}
		i += checked
		checked = 0
		// A bare CR terminates the line immediately, even on an open stream.
		// A following LF is consumed on the next scan, including across reads.
		afterCR = line[i] == '\r'
		line = line[:i]
		if first {
			line = bytes.TrimPrefix(line, []byte(bom))
			first = false
		}
		if len(line) > maxLine {
			return 0, nil, errors.New("SSE line exceeds limit")
		}
		return start + i + 1, line, nil
	})
	return s
}
