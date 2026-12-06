package boundary

import (
	"errors"
	"unicode"
	"unicode/utf8"
)

// ErrDegenerateOutput ends this generation. It cannot be retried on a
// different provider after output has already arrived.
var ErrDegenerateOutput = errors.New("repetitive model output stopped")

const (
	repetitionWindow = 2048
	repetitionStride = 256
	longestPeriod    = 256
	whitespaceLimit  = 1024
)

// DegenerationBreaker monitors one generated text field in stream order.
// A run of 1,024 Unicode spaces or an exactly periodic 2,048-byte window
// (period at most 256 bytes) stops the stream. A new window is inspected
// every 256 bytes regardless of how the transport packs the fragments.
type DegenerationBreaker struct {
	ring     [repetitionWindow]byte
	next     int
	full     bool
	spaces   int
	pending  [utf8.UTFMax]byte
	pendingN int
	stopped  bool
}

func (b *DegenerationBreaker) Feed(fragment string) error {
	if b.stopped {
		return ErrDegenerateOutput
	}
	for i := 0; i < len(fragment); i++ {
		ch := fragment[i]
		b.consumeSpace(ch)
		b.ring[b.next] = ch
		b.next = (b.next + 1) % len(b.ring)
		if b.next == 0 {
			b.full = true
		}
		if b.spaces >= whitespaceLimit || (b.full && b.next%repetitionStride == 0 && b.periodic()) {
			b.stopped = true
			return ErrDegenerateOutput
		}
	}
	return nil
}

func (b *DegenerationBreaker) consumeSpace(ch byte) {
	if ch < utf8.RuneSelf {
		b.pendingN = 0
		if ch == ' ' || ch >= '\t' && ch <= '\r' {
			b.spaces++
		} else {
			b.spaces = 0
		}
		return
	}
	b.pending[b.pendingN] = ch
	b.pendingN++
	if utf8.FullRune(b.pending[:b.pendingN]) {
		r, _ := utf8.DecodeRune(b.pending[:b.pendingN])
		b.pendingN = 0
		if unicode.IsSpace(r) {
			b.spaces++
		} else {
			b.spaces = 0
		}
	}
}

// The prefix table gives the smallest period in linear time. Comparing
// bytes directly avoids hash collisions and does not retain earlier output.
func (b *DegenerationBreaker) periodic() bool {
	var prefix [repetitionWindow]uint16
	at := func(i int) byte { return b.ring[(b.next+i)%len(b.ring)] }
	for i, matched := 1, 0; i < len(b.ring); i++ {
		for matched > 0 && at(i) != at(matched) {
			matched = int(prefix[matched-1])
		}
		if at(i) == at(matched) {
			matched++
		}
		prefix[i] = uint16(matched)
	}
	return len(b.ring)-int(prefix[len(prefix)-1]) <= longestPeriod
}

// ToolArgumentStream monitors arguments as the provider generates them. A
// string may contain a document, encoded media or source code with deliberate
// repetition. Its bytes still count towards the argument budget. The breaker
// inspects JSON formatting between strings, including a runaway whitespace
// stream. The codec validates the completed object before dispatch.
type ToolArgumentStream struct {
	syntax          DegenerationBreaker
	bytes           int
	quoted, escaped bool
}

func (s *ToolArgumentStream) Feed(fragment string) error {
	if len(fragment) > MaxToolArgumentBytes-s.bytes {
		s.bytes = MaxToolArgumentBytes + 1
		return ErrToolArguments
	}
	s.bytes += len(fragment)
	start := 0
	for i := 0; i < len(fragment); i++ {
		ch := fragment[i]
		if s.quoted {
			switch {
			case s.escaped:
				s.escaped = false
			case ch == '\\':
				s.escaped = true
			case ch == '"':
				s.quoted = false
				start = i + 1
			}
		} else if ch == '"' {
			if err := s.syntax.Feed(fragment[start:i]); err != nil {
				return err
			}
			// A string separates the two surrounding runs of punctuation.
			// Reuse the fixed buffer. Its contents age out before the next
			// complete window can be inspected.
			s.syntax.next, s.syntax.spaces, s.syntax.pendingN = 0, 0, 0
			s.syntax.full = false
			s.quoted = true
		}
	}
	if s.quoted {
		return nil
	}
	return s.syntax.Feed(fragment[start:])
}
