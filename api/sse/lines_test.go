package sse

import (
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

func TestLineFramingAcrossReadBoundaries(t *testing.T) {
	wire := "\ufeffone\r\ntwo\rthree\n\ufefffour\r\runterminated"
	s := NewLineScanner(iotest.OneByteReader(strings.NewReader(wire)), 32)
	var got []string
	for s.Scan() {
		got = append(got, s.Text())
	}
	if err := s.Err(); err != nil || !slices.Equal(got, []string{"one", "two", "three", "\ufefffour", ""}) {
		t.Fatalf("lines=%q err=%v", got, err)
	}
}

func TestBareCRDeliversEventBeforeAnotherRead(t *testing.T) {
	r := io.MultiReader(strings.NewReader("data: 1\r\r"), iotest.ErrReader(errors.New("unnecessary read")))
	s := NewLineScanner(r, 16)
	if !s.Scan() || s.Text() != "data: 1" || !s.Scan() || s.Text() != "" || s.Err() != nil {
		t.Fatalf("incomplete event after two CRs: %v", s.Err())
	}
}

func TestLineLimitExcludesFraming(t *testing.T) {
	for _, end := range []string{"\r", "\n", "\r\n"} {
		s := NewLineScanner(iotest.OneByteReader(strings.NewReader("\ufeff1234"+end+"12345"+end)), 4)
		if !s.Scan() || s.Text() != "1234" || s.Scan() || s.Err() == nil {
			t.Fatalf("failed limit for %q: %v", end, s.Err())
		}
	}
}
