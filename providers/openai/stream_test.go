package openai

import (
	"errors"
	"io"
	"strings"
	"testing"
)

func TestMissingDone(t *testing.T) {
	if !errors.Is(readSSE(strings.NewReader("data: {}\n\n"), func([]byte) error {
		return nil
	}), io.ErrUnexpectedEOF) {
		t.Fatal("truncated stream accepted")
	}
}
