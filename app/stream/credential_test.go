package stream

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestSignedMediaAttributesNeverEnterPresentationCheckpoint(t *testing.T) {
	l := NewLexer("session/run")
	l.Feed([]byte(`<lamp-media id="a" kind="image" caption="https://store.example/a?X-Goog-Signature=secret`))
	state, e := l.MarshalBinary()
	if e != nil {
		t.Fatal(e)
	}
	var s lexerState
	if json.Unmarshal(state, &s) != nil || bytes.Contains(s.Partial, []byte("secret")) || !s.Discard {
		t.Fatal("credential in serialized lexer", s)
	}
	resumed := NewLexer("session/run")
	if resumed.UnmarshalBinary(state) != nil {
		t.Fatal("invalid checkpoint")
	}
	for _, v := range []*Lexer{resumed, l} {
		tokens := v.Feed([]byte(`"/>`))
		if len(tokens) != 1 || tokens[0].Type != TagInvalid {
			t.Fatal(tokens)
		}
	}
}

func TestRedactedAttributeResumesAcrossNewline(t *testing.T) {
	l := NewLexer("session/run")
	l.Feed([]byte("<lamp-card title=\"?ticket=example"))
	checkpoint, err := l.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	resumed := NewLexer("session/run")
	if err := resumed.UnmarshalBinary(checkpoint); err != nil {
		t.Fatal(err)
	}
	for _, lexer := range []*Lexer{l, resumed} {
		events := lexer.Feed([]byte("\nprivate continuation > quoted\" />public"))
		if len(events) != 2 || events[0].Type != TagInvalid || events[1].Text != "public" {
			t.Fatal("redacted attribute escaped on a continuation line")
		}
	}
}
