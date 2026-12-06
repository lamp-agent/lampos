package verif_test

import (
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/app/stream"
)

// Text events can be delivered at any byte boundary. Compare contiguous
// text as one span and keep every slot event in order.
func coalesceText(tokens []stream.Token) []stream.Token {
	var result []stream.Token
	var text strings.Builder
	flush := func() {
		if text.Len() != 0 {
			result = append(result, stream.Token{Type: stream.TextDelta, Text: text.String()})
			text.Reset()
		}
	}
	for _, token := range tokens {
		if token.Type == stream.TextDelta {
			text.WriteString(token.Text)
		} else {
			flush()
			result = append(result, token)
		}
	}
	flush()
	return result
}

func checkSlots(t *testing.T, tokens []stream.Token) {
	t.Helper()
	pending := make(map[string]bool)
	seen := make(map[string]bool)
	for _, token := range tokens {
		switch token.Type {
		case stream.TextDelta:
			if !utf8.ValidString(token.Text) {
				t.Fatal("invalid rendered UTF-8")
			}
		case stream.SlotSkeleton:
			if token.SlotID == "" || seen[token.SlotID] {
				t.Fatal("duplicate slot")
			}
			seen[token.SlotID], pending[token.SlotID] = true, true
		case stream.TagReady, stream.TagInvalid:
			if !pending[token.SlotID] {
				t.Fatal("completed an unknown slot")
			}
			delete(pending, token.SlotID)
		default:
			t.Fatal("unexpected event type")
		}
	}
	if len(pending) != 0 {
		t.Fatal("unfinished slots after finalization")
	}
}

func FuzzLampTagStream(f *testing.F) {
	for _, seed := range []string{
		"", "<", "📚 before <lamp-card type='book' ref='s'/> after",
		"<lamp-file id='x' format='pdf'><lamp-card", "</lamp-media>",
		"start</lamp-card\n title='hidden\n>quoted'>end",
		"before <lamp-card title=\"?ticket=example\nprivate\"/> after",
		"\x60<lamp-example>\x60\n~~~go\n<lamp-code>\n~~~\n",
		"<lamp-card title='" + strings.Repeat("a", 8300) + "'/>end",
		"\xff\xedA中<lamp-canvas revision='1' id='doc'/>",
	} {
		f.Add([]byte(seed), uint16(len(seed)/2), uint8(3))
	}
	f.Fuzz(func(t *testing.T, data []byte, split uint16, width uint8) {
		if len(data) > 32<<10 {
			t.Skip()
		}
		whole := stream.NewLexer("fixture")
		want := append(whole.Feed(data), whole.Finish()...)
		cut := int(split) % (len(data) + 1)
		chunk := 1 + int(width)
		lexer := stream.NewLexer("fixture")
		var got []stream.Token
		feed := func(p []byte) {
			for len(p) > 0 {
				n := min(len(p), chunk)
				got = append(got, lexer.Feed(p[:n])...)
				p = p[n:]
			}
		}
		feed(data[:cut])
		state, err := lexer.MarshalBinary()
		if err != nil || len(state) > 16<<10 {
			t.Fatal("unbounded checkpoint", err)
		}
		lexer = stream.NewLexer("fixture")
		if err := lexer.UnmarshalBinary(state); err != nil {
			t.Fatal(err)
		}
		feed(data[cut:])
		got = append(got, lexer.Finish()...)
		if len(lexer.Finish()) != 0 || len(lexer.Feed([]byte("end"))) != 0 {
			t.Fatal("reopened finished stream")
		}
		checkSlots(t, got)
		if !reflect.DeepEqual(coalesceText(got), coalesceText(want)) {
			t.Fatal("chunking or recovery changed the presentation")
		}

		// Within a quoted attribute, arbitrary nested tag prefixes are data.
		// The caller's Markdown can separately include literal code examples.
		attribute := strings.Map(func(r rune) rune {
			switch r {
			case '"', '\n', '\r':
				return ' '
			}
			return r
		}, string(data))
		lexer = stream.NewLexer("active")
		active := []byte("before<lamp-card type=\"book\" title=\"" + attribute + "\" ref=\"x\"/></lamp-card\n title=\"hidden\n>attribute\">after")
		got = nil
		feed(active)
		got = append(got, lexer.Finish()...)
		var rendered strings.Builder
		for _, tok := range got {
			if tok.Type == stream.TextDelta {
				rendered.WriteString(tok.Text)
			}
		}
		if rendered.String() != "beforeafter" {
			t.Fatal("presentation tag or its attributes reached visible text")
		}
	})
}
