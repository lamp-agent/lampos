package stream

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func splitDocument(t *testing.T, scope, doc string, size int, restart bool) []Token {
	t.Helper()
	l := NewLexer(scope)
	var events []Token
	for off := 0; off < len(doc); off += size {
		events = append(events, l.Feed([]byte(doc[off:min(off+size, len(doc))]))...)
		if restart {
			state, err := l.MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			l = NewLexer(scope)
			if err := l.UnmarshalBinary(state); err != nil {
				t.Fatal(err)
			}
		}
	}
	events = append(events, l.Finish()...)
	var normalized []Token
	for _, e := range events {
		if e.Type == TextDelta {
			if !utf8.ValidString(e.Text) {
				t.Fatal("UTF-8 split across text events")
			}
			if n := len(normalized); n != 0 && normalized[n-1].Type == TextDelta {
				normalized[n-1].Text += e.Text
				continue
			}
		}
		normalized = append(normalized, e)
	}
	return normalized
}

func TestItemCardRequiresOnlyAnEntityID(t *testing.T) {
	for _, tc := range []struct {
		tag   string
		valid bool
	}{
		{`<lamp-item-card id="42"/>`, true},
		{`<lamp-item-card id="42" endpoint="https://example.invalid"/>`, false},
		{`<lamp-item-card id="../42"/>`, false},
		{`<lamp-item-card id="42" id="43"/>`, false},
		{`<lamp-item-card-unknown id="42"/>`, false},
	} {
		tokens := splitDocument(t, "item", "before"+tc.tag+"after", 1, true)
		if len(tokens) != 4 || tokens[0].Text != "before" || tokens[1].Type != SlotSkeleton ||
			tokens[1].Kind != "card" || tokens[2].SlotID != tokens[1].SlotID || tokens[3].Text != "after" {
			t.Fatalf("unexpected stream for %s: %+v", tc.tag, tokens)
		}
		if tc.valid {
			want := ParsedTag{Kind: "card", Type: "entity-detail", Ref: "42"}
			if tokens[2].Type != TagReady || tokens[2].Tag == nil || *tokens[2].Tag != want {
				t.Fatalf("item reference did not resolve: %+v", tokens[2])
			}
		} else if tokens[2].Type != TagInvalid {
			t.Fatalf("unexpected item reference accepted: %s", tc.tag)
		}
	}
}

func TestBytewiseTagStreamAndRestart(t *testing.T) {
	// The closing fence text includes one shorter run, one longer invalid
	// closer and one valid longer closer followed only by whitespace.
	const escaped = "   ````xml\n<lamp-card type='example' ref='x'/>\n```\n````` nope\n<lamp-file id='x' format='zip'/>\n `````  \r\n"
	const inline = " Example: ``<lamp-card type=\"code\" ref=\"x\"/> `\nmore``. "
	const tilde = "\n~~~xml\n<lamp-media id='x' kind='image'/>\n~~~\n"
	const lead = "看报告🔎\n" + escaped + inline + tilde
	const file = "<lamp-file title='报告 &amp; 附件' format=\"pdf\" id='art_1' />"
	const media = "<lamp-media caption=\"x > y\" kind='image' id='art_2'/>"
	const card = "<lamp-card ref=\"call_7\" title=\"📊\" type=\"tool-result\"/>"
	doc := lead + file + "然后是" + media + card + "。"
	want := splitDocument(t, "run/2", doc, len(doc), false)
	if len(want) != 9 || want[0].Text != lead || want[3].Text != "然后是" || want[8].Text != "。" {
		t.Fatalf("unexpected projection: %+v", want)
	}
	for _, i := range []int{1, 4, 6} {
		if want[i].Type != SlotSkeleton || want[i+1].Type != TagReady || want[i].SlotID == "" || want[i].SlotID != want[i+1].SlotID {
			t.Fatalf("missing matched slot: %+v", want[i:i+2])
		}
	}
	if want[2].Tag.Title != "报告 & 附件" || want[2].Tag.Format != "pdf" || want[5].Tag.Caption != "x > y" || want[7].Tag.Ref != "call_7" ||
		want[1].SlotID == want[4].SlotID || want[4].SlotID == want[6].SlotID {
		t.Fatal("incorrect metadata or duplicate slots")
	}
	for _, n := range []int{1, 2, 3, 4, 7, 13, 32, len(doc)} {
		if got := splitDocument(t, "run/2", doc, n, true); !reflect.DeepEqual(got, want) {
			t.Fatalf("chunk size %d produced %+v, want %+v", n, got, want)
		}
	}
	if got := splitDocument(t, "another run", doc, 1, false); got[1].SlotID == want[1].SlotID {
		t.Fatal("slot IDs shared across messages")
	}
}

func TestCanvasTagStreamAndRestart(t *testing.T) {
	const text = "A <lamp-canvas revision='7' id='doc-1' /> B"
	for cut := 1; cut < len(text); cut++ {
		e := splitDocument(t, "message", text, cut, true)
		if len(e) != 4 || e[1].Type != SlotSkeleton || e[2].Type != TagReady || e[1].SlotID != e[2].SlotID || e[2].Tag.Revision != 7 || e[2].Tag.ID != "doc-1" {
			t.Fatal(e)
		}
	}
	for _, tag := range []string{"<lamp-canvas id='doc' revision='0'/>", "<lamp-canvas id='doc' revision='1' revision='2'/>", "<lamp-canvas id='doc' revision='1' url='https://wrong.test'/>", "<lamp-canvas id='../other' revision='1'/>", "<lamp-canvas id='doc' revision='-1'/>"} {
		e := splitDocument(t, "scope", tag, 1, true)
		if len(e) != 2 || e[1].Type != TagInvalid {
			t.Fatal(e)
		}
	}
}

func TestClosingTagAcrossNewlineAndRestart(t *testing.T) {
	const doc = "before</lamp-card\n title=\"private\n>still quoted\"\n>after"
	for _, size := range []int{1, 3, 7, len(doc)} {
		got := splitDocument(t, "closer", doc, size, true)
		if len(got) != 1 || got[0].Type != TextDelta || got[0].Text != "beforeafter" {
			t.Fatalf("closing tag escaped at chunk size %d", size)
		}
	}
	// The same line recovery as an oversized opening tag preserves
	// subsequent narrative when the stray closer never terminates.
	long := "</lamp-card " + strings.Repeat("a", maxTagBytes) + "\nafter"
	got := splitDocument(t, "long closer", long, 127, true)
	if len(got) != 1 || got[0].Text != "\nafter" {
		t.Fatal("oversized closing tag swallowed the next line")
	}
}

func TestSkeletonPrecedesAttributesAndNarrativeIsImmediate(t *testing.T) {
	l := NewLexer("assistant-1")
	if got := l.Feed([]byte("read <la")); len(got) != 1 || got[0].Text != "read " {
		t.Fatal(got)
	}
	skeleton := l.Feed([]byte("mp-card"))
	if len(skeleton) != 1 || skeleton[0].Type != SlotSkeleton || skeleton[0].Kind != "card" {
		t.Fatal(skeleton)
	}
	rest := l.Feed([]byte(" type='product' ref='sku_1'/>next"))
	if len(rest) != 2 || rest[0].Type != TagReady || rest[0].SlotID != skeleton[0].SlotID || rest[1].Text != "next" {
		t.Fatal(rest)
	}
	if len(l.Finish()) != 0 || len(l.Finish()) != 0 || len(l.Feed([]byte("more"))) != 0 {
		t.Fatal("closed lexer emitted more tokens")
	}
}

func TestMalformedTagsNeverHydrate(t *testing.T) {
	cases := []string{
		"<lamp-file id='x' format='pdf'>",
		"<lamp-file id='x' id='y' format='pdf'/>",
		"<lamp-file id='x' format='html'/>",
		"<lamp-file id='https://external.example/data' format='pdf'/>",
		"<lamp-card type='product' ref='a' onclick='unsafe'/>",
		"<lamp-card type='product' ref='x' title='&unknown;'/>",
		"<lamp-card xmlns='x' type='product' ref='x'/>",
		"<lamp-file title='x' format='pdf'/>",
		"<lamp-other kind='unexpected'/>",
		"<lamp-file-extra id='x' format='pdf'/>",
		"<lamp-card type='product' ref='x' title='unfinished",
		"<lamp-",
	}
	for _, in := range cases {
		got := splitDocument(t, "m", in, 1, true)
		if len(got) != 2 || got[0].Type != SlotSkeleton || got[1].Type != TagInvalid || got[0].SlotID != got[1].SlotID {
			t.Errorf("%q produced %+v", in, got)
		}
	}
	const math = "x < y; <<script; <lambda; incomplete <la"
	if got := splitDocument(t, "m", math, 1, true); len(got) != 1 || got[0].Text != math {
		t.Fatal("ordinary text lost", got)
	}
}

func TestOverlongTagRecoveryAndCorruptState(t *testing.T) {
	l := NewLexer("bounded")
	initial := l.Feed([]byte("<lamp-card title='" + strings.Repeat("x", maxTagBytes*3)))
	if len(initial) != 1 || initial[0].Type != SlotSkeleton || len(l.state.Partial) > maxTagBytes {
		t.Fatal("tag exceeded bounds")
	}
	state, err := l.MarshalBinary()
	if err != nil || len(state) > 1024 {
		t.Fatal("overlong input retained")
	}
	if err := NewLexer("foreign").UnmarshalBinary(state); err == nil {
		t.Fatal("accepted another message scope")
	}
	var restored Lexer
	if err := restored.UnmarshalBinary(state); err != nil {
		t.Fatal(err)
	}
	out := restored.Feed([]byte("> <lamp-file id=\"nested\" format=\"pdf\" />' />OK"))
	if len(out) != 2 || out[0].Type != TagInvalid || out[1].Text != "OK" {
		t.Fatal("interpreted a tag-like substring in a discarded attribute", out)
	}
	if err := l.UnmarshalBinary(bytes.Repeat([]byte("x"), 2*maxTagBytes+1)); err == nil {
		t.Fatal("accepted oversized checkpoint")
	}
	out = l.Feed([]byte("\nOK <lamp-file format='pdf' id='good'/>"))
	if len(out) != 4 || out[0].Type != TagInvalid || out[1].Text != "\nOK " || out[3].Tag.ID != "good" {
		t.Fatal("failed to recover after overlong input", out)
	}
}
